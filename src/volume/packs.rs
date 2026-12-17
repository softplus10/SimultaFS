//! Immutable UUID objects. A new object contains records from one inode only.
//! Records retain their data context, independent nonce/tag and authenticated offset.
use super::{Error, Loaded, Piece, Result, Volume, resources};
use crate::{
    crypto::{self, objects},
    format::{
        data_chunk::{MAX_PACK_RECORDS, RecordContext},
        header::Algorithm,
    },
    storage::s3::PutResult,
};
use sha2::{Digest, Sha256};
use std::{
    io::Write,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;
use zeroize::Zeroizing;

type ImportBatch = Vec<(String, Vec<u8>)>;
type Status = Option<std::result::Result<(), Arc<Error>>>;
pub(super) type Receipt = watch::Receiver<Status>;
pub(super) struct RecordSnapshot {
    pub offset: u64,
    pub bytes: Zeroizing<Vec<u8>>,
    pub memory: resources::Memory,
    pub journal_receipt: Option<super::persistent_writeback::Receipt>,
}
struct Record {
    piece: Piece,
    suite: Algorithm,
    snapshot: RecordSnapshot,
}
// For large targets encrypt each record once as it arrives, dropping its
// plaintext reservation immediately. Only a single upload part stays resident.
struct Spill {
    file: std::fs::File,
    hash: Sha256,
    disk: resources::Spool,
    _buffer: resources::Memory,
}

impl Spill {
    fn new(volume: &Volume) -> Result<Self> {
        Ok(Self {
            file: crate::storage::sweep_spool::scratch_file()?,
            hash: Sha256::new(),
            disk: resources::Spool::new(volume.resources.clone()),
            _buffer: volume
                .resources
                .memory(crate::storage::s3::PART_BYTES as u64 + 4096)?,
        })
    }
    fn append(&mut self, volume: &Volume, record: Record) -> Result<()> {
        let piece = &record.piece;
        let name = volume.data_name(&piece.object);
        let context = RecordContext {
            filesystem_id: &volume.fs_id,
            data_id: &piece.data.id,
            object_key: &name,
            offset: piece.record_offset,
        };
        let sealed = objects::seal_record(
            &crypto::SecretKey::from_bytes(piece.data.key),
            &context,
            &record.suite,
            &record.snapshot.bytes,
        )?;
        self.disk.charge(
            piece.record_offset,
            piece.record_offset + sealed.len() as u64,
        )?;
        self.file.write_all(&sealed)?;
        self.hash.update(sealed);
        Ok(())
    }
}

struct Pack {
    id: [u8; 16],
    inode: [u8; 16],
    lifetime: crate::format::gc::PackStamp,
    owner: Option<super::persistent_writeback::Receipt>,
    plaintext_bytes: usize,
    encoded_bytes: u64,
    records: Vec<Record>,
    count: usize,
    spill: Option<Spill>,
    status: watch::Sender<Status>,
}
#[derive(Default)]
pub(super) struct PackWriter {
    // Only a private atomic import view can defer ciphertext. Its scope owns
    // the staging budget and flushes before the transaction can be published.
    import: Option<Mutex<ImportBatch>>,
    pending: Mutex<Option<Pack>>,
    uploading: Mutex<Vec<Receipt>>,
}
impl PackWriter {
    pub(super) fn import() -> Self {
        Self {
            import: Some(Mutex::new(vec![])),
            ..Default::default()
        }
    }
    pub(super) async fn finish_import(&self, volume: &Volume) -> Result<()> {
        let batch =
            std::mem::take(&mut *self.import.as_ref().ok_or(Error::Invalid)?.lock().unwrap());
        if !batch.is_empty() {
            volume
                .store
                .namespace_store()
                .ok_or(Error::Invalid)?
                .put_import_batch(batch, volume.writer.parallelism)
                .await?;
        }
        Ok(())
    }
    fn fits(pack: &Pack, bytes: usize, records: usize, target: usize) -> bool {
        pack.plaintext_bytes + bytes <= target && pack.count + records <= MAX_PACK_RECORDS
    }
    pub fn joining(&self, bytes: usize, records: usize, target: usize) -> Option<[u8; 16]> {
        self.pending
            .lock()
            .unwrap()
            .as_ref()
            .filter(|p| Self::fits(p, bytes, records, target))
            .map(|p| p.id)
    }
    pub fn submit(
        &self,
        volume: &Arc<Volume>,
        base: &Loaded,
        snapshots: Vec<RecordSnapshot>,
    ) -> Result<(Vec<Piece>, Receipt)> {
        let bytes: usize = snapshots.iter().map(|s| s.bytes.len()).sum();
        if snapshots.is_empty()
            || snapshots.len() > MAX_PACK_RECORDS
            || bytes > volume.writer.pack_size
            || snapshots
                .iter()
                .any(|s| s.bytes.is_empty() || s.bytes.len() > volume.writer.chunk_size)
        {
            return Err(Error::Invalid);
        }
        let nonce_size = crypto::encryption::nonce_size(&base.suite)?;
        let owner = snapshots[0].journal_receipt;
        if snapshots.iter().any(|s| s.journal_receipt != owner) {
            return Err(Error::Invalid);
        }
        // Allocate all record capabilities before changing the pending pack. An
        // RNG failure must not strand an earlier submission or its receipt.
        let contexts = snapshots
            .iter()
            .map(|_| {
                Ok(crate::format::inode::DataContext {
                    id: crypto::random_uuid()?,
                    key: crypto::random_array()?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let fresh_id = volume
            .store
            .namespace_store()
            .ok_or(Error::Invalid)?
            .new_pack_id(volume.local_namespace().is_some() && owner.is_some())?;
        let lifetime = crate::format::gc::PackStamp {
            owner: base.body.id,
            birth: volume
                .store
                .namespace_store()
                .ok_or(Error::Invalid)?
                .generation_lower_bound()
                .saturating_add(1),
        };
        // Local journal and atomic import batches have independent small-object limits.
        let target = if self.import.is_some() || owner.is_some() {
            volume
                .writer
                .pack_size
                .min(crate::format::data_chunk::MAX_CHUNK_PLAINTEXT)
        } else {
            volume.writer.pack_size
        };
        let mut pending = self.pending.lock().unwrap();
        let previous = if pending.as_ref().is_some_and(|p| {
            p.inode != base.body.id
                || p.owner != owner
                || !Self::fits(p, bytes, snapshots.len(), target)
        }) {
            pending.take()
        } else {
            None
        };
        if let Some(previous) = previous {
            Self::upload(volume.clone(), previous);
        }
        if pending.is_none() {
            let spill = if target > crate::format::data_chunk::MAX_CHUNK_PLAINTEXT {
                Some(Spill::new(volume)?)
            } else {
                None
            };
            *pending = Some(Pack {
                spill,
                count: 0,
                id: fresh_id,
                inode: base.body.id,
                lifetime,
                owner,
                plaintext_bytes: 0,
                encoded_bytes: 0,
                records: vec![],
                status: watch::channel(None).0,
            });
        }
        let pack = pending.as_mut().unwrap();
        let mut pieces = Vec::with_capacity(snapshots.len());
        for (snapshot, data) in snapshots.into_iter().zip(contexts) {
            let len = snapshot.bytes.len() as u32;
            let mut piece = Piece::whole(snapshot.offset, len, pack.id, pack.encoded_bytes, data);
            piece.lifetime = pack.lifetime.clone();
            pack.encoded_bytes +=
                u64::from(len) + nonce_size as u64 + crypto::encryption::TAG_SIZE as u64;
            pack.plaintext_bytes += len as usize;
            pieces.push(piece.clone());
            let record = Record {
                piece,
                suite: base.suite.clone(),
                snapshot,
            };
            if let Some(spill) = &mut pack.spill {
                if let Err(error) = spill.append(volume, record) {
                    let pack = pending.take().unwrap();
                    let cause = error.clone_preserving_errno("spooling encrypted pack");
                    pack.status.send_replace(Some(Err(Arc::new(error))));
                    return Err(cause);
                }
            } else {
                pack.records.push(record);
            }
            pack.count += 1;
        }
        let receipt = pack.status.subscribe();
        let full = pack.plaintext_bytes == target || pack.count == MAX_PACK_RECORDS;
        let sealed = if full { pending.take() } else { None };
        // Register uploads before releasing the pending lock so a memory
        // waiter cannot miss a pack between sealing and registration.
        if let Some(pack) = sealed {
            Self::upload(volume.clone(), pack);
        }
        drop(pending);
        Ok((pieces, receipt))
    }
    /// Memory pressure can close any pending pack to release its reservations.
    pub fn flush_pending(&self, volume: &Arc<Volume>) {
        let mut pending = self.pending.lock().unwrap();
        if let Some(pack) = pending.take() {
            Self::upload(volume.clone(), pack);
        }
    }

    /// A barrier closes only its own pending pack. Checking the ID under the
    /// lock avoids flushing a newer pack if another writer sealed this one.
    pub fn flush_if_pending(&self, volume: &Arc<Volume>, id: [u8; 16]) {
        let mut pending = self.pending.lock().unwrap();
        if pending.as_ref().is_some_and(|p| p.id == id) {
            Self::upload(volume.clone(), pending.take().unwrap());
        }
    }

    /// Wait only for memory that an active upload can release. Other inodes'
    /// failures stay with their receipts; their failure also releases memory.
    pub async fn wait_for_upload(&self) -> bool {
        let receipt = {
            let mut uploading = self.uploading.lock().unwrap();
            uploading.retain(|r| r.borrow().is_none());
            uploading.first().cloned()
        };
        if let Some(receipt) = receipt {
            let _ = completed(receipt).await;
            true
        } else {
            false
        }
    }

    fn upload(volume: Arc<Volume>, pack: Pack) {
        {
            let mut uploading = volume.packs.uploading.lock().unwrap();
            uploading.retain(|r| r.borrow().is_none());
            uploading.push(pack.status.subscribe());
        }
        tokio::spawn(async move {
            let status = pack.status.clone();
            let result = async {
                let name = volume.data_name(&pack.id);
                if let Some(spill) = pack.spill {
                    let len = pack.encoded_bytes;
                    let digest: [u8; 32] = spill.hash.finalize().into();
                    let result = if len <= crate::storage::s3::PART_BYTES as u64 {
                        let file = spill.file;
                        let bytes = tokio::task::spawn_blocking(move || {
                            use std::os::unix::fs::FileExt;
                            let mut bytes = vec![0; len as usize];
                            file.read_exact_at(&mut bytes, 0)?;
                            if <[u8; 32]>::from(Sha256::digest(&bytes)) != digest {
                                return Err(std::io::Error::other(
                                    "pack scratch file digest mismatch",
                                ));
                            }
                            Ok::<_, std::io::Error>(bytes)
                        })
                        .await??;
                        volume.store.put_data(&name, bytes, None).await?
                    } else {
                        volume
                            .store
                            .put_data_file(&name, spill.file, len, digest)
                            .await?
                    };
                    return match result {
                        PutResult::Applied(_) => Ok(()),
                        PutResult::Conflict => {
                            Err(Error::Other("immutable UUID pack collision".into()))
                        }
                    };
                }
                let fs = volume.fs_id;
                let journal_owner = pack.owner;
                let object_id = pack.id;
                let encrypt_name = name.clone();
                let (bytes, _memory) = tokio::task::spawn_blocking(move || {
                    let mut encoded = Vec::with_capacity(pack.encoded_bytes as usize);
                    let mut memory = Vec::with_capacity(pack.records.len());
                    for record in pack.records {
                        let context = RecordContext {
                            filesystem_id: &fs,
                            data_id: &record.piece.data.id,
                            object_key: &encrypt_name,
                            offset: record.piece.record_offset,
                        };
                        if encoded.len() != context.offset as usize {
                            return Err(Error::Invalid);
                        }
                        encoded.extend_from_slice(&objects::seal_record(
                            &crypto::SecretKey::from_bytes(record.piece.data.key),
                            &context,
                            &record.suite,
                            &record.snapshot.bytes,
                        )?);
                        memory.push(record.snapshot.memory);
                    }
                    Ok::<_, Error>((encoded, memory))
                })
                .await??;
                if let Some(staging) = &volume.packs.import {
                    staging.lock().unwrap().push((name, bytes));
                    return Ok(());
                }
                if volume.local_namespace().is_some()
                    && let Some(owner) = journal_owner
                {
                    let journal = volume.journal().ok_or(Error::Invalid)?;
                    let _work = volume
                        .resources
                        .work_memory(bytes.len() as u64 * 2 + 4096)?;
                    tokio::task::spawn_blocking(move || {
                        journal.cache_object(object_id, owner, bytes)
                    })
                    .await??;
                    // The publishing transaction, not local fsync, assigns
                    // the physical epoch of a recoverable pack.
                    return Ok(());
                }
                match volume.store.put_data(&name, bytes, None).await? {
                    PutResult::Applied(_) => Ok(()),
                    PutResult::Conflict => {
                        Err(Error::Other("immutable UUID pack collision".into()))
                    }
                }
            }
            .await;
            status.send_replace(Some(result.map_err(Arc::new)));
        });
    }
}
pub(super) async fn completed(mut receipt: Receipt) -> Result<()> {
    loop {
        let status = receipt.borrow().clone();
        if let Some(result) = status {
            return result.map_err(|e| e.clone_preserving_errno("data pack upload"));
        }
        receipt
            .changed()
            .await
            .map_err(|_| Error::Other("data pack upload cancelled".into()))?;
    }
}
