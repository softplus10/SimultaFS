//! A standalone, sparse image of the losing session. Never refresh its baseline,
//! publish metadata, or fill the dirty spool while exporting.
use super::{Error, FileSession, InodeContent, Metadata, Piece, Result};
use crate::{
    crypto::{self, SecretKey, encryption, kdf, objects},
    format::header::{Algorithm, Header},
    volume::keys,
};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{FileExt, OpenOptionsExt},
    path::{Path, PathBuf},
};
use uuid::Uuid;
use zeroize::Zeroizing;

const MAGIC: &[u8; 8] = b"SMTFSWB1";
const BLOCK: usize = 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub struct ConflictInfo {
    pub inode: [u8; 16],
    pub base_generation: u64,
    pub size: u64,
    pub metadata: Metadata,
}

// One random 128-bit nonce prefix per export. The counter binds frame order,
// including the mandatory authenticated empty frame at EOF. The filesystem ID
// is bound by the KDF. Offsets and file metadata are inside the ciphertext.
struct Stream {
    key: SecretKey,
    algorithm: Algorithm,
    prefix: [u8; 16],
    counter: u64,
}

impl Stream {
    fn new(master: &SecretKey, fs_id: &[u8; 16], prefix: [u8; 16]) -> Result<Self> {
        Ok(Self {
            key: kdf::derive(master, fs_id, kdf::Purpose::WritebackExport)?,
            algorithm: encryption::algorithm(encryption::XCHACHA20_POLY1305)?,
            prefix,
            counter: 0,
        })
    }

    fn nonce(&mut self) -> Result<[u8; 24]> {
        let mut nonce = [0; 24];
        nonce[..16].copy_from_slice(&self.prefix);
        nonce[16..].copy_from_slice(&self.counter.to_le_bytes());
        self.counter = self.counter.checked_add(1).ok_or(Error::TooLarge)?;
        Ok(nonce)
    }

    fn seal(&mut self, file: &mut File, frame: &mut Vec<u8>) -> Result<()> {
        let nonce = self.nonce()?;
        encryption::encrypt_in_place(&self.algorithm, &self.key, &nonce, MAGIC, frame)?;
        file.write_all(&(frame.len() as u32).to_le_bytes())?;
        file.write_all(frame)?;
        Ok(())
    }

    fn open(&mut self, file: &mut File) -> Result<Zeroizing<Vec<u8>>> {
        let mut len = [0; 4];
        file.read_exact(&mut len)?;
        let len = u32::from_le_bytes(len) as usize;
        if !(encryption::TAG_SIZE..=BLOCK + 8 + encryption::TAG_SIZE).contains(&len) {
            return Err(Error::Invalid);
        }
        let mut frame = Zeroizing::new(vec![0; len]);
        file.read_exact(&mut frame)?;
        let nonce = self.nonce()?;
        encryption::decrypt_in_place(&self.algorithm, &self.key, &nonce, MAGIC, &mut frame)?;
        Ok(frame)
    }
}

// Publish only a complete, synced file. Linking in the same directory is
// create-only, even if another process races us or the target is a symlink.
fn create_private<T>(path: &Path, write: impl FnOnce(&mut File) -> Result<T>) -> Result<T> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let dir = File::open(parent)?;
    let temp = parent.join(format!(".{}.tmp", Uuid::from_bytes(crypto::random_uuid()?)));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&temp)?;
    let result: Result<T> = (|| {
        let value = write(&mut file)?;
        file.sync_all()?;
        fs::hard_link(&temp, path)?;
        Ok(value)
    })();
    let cleanup = fs::remove_file(&temp);
    let value = result?;
    cleanup?;
    dir.sync_all()?;
    Ok(value)
}

impl FileSession {
    pub(crate) fn conflict_info(&self) -> ConflictInfo {
        ConflictInfo {
            inode: self.base.body.id,
            base_generation: self.base.body.generation,
            size: self.size,
            metadata: self.metadata.clone(),
        }
    }

    pub(crate) fn export_conflict(
        &self,
        runtime: &tokio::runtime::Handle,
        dir: &Path,
    ) -> Result<PathBuf> {
        if !self.is_dirty() {
            return Err(Error::Missing);
        }
        let id = Uuid::from_bytes(crypto::random_uuid()?);
        let path = dir.join(format!(
            "{}-{id}.smtwb",
            Uuid::from_bytes(self.base.body.id)
        ));
        create_private(&path, |file| runtime.block_on(self.write_image(file)))?;
        Ok(path)
    }

    async fn write_image(&self, file: &mut File) -> Result<()> {
        let _memory = self.volume.resources.work_memory((BLOCK + 64) as u64)?;
        let prefix = crypto::random_array()?;
        let mut stream = Stream::new(&self.volume.master, &self.volume.fs_id, prefix)?;
        file.write_all(MAGIC)?;
        file.write_all(&self.volume.fs_id)?;
        file.write_all(&prefix)?;
        let mut info = Zeroizing::new(
            postcard::to_allocvec(&self.conflict_info()).map_err(|_| Error::Invalid)?,
        );
        stream.seal(file, &mut info)?;

        // A losing edit may still have a paged, pinned baseline. Visit only
        // its visible leaves, skipping sparse gaps and discarded suffixes.
        let mut pending = Vec::new();
        let extents = match &self.base.body.content {
            InodeContent::Chunks(chunks) => chunks.extents.as_slice(),
            InodeContent::Inline(_) => &[],
            InodeContent::Indexed(root) => {
                if let Some(tree) = &root.extents {
                    pending.push((tree.child.clone(), tree.height));
                }
                &[]
            }
        };
        let limit = self.spool.visible_size().min(self.size);
        let mut flat = extents.iter().filter_map(|p| p.clip(0, limit));
        let mut leaf: std::vec::IntoIter<crate::format::file_index::Record> =
            Vec::new().into_iter();
        let mut leaf_memory = None;
        let mut next_piece = async || -> Result<Option<Piece>> {
            use crate::format::file_index::Page;
            if let Some(piece) = flat.next() {
                return Ok(Some(piece));
            }
            loop {
                for entry in leaf.by_ref() {
                    if let Some(piece) = entry.piece()?.clip(0, limit) {
                        return Ok(Some(piece));
                    }
                }
                drop(leaf_memory.take());
                let Some((child, height)) = pending.pop() else {
                    return Ok(None);
                };
                if child.first >= limit {
                    return Ok(None);
                }
                let memory = self
                    .volume
                    .resources
                    .work_memory(u64::from(child.len) * 8 + 1024)?;
                match self
                    .volume
                    .index_page(&self.base, &child, height, &mut Default::default())
                    .await?
                {
                    Page::Branch(children) => {
                        pending.extend(children.into_iter().rev().map(|c| (c, height - 1)))
                    }
                    Page::Leaf(records) => {
                        leaf_memory = Some(memory);
                        leaf = records.into_iter();
                    }
                }
            }
        };
        let mut current = next_piece().await?;
        let mut cached = self.spool.cached_ranges().iter().copied().peekable();
        let mut frame = Zeroizing::new(Vec::with_capacity(BLOCK + 8 + encryption::TAG_SIZE));
        let mut cursor = 0;
        let mut record = None;
        while current.is_some() || cached.peek().is_some() {
            let disk_start = cached.peek().map_or(u64::MAX, |r| r.0);
            let piece_start = current.as_ref().map_or(u64::MAX, |p| p.offset.max(cursor));
            if disk_start <= piece_start {
                let (mut offset, end) = cached.next().unwrap();
                while offset < end {
                    let len = (end - offset).min(BLOCK as u64) as usize;
                    frame.clear();
                    frame.extend_from_slice(&offset.to_le_bytes());
                    frame.resize(8 + len, 0);
                    self.spool.read_exact_at(&mut frame[8..], offset)?;
                    stream.seal(file, &mut frame)?;
                    offset += len as u64;
                }
                cursor = end;
                continue;
            }
            let piece = current.as_ref().unwrap();
            let end = piece.offset + u64::from(piece.len);
            if cursor >= end {
                current = next_piece().await?;
                record = None;
                continue;
            }
            if record.is_none() {
                let memory = self.volume.resources.work_memory(
                    crate::volume::resources::record_buffer_bytes(piece.chunk_len),
                )?;
                let bytes = self
                    .volume
                    .read_data_record(piece, &self.base.suite)
                    .await?;
                record = Some((bytes, memory));
            }
            let bytes = &record.as_ref().unwrap().0;
            let start = (piece_start - piece.offset + u64::from(piece.chunk_offset)) as usize;
            let len = (end.min(disk_start) - piece_start).min(BLOCK as u64) as usize;
            frame.clear();
            frame.extend_from_slice(&piece_start.to_le_bytes());
            frame.extend_from_slice(&bytes[start..start + len]);
            stream.seal(file, &mut frame)?;
            cursor = piece_start + len as u64;
        }
        stream.seal(file, &mut Vec::new())
    }
}

/// Authenticate an entire local export using a live or backed-up header.
/// The archive never chooses the destination path or its access permissions.
pub fn recover_writeback(
    header: &Header,
    slot: Option<[u8; 16]>,
    password: &[u8],
    input: &Path,
    output: &Path,
) -> Result<ConflictInfo> {
    let id = keys::select_slot(header, slot)?;
    let unlocked = objects::unlock_header(header, password, &id)?;
    recover(&unlocked.master_key, &header.filesystem_id, input, output)
}

pub(super) fn recover(
    master: &SecretKey,
    fs_id: &[u8; 16],
    input: &Path,
    output: &Path,
) -> Result<ConflictInfo> {
    let mut file = File::open(input)?;
    let mut header = [0; 40];
    file.read_exact(&mut header)?;
    if &header[..8] != MAGIC || &header[8..24] != fs_id {
        return Err(Error::Other(
            "invalid writeback export or wrong volume".into(),
        ));
    }
    let mut stream = Stream::new(master, fs_id, header[24..].try_into().unwrap())?;
    let frame = stream.open(&mut file)?;
    let (info, rest) =
        postcard::take_from_bytes::<ConflictInfo>(&frame).map_err(|_| Error::Invalid)?;
    if !rest.is_empty() || info.size > i64::MAX as u64 {
        return Err(Error::Invalid);
    }
    create_private(output, |out| {
        let mut end = 0;
        loop {
            let frame = stream.open(&mut file)?;
            if frame.is_empty() {
                break;
            }
            if frame.len() <= 8 {
                return Err(Error::Invalid);
            }
            let offset = u64::from_le_bytes(frame[..8].try_into().unwrap());
            if offset < end {
                return Err(Error::Invalid);
            }
            end = offset
                .checked_add((frame.len() - 8) as u64)
                .ok_or(Error::TooLarge)?;
            if end > info.size {
                return Err(Error::Invalid);
            }
            out.write_all_at(&frame[8..], offset)?;
        }
        if file.read(&mut [0])? != 0 {
            return Err(Error::Invalid);
        }
        out.set_len(info.size)?;
        Ok(info)
    })
}
