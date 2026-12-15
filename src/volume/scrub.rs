//! Authenticate reachable data records without changing filesystem content.
use super::gc::Inventory;
use super::{Error, Loaded, Piece, Result, Volume, resources};
use crate::format::header::Algorithm;
use std::{collections::BTreeMap, sync::Arc};
use tokio::task::JoinSet;

#[derive(Clone, Copy, Debug)]
pub struct ScrubOptions {
    /// Maximum inventory objects per tree.
    pub max_objects: usize,
    /// Maximum unique pack records across the live tree and all snapshots.
    pub max_records: usize,
}

impl Default for ScrubOptions {
    fn default() -> Self {
        Self {
            max_objects: super::GcOptions::default().max_objects,
            max_records: 1_000_000,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ScrubReport {
    pub live_inodes: usize,
    pub snapshots: usize,
    pub snapshot_inodes: usize,
    pub checked_packs: usize,
    pub checked_records: usize,
    /// Plaintext bytes authenticated in pack records, including shared records once.
    pub checked_bytes: u64,
}

type Records = BTreeMap<([u8; 16], u32), Record>;

struct Record {
    piece: Piece,
    suite: Algorithm,
    inode: [u8; 16],
}

impl Volume {
    /// Authenticate committed live and saved snapshot data, aborting if the
    /// content root or physical inventory changes during the scan.
    pub async fn scrub(&self, options: ScrubOptions) -> Result<ScrubReport> {
        if options.max_objects == 0 || options.max_records == 0 {
            return Err(Error::Invalid);
        }
        // Return the scan result as a value so the read-only transaction
        // validates the content root even when verification failed.
        self.transaction_once(|view| async move {
            let inventory = view.gc_inventory(options.max_objects).await?;
            let result = view.scrub_inner(options, &inventory).await;
            let checked = match view.gc_inventory(options.max_objects).await {
                Ok(current) if current != inventory => Err(Error::Conflict),
                Ok(_) => result,
                Err(check) => match result {
                    Ok(_) => Err(check),
                    Err(scan) => Err(Error::Other(
                        format!("{scan}; could not recheck inventory: {check}").into(),
                    )),
                },
            };
            Ok(checked)
        })
        .await?
    }

    async fn scrub_inner(
        self: &Arc<Self>,
        options: ScrubOptions,
        inventory: &Inventory,
    ) -> Result<ScrubReport> {
        let catalog = self.read_inventory_catalog(inventory).await?.catalog;
        let mut records = Records::new();
        let mut record_memory = self.resources.memory(0)?;
        let mut bytes_reserved = 0u64;
        let mut inspect = |inode: &Loaded, piece: &Piece| -> Result<()> {
            let key = (piece.object, piece.record_offset);
            if let Some(seen) = records.get(&key) {
                if seen.piece.chunk_len != piece.chunk_len
                    || seen.piece.data != piece.data
                    || seen.suite != inode.suite
                {
                    return Err(Error::Other(
                        format!(
                            "pack {} offset {} has inconsistent authenticated record references",
                            uuid::Uuid::from_bytes(piece.object),
                            piece.record_offset,
                        )
                        .into(),
                    ));
                }
                return Ok(());
            }
            if records.len() >= options.max_records {
                return Err(Error::Other("scrub exceeds --max-records".into()));
            }
            // Charge the copied descriptor, suite parameters, and map overhead.
            bytes_reserved = bytes_reserved
                .checked_add(256 + inode.suite.parameters.len() as u64)
                .ok_or(Error::TooLarge)?;
            record_memory.resize(bytes_reserved)?;
            records.insert(
                key,
                Record {
                    piece: piece.clone(),
                    suite: inode.suite.clone(),
                    inode: inode.body.id,
                },
            );
            Ok(())
        };

        let live = self
            .reachable_with_records(inventory, &mut inspect)
            .await
            .map_err(|error| Error::Other(format!("scrub live tree: {error}").into()))?;
        let mut report = ScrubReport {
            live_inodes: live.inodes.len(),
            snapshots: catalog.snapshots.len(),
            ..Default::default()
        };
        drop(live);
        for snapshot in &catalog.snapshots {
            let result = async {
                let saved = self
                    .snapshot_inventory(snapshot, inventory, options.max_objects)
                    .await?;
                self.snapshot_volume(snapshot)
                    .reachable_with_records(&saved, &mut inspect)
                    .await
            }
            .await;
            let tree = result.map_err(|error| {
                Error::Other(
                    format!(
                        "scrub snapshot {}: {error}",
                        uuid::Uuid::from_bytes(snapshot.id)
                    )
                    .into(),
                )
            })?;
            report.snapshot_inodes = report
                .snapshot_inodes
                .checked_add(tree.inodes.len())
                .ok_or(Error::TooLarge)?;
        }

        self.verify_records(records, inventory, &mut report).await?;
        Ok(report)
    }

    async fn verify_records(
        self: &Arc<Self>,
        mut records: Records,
        inventory: &Inventory,
        report: &mut ScrubReport,
    ) -> Result<()> {
        let mut jobs = JoinSet::new();
        let mut last_pack = None;
        while let Some((&(pack, offset), _)) = records.first_key_value() {
            let name = self.data_name(&pack);
            let etag = inventory[&name].etag.clone();
            let mut batch = Vec::new();
            let mut len = 0;
            let mut plaintext = 0;
            // Reserve before spawning. Under memory pressure shorten the
            // range or wait for a running job to release its buffers.
            while let Some((&(object, start), record)) = records.first_key_value() {
                let chunk = record.piece.chunk_len;
                if object != pack
                    || start as usize != offset as usize + len
                    || (!batch.is_empty() && plaintext + chunk as usize > self.writer.pack_size)
                {
                    break;
                }
                let size = Self::data_record_len(&record.piece, &record.suite)?;
                let memory = loop {
                    match self
                        .resources
                        .work_memory(resources::record_buffer_bytes(chunk))
                    {
                        Err(Error::NoMemory) if !batch.is_empty() => break None,
                        Err(Error::NoMemory) if !jobs.is_empty() => {
                            jobs.join_next().await.unwrap()??;
                        }
                        result => break Some(result?),
                    }
                };
                let Some(memory) = memory else { break };
                let (_, record) = records.pop_first().unwrap();
                batch.push((record, size, memory));
                len += size;
                plaintext += chunk as usize;
            }
            if last_pack != Some(pack) {
                last_pack = Some(pack);
                report.checked_packs += 1;
            }
            report.checked_records += batch.len();
            report.checked_bytes = report
                .checked_bytes
                .checked_add(plaintext as u64)
                .ok_or(Error::TooLarge)?;
            let view = self.clone();
            jobs.spawn(async move { view.verify_range(&name, &etag, offset, len, batch).await });
            if jobs.len() >= self.writer.parallelism {
                jobs.join_next().await.unwrap()??;
            }
        }
        while let Some(job) = jobs.join_next().await {
            job??;
        }
        Ok(())
    }

    async fn verify_range(
        &self,
        name: &str,
        etag: &str,
        offset: u32,
        len: usize,
        batch: Vec<(Record, usize, resources::Memory)>,
    ) -> Result<()> {
        let range = self
            .store
            .get_data_range(name, u64::from(offset), len)
            .await
            .map_err(Error::from)
            .and_then(|range| range.ok_or(Error::ChunkMissing))
            .map_err(|e| batch[0].0.error(name, e))?;
        if range.etag != etag {
            return Err(Error::Conflict);
        }
        for (record, size, _) in &batch {
            let start = (record.piece.record_offset - offset) as usize;
            let bytes = range
                .bytes
                .get(start..start + size)
                .ok_or_else(|| record.error(name, Error::ChunkMissing))?;
            self.open_data_record(name, &record.piece, &record.suite, bytes)
                .map_err(|e| record.error(name, e))?;
        }
        Ok(())
    }
}

impl Record {
    fn error(&self, name: &str, error: Error) -> Error {
        Error::Other(
            format!(
                "scrub pack {name} offset {} (inode {}): {error}",
                self.piece.record_offset,
                uuid::Uuid::from_bytes(self.inode)
            )
            .into(),
        )
    }
}
