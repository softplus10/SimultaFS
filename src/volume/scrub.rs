//! Authenticate reachable data records without changing filesystem content.
use super::{Error, Loaded, Piece, Result, Volume, resources};
use crate::format::header::Algorithm;
use std::collections::BTreeMap;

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
        self.transaction_once(|view| async move { view.scrub_inner(options).await })
            .await
    }

    async fn scrub_inner(&self, options: ScrubOptions) -> Result<ScrubReport> {
        let inventory = self.gc_inventory(options.max_objects).await?;
        let catalog = self.read_inventory_catalog(&inventory).await?.catalog;
        let mut records: BTreeMap<_, Record> = BTreeMap::new();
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
            .reachable_with_records(&inventory, &mut inspect)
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
                    .snapshot_inventory(snapshot, &inventory, options.max_objects)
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

        let mut last_pack = None;
        for ((pack, offset), record) in records {
            let pack_name = self.data_name(&pack);
            let _memory = self
                .resources
                .work_memory(resources::record_buffer_bytes(record.piece.chunk_len))?;
            self.read_data_record(
                &record.piece,
                &record.suite,
                Some(&inventory[&pack_name].etag),
            )
            .await
            .map_err(|error| {
                Error::Other(
                    format!(
                        "scrub pack {pack_name} offset {offset} (inode {}): {error}",
                        uuid::Uuid::from_bytes(record.inode),
                    )
                    .into(),
                )
            })?;
            if last_pack != Some(pack) {
                last_pack = Some(pack);
                report.checked_packs += 1;
            }
            report.checked_records += 1;
            report.checked_bytes = report
                .checked_bytes
                .checked_add(u64::from(record.piece.chunk_len))
                .ok_or(Error::TooLarge)?;
        }
        drop(record_memory);
        if inventory != self.gc_inventory(options.max_objects).await? {
            return Err(Error::Other(
                "scrub inventory changed during verification".into(),
            ));
        }
        Ok(report)
    }
}
