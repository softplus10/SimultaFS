//! Exclusive maintenance for partially live immutable data packs.
use super::{Error, GcOptions, Loaded, Piece, Result, Volume, intervals::IntervalSet, resources};
use crate::{
    crypto::{self, SecretKey, encryption, objects},
    format::{
        data_chunk::{MAX_PACK_BYTES, MAX_PACK_RECORDS, RecordContext},
        inode::{DataContext, InodeContent},
    },
    storage::s3::{ListedObject, PutResult},
};
use std::collections::{BTreeMap, BTreeSet};

type Id = [u8; 16];

#[derive(Clone, Copy, Debug)]
pub struct CompactOptions {
    /// Assert every other client and maintenance worker is stopped.
    pub offline: bool,
    /// Inventory bound for each tree.
    pub max_objects: usize,
    /// Upper bound on the number of pack replacements in this run.
    pub max_packs: usize,
}

impl Default for CompactOptions {
    fn default() -> Self {
        Self {
            offline: false,
            max_objects: GcOptions::default().max_objects,
            max_packs: 32,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct CompactReport {
    pub bytes_saved_after_gc: u64,
    pub compacted_packs: usize,
    pub snapshot_packs: usize,
    pub shared_packs: usize,
    pub unreduced_packs: usize,
}

struct Candidate {
    pack: Id,
    inode: Id,
    object: ListedObject,
}

struct Scan {
    catalog_etag: String,
    candidates: Vec<Candidate>,
    report: CompactReport,
}

struct RecordPlan<'a> {
    original: &'a Piece,
    spans: Vec<(u64, u64)>,
}

struct RepackPlan<'a> {
    records: BTreeMap<u32, RecordPlan<'a>>,
    encoded_size: u64,
}

impl<'a> RepackPlan<'a> {
    fn build(
        pieces: impl IntoIterator<Item = &'a Piece>,
        overhead: u64,
        old_size: u64,
    ) -> Result<Option<Self>> {
        let mut records = BTreeMap::new();
        for piece in pieces {
            let record = records
                .entry(piece.record_offset)
                .or_insert_with(|| RecordPlan {
                    original: piece,
                    spans: Vec::new(),
                });
            if piece.chunk_len != record.original.chunk_len || piece.data != record.original.data {
                return Err(Error::Invalid);
            }
            let start = u64::from(piece.chunk_offset);
            record.spans.push((start, start + u64::from(piece.len)));
        }
        let mut encoded_size = 0;
        let mut record_count = 0;
        for record in records.values_mut() {
            let merged = IntervalSet::from_ranges(std::mem::take(&mut record.spans));
            encoded_size += merged.total_len() + merged.len() as u64 * overhead;
            record_count += merged.len();
            record.spans = merged.into_vec();
        }
        if records.is_empty()
            || encoded_size >= old_size
            || encoded_size > MAX_PACK_BYTES
            || record_count > MAX_PACK_RECORDS
        {
            return Ok(None);
        }
        Ok(Some(Self {
            records,
            encoded_size,
        }))
    }
}

impl Volume {
    /// Compact one-owner data packs under exclusive maintenance. S3 uploads
    /// precede the root CAS; normal GC collects the old objects after retirement.
    pub async fn compact_packs(&self, options: CompactOptions) -> Result<CompactReport> {
        if !options.offline || options.max_objects == 0 || options.max_packs == 0 {
            return Err(Error::Invalid);
        }
        let Scan {
            catalog_etag,
            candidates,
            mut report,
        } = self
            .transaction_once(|view| async move { view.scan_compaction(options.max_objects).await })
            .await?;
        for candidate in &candidates {
            if report.compacted_packs >= options.max_packs {
                break;
            }
            let catalog_etag = &catalog_etag;
            let saved = self
                .transaction_once(
                    |view| async move { view.compact_one(candidate, catalog_etag).await },
                )
                .await
                .map_err(|error| {
                    Error::Other(
                        format!(
                            "compact {} after {} replacements: {error}",
                            candidate.object.key, report.compacted_packs
                        )
                        .into(),
                    )
                })?;
            if let Some(bytes) = saved {
                report.compacted_packs += 1;
                report.bytes_saved_after_gc = report
                    .bytes_saved_after_gc
                    .checked_add(bytes)
                    .ok_or(Error::TooLarge)?;
            } else {
                report.shared_packs += 1;
            }
        }
        Ok(report)
    }

    async fn scan_compaction(&self, limit: usize) -> Result<Scan> {
        self.validate_snapshot_header().await?;
        let inventory = self.gc_inventory(limit).await?;
        let catalog = self.read_snapshot_catalog().await?;
        let live = self.reachable(&inventory).await?;
        let mut protected = BTreeSet::new();
        for snapshot in &catalog.catalog.snapshots {
            let saved = self.snapshot_inventory(snapshot, &inventory, limit).await?;
            let tree = self.snapshot_volume(snapshot).reachable(&saved).await?;
            protected.extend(
                tree.packs
                    .keys()
                    .filter(|id| live.packs.contains_key(*id))
                    .copied(),
            );
        }
        let mut report = CompactReport::default();
        let mut by_inode: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
        for (pack, (stamp, referrers)) in &live.packs {
            if protected.contains(pack) {
                report.snapshot_packs += 1;
            } else if referrers.len() != 1 || !referrers.contains(&stamp.owner) {
                report.shared_packs += 1;
            } else {
                by_inode.entry(stamp.owner).or_default().insert(*pack);
            }
        }
        drop(live);

        let mut candidates = Vec::new();
        for (inode, packs) in by_inode {
            let mut loaded = self.load(inode).await?;
            self.hydrate_file(&mut loaded).await?;
            let InodeContent::Chunks(contents) = &loaded.body.content else {
                return Err(Error::Invalid);
            };
            let _plan_memory = self.resources.memory(contents.extents.len() as u64 * 128)?;
            let overhead = (encryption::nonce_size(&loaded.suite)? + encryption::TAG_SIZE) as u64;
            let mut by_pack: BTreeMap<_, Vec<_>> = BTreeMap::new();
            for piece in contents
                .extents
                .iter()
                .filter(|p| packs.contains(&p.object))
            {
                by_pack.entry(piece.object).or_default().push(piece);
            }
            for (pack, pieces) in by_pack {
                let object = inventory
                    .get(&self.data_name(&pack))
                    .ok_or(Error::Missing)?;
                if RepackPlan::build(pieces, overhead, object.size)?.is_some() {
                    candidates.push(Candidate {
                        pack,
                        inode,
                        object: object.clone(),
                    });
                } else {
                    report.unreduced_packs += 1;
                }
            }
        }
        Ok(Scan {
            catalog_etag: catalog.etag,
            candidates,
            report,
        })
    }

    async fn compact_one(&self, candidate: &Candidate, catalog_etag: &str) -> Result<Option<u64>> {
        if self.read_snapshot_catalog().await?.etag != catalog_etag {
            return Err(Error::Conflict);
        }
        let mut loaded = self.load(candidate.inode).await?;
        if loaded.body.nlink == 0 {
            return Err(Error::Conflict);
        }
        self.hydrate_file(&mut loaded).await?;
        let InodeContent::Chunks(content) = &loaded.body.content else {
            return Err(Error::Conflict);
        };
        let selected = content
            .extents
            .iter()
            .filter(|p| p.object == candidate.pack);
        if selected
            .clone()
            .any(|piece| piece.lifetime.owner != candidate.inode)
        {
            return Err(Error::Conflict);
        }
        if let Some((sharing, _)) = self.read_shared_pack(&candidate.pack).await?
            && (sharing.sealed || sharing.inodes.as_slice() != [candidate.inode])
        {
            return Ok(None);
        }

        let _plan_memory = self.resources.memory(content.extents.len() as u64 * 128)?;
        let overhead = (encryption::nonce_size(&loaded.suite)? + encryption::TAG_SIZE) as u64;
        let plan =
            RepackPlan::build(selected, overhead, candidate.object.size)?.ok_or(Error::Conflict)?;
        let new_id = crypto::random_uuid()?;
        let new_key = self.data_name(&new_id);
        let _output_memory = self.resources.work_memory(plan.encoded_size * 2 + 4096)?;
        let mut encoded = Vec::with_capacity(plan.encoded_size as usize);
        let mut replacements = BTreeMap::new();
        for (old_offset, record) in plan.records {
            let _record_memory = self
                .resources
                .work_memory(resources::record_buffer_bytes(record.original.chunk_len))?;
            let plain = self
                .read_compaction_record(&loaded, record.original, &candidate.object, overhead)
                .await?;
            let mut spans = Vec::with_capacity(record.spans.len());
            for (start, end) in record.spans {
                let range = plain
                    .get(start as usize..end as usize)
                    .ok_or(Error::Invalid)?;
                let data = DataContext {
                    id: crypto::random_uuid()?,
                    key: crypto::random_array()?,
                };
                let record_offset = encoded.len() as u32;
                let context = RecordContext {
                    filesystem_id: &self.fs_id,
                    data_id: &data.id,
                    object_key: &new_key,
                    offset: record_offset,
                };
                encoded.extend_from_slice(&objects::seal_record(
                    &SecretKey::from_bytes(data.key),
                    &context,
                    &loaded.suite,
                    range,
                )?);
                spans.push((
                    start as u32,
                    Piece::whole(0, range.len() as u32, new_id, record_offset, data),
                ));
            }
            replacements.insert(old_offset, spans);
        }
        if encoded.len() as u64 != plan.encoded_size {
            return Err(Error::Invalid);
        }
        let mut body = loaded.body.clone();
        let InodeContent::Chunks(content) = &mut body.content else {
            return Err(Error::Invalid);
        };
        for piece in content
            .extents
            .iter_mut()
            .filter(|p| p.object == candidate.pack)
        {
            let spans = replacements
                .get(&piece.record_offset)
                .ok_or(Error::Invalid)?;
            let index = spans.partition_point(|(start, _)| *start <= piece.chunk_offset);
            let (start, replacement) = index
                .checked_sub(1)
                .and_then(|i| spans.get(i))
                .ok_or(Error::Invalid)?;
            *piece = Piece {
                offset: piece.offset,
                len: piece.len,
                chunk_offset: piece.chunk_offset - start,
                ..replacement.clone()
            };
            piece.validate()?;
        }
        body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
        if self.store.head_etag(&candidate.object.key).await? != candidate.object.etag {
            return Err(Error::Conflict);
        }
        if !matches!(
            self.store.put_data(&new_key, encoded, None).await?,
            PutResult::Applied(_)
        ) {
            return Err(Error::Conflict);
        }
        self.publish_file_expected_inner(&loaded, body, Some(&loaded.etag))
            .await?;
        Ok(Some(candidate.object.size - plan.encoded_size))
    }

    async fn read_compaction_record(
        &self,
        loaded: &Loaded,
        piece: &Piece,
        object: &ListedObject,
        overhead: u64,
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        let result = self
            .store
            .get_data_range(
                &object.key,
                u64::from(piece.record_offset),
                piece.chunk_len as usize + overhead as usize,
            )
            .await?
            .ok_or(Error::ChunkMissing)?;
        if result.etag != object.etag {
            return Err(Error::Conflict);
        }
        let context = RecordContext {
            filesystem_id: &self.fs_id,
            data_id: &piece.data.id,
            object_key: &object.key,
            offset: piece.record_offset,
        };
        Ok(objects::open_record(
            &SecretKey::from_bytes(piece.data.key),
            &context,
            &loaded.suite,
            piece.chunk_len,
            &result.bytes,
        )?)
    }
}
