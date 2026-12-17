//! Client working-state generations and bounded immutable-chunk upload pipeline.
mod edits;
pub(super) use edits::LocalGenerations;
pub(crate) mod export;
mod persistent;
mod spool;
mod upload;

use self::{edits::PendingEdits, spool::SpoolStore, upload::UploadPipeline};
use super::{
    CAS_ATTEMPTS, Error, Loaded, MetadataUpdate, Piece, Result, Volume, intervals::IntervalSet,
    pieces,
};
use crate::format::{
    inode::{self, ChunkedContent, InodeBody, InodeContent},
    metadata::{Metadata, Timestamp},
};
use std::{fs::File, path::PathBuf, sync::Arc};
use zeroize::Zeroizing;

pub struct FileSession {
    volume: Arc<Volume>,
    pub base: Loaded,
    pub size: u64,
    pub metadata: Metadata,
    cache_dir: PathBuf,
    working_memory: super::resources::Memory,
    spool: SpoolStore,
    uploads: UploadPipeline,
    edits: PendingEdits,
    pub(super) persistent: Option<super::persistent_writeback::Receipt>,
    persistent_dirty: bool,
    persistent_owner: Option<Arc<super::persistent_writeback::Producer>>,
    journal_suspended: bool,
    pub(super) recovering: bool,
}

impl FileSession {
    /// A new local handle joins this inode's working state. Clean states can
    /// adopt a newer server version; pending writes/errors must remain visible
    /// to all local handles until their commit barrier resolves them.
    pub async fn validate_open(&mut self) -> Result<()> {
        if !self.edits.changed && self.uploads.is_idle() {
            let view = self.volume.metadata_read_view().await?;
            if view.inode_etag(self.base.body.id).await? != self.base.etag {
                let latest = view.load(self.base.body.id).await?;
                self.refresh_from(false, Some(latest)).await?;
            }
        }
        Ok(())
    }

    pub async fn refresh_after_flock(&mut self) -> Result<()> {
        if self.edits.changed || !self.uploads.is_idle() {
            return Ok(());
        }
        if let Some(local) = self.volume.local_namespace() {
            local.refresh_if_needed(&self.volume, true).await?;
        }
        let view = self.volume.fresh_read_view().await?;
        let latest = view.load(self.base.body.id).await?;
        if latest.etag != self.base.etag {
            self.refresh_from(false, Some(latest)).await?;
        }
        Ok(())
    }

    pub(super) fn new(
        volume: Arc<Volume>,
        base: Loaded,
        file: File,
        size: u64,
        cache_dir: PathBuf,
    ) -> Result<Self> {
        let inline = matches!(&base.body.content, InodeContent::Inline(_))
            || matches!(&base.body.content, InodeContent::Indexed(root) if root.size <= inode::FILE_INLINE_SIZE as u64);
        let mut spool = SpoolStore::new(
            volume.resources.clone(),
            file,
            size,
            inline,
            volume.journal().is_some(),
        )?;
        match &base.body.content {
            InodeContent::Inline(bytes) => spool.write_all_at(bytes, 0)?,
            InodeContent::Indexed(root) if root.size <= inode::FILE_INLINE_SIZE as u64 => {
                spool.write_all_at(&root.inline, 0)?
            }
            _ => {}
        }
        let metadata = base.body.metadata.clone();
        let edits = PendingEdits::new(&base);
        let working_memory = volume.resources.memory(0)?;
        Ok(Self {
            volume,
            base,
            size,
            metadata,
            cache_dir,
            working_memory,
            spool,
            uploads: UploadPipeline::new(),
            edits,
            persistent: None,
            persistent_dirty: false,
            persistent_owner: None,
            journal_suspended: false,
            recovering: false,
        })
    }

    fn account_metadata(&mut self, extra: usize) -> Result<()> {
        let count = self.spool.cached_len()
            + self.uploads.staged_len()
            + self.edits.metadata_count()
            + extra;
        self.working_memory
            .resize((count as u64).checked_mul(128).ok_or(Error::TooLarge)?)
    }

    pub(super) fn evict_clean_spool(&mut self) -> Result<()> {
        if self.edits.changed {
            return Ok(());
        }
        if self.spool.evict_clean(self.size) {
            self.account_metadata(0)?;
        }
        Ok(())
    }

    fn paged(&self) -> bool {
        !self.volume.store.is_transaction_view()
            && matches!(&self.base.body.content, InodeContent::Indexed(root) if root.size > inode::FILE_INLINE_SIZE as u64)
    }

    pub async fn prepare_edit(&mut self) -> Result<()> {
        if self.paged() {
            return self.account_metadata(0);
        }
        self.prepare().await
    }

    pub async fn prepare(&mut self) -> Result<()> {
        if !matches!(self.base.body.content, InodeContent::Indexed(_)) {
            return self.account_metadata(0);
        }
        self.volume.hydrate_file(&mut self.base).await?;
        self.edits.prune_local_generations(&self.base);
        self.edits
            .extend_base_holes(&self.base, self.spool.visible_size().min(self.size));
        self.account_metadata(0)
    }

    async fn ensure(&mut self, start: u64, end: u64) -> Result<()> {
        let other_meta = self.uploads.staged_len() + self.edits.metadata_count();
        match self
            .spool
            .ensure_range(
                &self.volume,
                &self.base,
                start,
                end,
                &mut self.working_memory,
                other_meta,
            )
            .await
        {
            Err(Error::NoSpace) if !self.edits.changed => {
                self.evict_clean_spool()?;
                let other_meta = self.uploads.staged_len() + self.edits.metadata_count();
                self.spool
                    .ensure_range(
                        &self.volume,
                        &self.base,
                        start,
                        end,
                        &mut self.working_memory,
                        other_meta,
                    )
                    .await
            }
            result => result,
        }
    }

    pub async fn read(&mut self, offset: u64, size: usize) -> Result<Vec<u8>> {
        self.volume.ensure_usable(self.base.body.id)?;
        for _ in 0..CAS_ATTEMPTS {
            match self.read_once(offset, size).await {
                Err(error) if matches!(error, Error::ChunkMissing) || error.is_stale() => {
                    self.refresh(true).await?;
                }
                result => return result,
            }
        }
        Err(Error::Conflict)
    }

    pub async fn read_mapped(&mut self, offset: u64, size: usize) -> Result<Vec<u8>> {
        if !self.spool.is_materialized() && size != 0 && offset < self.size {
            self.volume.ensure_usable(self.base.body.id)?;
            for _ in 0..CAS_ATTEMPTS {
                match self.materialize_mapping().await {
                    Ok(()) => break,
                    Err(error) if matches!(error, Error::ChunkMissing) || error.is_stale() => {
                        self.refresh(true).await?;
                    }
                    Err(error) => return Err(error),
                }
            }
            if !self.spool.is_materialized() {
                return Err(Error::Conflict);
            }
        }
        self.read(offset, size).await
    }

    async fn materialize_mapping(&mut self) -> Result<()> {
        // Keep the authenticated index and mutation history local for writeback.
        self.prepare().await?;
        if let InodeContent::Chunks(content) = &self.base.body.content {
            for batch in content.extents.chunks(32) {
                self.spool
                    .cache_pieces(
                        &self.volume,
                        &self.base,
                        batch.iter().cloned(),
                        &mut self.working_memory,
                        self.uploads.staged_len() + self.edits.metadata_count(),
                    )
                    .await?;
            }
        }
        self.spool.finish_materialization(self.size)?;
        self.base._reader = None;
        Ok(())
    }

    // Internal reads stay on one baseline. Publication must rebase the entire
    // generation, rather than changing its references halfway through sealing.
    async fn read_once(&mut self, offset: u64, size: usize) -> Result<Vec<u8>> {
        let len = self.size.saturating_sub(offset).min(size as u64) as usize;
        if len == 0 {
            return Ok(Vec::new());
        }
        self.ensure(offset, offset + len as u64).await?;
        let mut bytes = vec![0; len];
        self.spool.read_exact_at(&mut bytes, offset)?;
        Ok(bytes)
    }

    /// Buffer first, then snapshot complete append chunks for background upload.
    /// Waiting for a queue slot is bounded-memory backpressure, not publication.
    pub async fn write(&mut self, offset: u64, bytes: &[u8]) -> Result<usize> {
        self.write_guarded(offset, bytes, None).await
    }

    pub async fn write_guarded(
        &mut self,
        offset: u64,
        bytes: &[u8],
        fence: Option<super::flock::WriteFence>,
    ) -> Result<usize> {
        self.write_guarded_at(offset, bytes, fence, false).await
    }

    pub async fn write_guarded_at(
        &mut self,
        offset: u64,
        bytes: &[u8],
        fence: Option<super::flock::WriteFence>,
        append: bool,
    ) -> Result<usize> {
        // A dirty generation owns its original grant. Complete it before
        // accepting bytes from a different open or ownership incarnation.
        if !bytes.is_empty() && self.edits.changed && self.edits.fence != fence {
            self.commit().await?;
            if self.volume.local_namespace_enabled() {
                self.volume
                    .commit_queue()
                    .ok_or(Error::Invalid)?
                    .barrier()
                    .await?;
                self.volume.ensure_usable(self.base.body.id)?;
            }
        }
        let position = if append { self.size } else { offset };
        self.write_from(position, bytes, None, fence).await
    }

    /// Page cache dirties may predate a clean-open refresh. Check their oldest
    /// possible origin so writeback cannot silently replace a remote edit.
    pub async fn write_cached(&mut self, offset: u64, bytes: &[u8], origin: u64) -> Result<usize> {
        let result = self.write_from(offset, bytes, Some(origin), None).await;
        match &result {
            Ok(n) if *n > 0 => self.edits.cached_pending = true,
            Err(_) => self.edits.failed_barrier = true,
            _ => {}
        }
        result
    }

    /// munmap can deliver new pages after the final descriptor's flush. Only
    /// those unattempted generations may commit on release; failed barriers
    /// require an explicit retry and must not be hidden by teardown.
    pub fn needs_release_commit(&self) -> bool {
        self.edits.changed && self.edits.cached_pending && !self.edits.failed_barrier
    }

    /// Automatic close writeback must not silently retry an already failed
    /// barrier or a rejected mapped-page generation. An explicit fsync can retry.
    pub async fn commit_background(&mut self) -> Result<()> {
        if self.edits.failed_barrier {
            return Err(Error::Other(
                "previous writeback failed; explicit fsync is required".into(),
            ));
        }
        self.commit().await
    }

    async fn write_from(
        &mut self,
        offset: u64,
        bytes: &[u8],
        origin: Option<u64>,
        fence: Option<super::flock::WriteFence>,
    ) -> Result<usize> {
        self.volume.ensure_usable(self.base.body.id)?;
        if bytes.is_empty() {
            return Ok(0);
        }
        if origin.is_some() && self.edits.fence.is_some() {
            return Err(Error::Conflict);
        }
        // Cached pages can originate before a remote edit even when partial
        // references keep their old backing object alive. Check the inode itself.
        if origin.is_some()
            && self
                .volume
                .fresh_read_view()
                .await?
                .inode_etag(self.base.body.id)
                .await?
                != self.base.etag
        {
            self.refresh(false).await?;
        }
        for _ in 0..CAS_ATTEMPTS {
            let setup = async {
                self.prepare_edit().await?;
                if let InodeContent::Indexed(root) = &self.base.body.content {
                    if let Some(origin) = origin {
                        let end = offset
                            .checked_add(bytes.len() as u64)
                            .ok_or(Error::TooLarge)?;
                        self.volume
                            .check_index_conflicts(
                                &self.base,
                                &IntervalSet::from_ranges([(offset, end)]),
                                origin,
                                0,
                                false,
                                &self.edits.local_generations,
                            )
                            .await?;
                    } else if !self.edits.changed
                        && let Some(tree) = &root.versions
                    {
                        self.volume.validate_index_root(&self.base, tree).await?;
                    }
                }
                Ok(())
            }
            .await;
            match setup {
                Err(Error::ChunkMissing) => {
                    self.refresh(true).await?;
                    continue;
                }
                result => result?,
            }
            if let Some(origin) = origin {
                let end = offset
                    .checked_add(bytes.len() as u64)
                    .ok_or(Error::TooLarge)?;
                self.edits
                    .check_cached_origin_conflict(&self.base, offset, end, origin)?;
            }
            match self.write_once(offset, bytes, fence).await {
                Err(Error::ChunkMissing) => self.refresh(true).await?,
                result => return result,
            }
        }
        Err(Error::Conflict)
    }

    async fn write_once(
        &mut self,
        offset: u64,
        bytes: &[u8],
        fence: Option<super::flock::WriteFence>,
    ) -> Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or(Error::TooLarge)?;
        self.check_size(end)?;
        if self.edits.ranges.len() >= 65536 {
            return Err(Error::TooLarge);
        }
        if matches!(self.spool.charge(offset, end), Err(Error::NoSpace)) && !self.edits.changed {
            self.evict_clean_spool()?;
        }
        self.spool.charge(offset, end)?;
        self.account_metadata(8)?;
        let base_size = self.base.body.size()?;
        self.spool.write_all_at(bytes, offset)?;
        self.uploads.invalidate_range(offset, end);
        self.edits.fence = fence;
        self.edits.record_write(offset, end, self.size, base_size);
        self.metadata.mtime = Timestamp::now();
        self.metadata.ctime = self.metadata.mtime;
        self.size = self.size.max(end);
        self.persistent_dirty = true;
        if let Err(error) = self.checkpoint_local_async().await {
            self.edits.failed_barrier = true;
            return Err(error);
        }
        // Data was accepted locally. Any later pipeline failure must remain
        // observable at fsync/flush, even if write() itself returns success.
        if (!self.volume.persistent_writeback_enabled()
            || self.size > super::persistent_writeback::SMALL_FILE_LIMIT as u64)
            && let Err(e) = self.seal_gaps(false).await
        {
            self.uploads.record_error(e);
        }
        Ok(bytes.len())
    }

    fn check_size(&self, size: u64) -> Result<()> {
        if size > i64::MAX as u64 {
            Err(Error::TooLarge)
        } else {
            Ok(())
        }
    }

    pub fn resize(&mut self, size: u64) -> Result<()> {
        self.volume.ensure_usable(self.base.body.id)?;
        self.check_size(size)?;
        if size == self.size {
            return Ok(());
        }
        self.account_metadata(4)?;
        self.spool.set_len(size)?;
        self.edits.record_resize(self.size, size);
        self.uploads.truncate(size);
        self.size = size;
        self.metadata.mtime = Timestamp::now();
        self.metadata.ctime = self.metadata.mtime;
        self.persistent_dirty = true;
        self.checkpoint_local()
    }

    fn reusable(&self) -> Vec<Piece> {
        let limit = self.spool.visible_size().min(self.size);
        let mut result = Vec::new();
        for piece in pieces(&self.base.body) {
            let Some(piece) = piece.clip(0, limit) else {
                continue;
            };
            let mut retained =
                IntervalSet::from_ranges([(piece.offset, piece.offset + u64::from(piece.len))]);
            retained.subtract(&self.edits.ranges);
            result.extend(retained.iter().filter_map(|&(a, b)| piece.clip(a, b)));
        }
        result.extend(self.uploads.staged_pieces().cloned());
        result.sort_by_key(|p| p.offset);
        let mut merged: Vec<Piece> = Vec::new();
        for piece in result {
            if let Some(last) = merged.last_mut()
                && last.offset + u64::from(last.len) == piece.offset
                && last.object == piece.object
                && last.record_offset == piece.record_offset
                && last.chunk_len == piece.chunk_len
                && last.chunk_offset + last.len == piece.chunk_offset
            {
                last.len += piece.len;
            } else {
                merged.push(piece);
            }
        }
        merged
    }

    fn gaps(&self) -> Vec<(u64, u64)> {
        if self.paged() {
            // Untouched bytes (including holes) stay in the immutable base.
            let mut dirty = self.edits.ranges.clone();
            dirty.subtract(&IntervalSet::from_ranges(
                self.uploads
                    .staged_pieces()
                    .map(|p| (p.offset, p.offset + u64::from(p.len))),
            ));
            return dirty.into_vec();
        }
        let covered = IntervalSet::from_ranges(
            self.reusable()
                .into_iter()
                .map(|p| (p.offset, p.offset + u64::from(p.len)))
                .chain(self.edits.holes.iter().copied()),
        );
        covered.gaps_within(self.size)
    }

    async fn stage(&mut self, ranges: &[(u64, u32)]) -> Result<()> {
        let bytes = ranges.iter().map(|(_, len)| *len as usize).sum();
        self.uploads
            .wait_for_slot(&self.volume, bytes, ranges.len())
            .await?;
        if self.uploads.has_error() {
            return Ok(());
        }
        self.account_metadata(ranges.len())?;
        let mut snapshots = Vec::with_capacity(ranges.len());
        for &(offset, len) in ranges {
            let memory = self.reserve_snapshot_memory(len).await?;
            let bytes = Zeroizing::new(self.read_once(offset, len as usize).await?);
            snapshots.push(super::packs::RecordSnapshot {
                offset,
                bytes,
                memory,
                journal_receipt: self
                    .persistent
                    .filter(|_| self.size <= super::persistent_writeback::SMALL_FILE_LIMIT as u64),
            });
        }
        self.uploads
            .enqueue(&self.volume, &self.base, snapshots)
            .await
    }

    async fn reserve_snapshot_memory(&mut self, len: u32) -> Result<super::resources::Memory> {
        // Snapshots live until upload. Leave the normal 25% work headroom
        // available for metadata and commit/read working memory.
        let bytes = super::resources::record_buffer_bytes(len);
        loop {
            match self.volume.resources.memory(bytes) {
                Ok(memory) => return Ok(memory),
                Err(Error::NoMemory) => {
                    // Prefer a running upload so the pending pack can keep filling.
                    if !self.volume.packs.wait_for_upload().await {
                        self.volume.packs.flush_pending(&self.volume);
                        if !self.volume.packs.wait_for_upload().await {
                            // A completion may have raced with the scan.
                            return self.volume.resources.memory(bytes);
                        }
                    }
                    self.uploads.poll();
                    if let Some(error) = self.uploads.take_error() {
                        // write/commit latch sealing errors before returning.
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Seal dirty ranges together, without padding or reading untouched bytes.
    /// Only complete append records are sent before the commit barrier.
    async fn seal_gaps(&mut self, finalize: bool) -> Result<()> {
        self.uploads.poll();
        if self.uploads.has_error() || self.size <= inode::FILE_INLINE_SIZE as u64 {
            return Ok(());
        }
        let append_start = match &self.base.body.content {
            InodeContent::Chunks(_) | InodeContent::Indexed(_) => self.base.body.size()?,
            _ => 0,
        };
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        for (mut start, end) in self.gaps() {
            if !finalize {
                start = start.max(append_start);
            }
            while start < end {
                let len = (end - start).min(self.volume.writer.chunk_size as u64) as u32;
                if !finalize && (len as usize) < self.volume.writer.chunk_size {
                    break;
                }
                if !batch.is_empty()
                    && (bytes + len as usize > self.volume.writer.chunk_size
                        || batch.len() == crate::format::data_chunk::MAX_PACK_RECORDS)
                {
                    self.stage(&batch).await?;
                    batch.clear();
                    bytes = 0;
                    if self.uploads.has_error() {
                        return Ok(());
                    }
                }
                batch.push((start, len));
                bytes += len as usize;
                start += u64::from(len);
            }
        }
        if !batch.is_empty() {
            self.stage(&batch).await?;
        }
        Ok(())
    }

    /// Caller serializes this barrier with writes. FUSE holds the per-file
    /// session mutex through publication: later writes enter the next generation.
    pub fn clear_setid(&mut self) -> Result<()> {
        self.volume.ensure_usable(self.base.body.id)?;
        let mode = self.metadata.mode & !0o6000;
        if mode != self.metadata.mode {
            self.metadata.mode = mode;
            self.edits.attributes.mode = Some(mode);
            self.edits.changed = true;
            self.persistent_dirty = true;
            self.checkpoint_local()?;
        }
        Ok(())
    }

    /// Exact allocation for getattr. Count the base bytes hidden by dirty
    /// ranges and truncation only when the base itself contains holes.
    pub async fn stat_allocation(&self) -> Result<u64> {
        let InodeContent::Indexed(root) = &self.base.body.content else {
            return Ok(self.allocated_size());
        };
        if root.allocated == root.size || !self.edits.changed {
            return Ok(self.allocated_size());
        }
        let visible = self.spool.visible_size().min(self.size);
        let mut replaced = self.edits.ranges.clone();
        replaced.insert(visible, root.size);
        let old = if visible == 0 {
            root.allocated
        } else {
            self.volume
                .overlapping_allocation(&self.base, &replaced)
                .await?
        };
        root.allocated
            .checked_sub(old)
            .and_then(|n| n.checked_add(self.edits.ranges.total_len()))
            .ok_or(Error::Invalid)
    }

    /// Synchronous estimate. Use stat_allocation for pending sparse edits.
    pub fn allocated_size(&self) -> u64 {
        if let InodeContent::Indexed(root) = &self.base.body.content {
            let visible = self.spool.visible_size().min(self.size);
            if root.allocated == root.size {
                return self.size - self.edits.holes.total_len();
            }
            let beyond = self
                .edits
                .ranges
                .iter()
                .map(|&(a, b)| b.saturating_sub(a.max(visible)))
                .sum::<u64>();
            return root.allocated.min(visible) + beyond;
        }
        self.size - self.edits.holes.total_len()
    }

    pub fn is_dirty(&self) -> bool {
        self.edits.changed
    }

    pub fn update_metadata(&mut self, update: &MetadataUpdate, actor: (u32, u32)) -> Result<()> {
        self.volume.ensure_usable(self.base.body.id)?;
        if update.is_empty() {
            return Ok(());
        }
        self.metadata = update.apply(&self.metadata, actor)?;
        self.edits.attributes.accumulate(update);
        self.edits.attributes_actor = Some(actor);
        self.edits.changed = true;
        self.persistent_dirty = true;
        self.checkpoint_local()
    }

    /// Append/resize conflicts retain first-CAS-wins. Ordinary disjoint byte
    /// writes merge using persisted mutation history, including within one chunk.
    pub async fn commit(&mut self) -> Result<()> {
        let result = self.commit_generation().await;
        self.edits.failed_barrier = result.is_err();
        if result.is_ok() {
            self.edits.cached_pending = false;
        }
        result
    }

    // A failed publication still owns the dirty spool. Rebuild dependent
    // metadata on the next attempt and let seal_gaps refill only the ranges
    // whose physical names have expired. Never infer expiry from ESTALE.
    fn retry_expired(&mut self, error: &Error) -> bool {
        if let Error::Other(source) = error
            && let Some(expired) =
                source.downcast_ref::<crate::storage::namespace::UploadEpochExpired>()
        {
            self.uploads.discard_expired(expired.closed_epoch);
            return true;
        }
        false
    }

    async fn commit_generation(&mut self) -> Result<()> {
        for _ in 0..CAS_ATTEMPTS {
            match self.commit_once().await {
                Ok(()) => return Ok(()),
                Err(ref error) if self.retry_expired(error) => continue,
                Err(Error::Conflict) if !self.recovering => self.refresh(false).await?,
                Err(Error::ChunkMissing) if !self.recovering => self.refresh(true).await?,
                Err(e) => return Err(e),
            }
        }
        Err(Error::Conflict)
    }

    /// Retire cached bytes as a unit, preserving only explicit local changes.
    /// Drain uploads first so replacing the session cannot hide a latched error.
    async fn refresh(&mut self, missing_chunk: bool) -> Result<()> {
        if missing_chunk && self.volume.store.is_transaction_view() {
            return Err(Error::stale());
        }
        self.refresh_from(missing_chunk, None).await
    }

    async fn refresh_from(&mut self, missing_chunk: bool, mut first: Option<Loaded>) -> Result<()> {
        self.uploads.drain(&self.volume).await;
        // Publication may already be known even if unlinking the local record
        // failed. Finish that ACK before replacing a clean session/its producer.
        if !self.edits.changed {
            self.finish_local_ack_async().await?;
        }
        let mut unavailable = None;
        for _ in 0..CAS_ATTEMPTS {
            let latest = match first.take() {
                Some(latest) => latest,
                None => match self
                    .volume
                    .fresh_read_view()
                    .await?
                    .load(self.base.body.id)
                    .await
                {
                    Err(Error::Missing) => return Err(Error::stale()),
                    result => result?,
                },
            };
            if let Some(receipt) = self.persistent
                && !self.persistent_dirty
                && latest.body.writeback_receipt == Some(receipt.intent)
            {
                // The receipt proves our generation was published, but another
                // writer may since have changed size/data while preserving it.
                // Adopt a completely fresh spool; never relabel old cached bytes
                // with the newer baseline or treat a foreign generation as ours.
                let mut candidate = self.volume.file_unrestored(latest, &self.cache_dir)?;
                let own_generation = self
                    .base
                    .body
                    .generation
                    .checked_add(1)
                    .ok_or(Error::TooLarge)?;
                candidate.edits.local_generations = self.edits.local_generations.clone();
                candidate.edits.local_generations.insert(own_generation);
                candidate.edits.prune_local_generations(&candidate.base);
                self.volume
                    .journal()
                    .ok_or(Error::Invalid)?
                    .blocking(move |j| j.ack(receipt))
                    .await?;

                *self = candidate;
                return Ok(());
            }
            if (missing_chunk && latest.etag == self.base.etag)
                || unavailable.as_ref() == Some(&latest.etag)
            {
                // The current committed version itself is missing data. A reload
                // cannot repair it; do not loop or turn it into zero-filled bytes.
                return Err(Error::ChunkMissing);
            }
            let etag = latest.etag.clone();
            let candidate = if self.edits.changed {
                self.rebase(latest).await
            } else {
                self.volume.file_unrestored(latest, &self.cache_dir)
            };
            match candidate {
                Ok(mut candidate) => {
                    candidate.edits.cached_pending = self.edits.cached_pending;
                    candidate.edits.failed_barrier = self.edits.failed_barrier;
                    candidate.edits.local_generations =
                        std::mem::take(&mut self.edits.local_generations);
                    candidate.edits.prune_local_generations(&candidate.base);
                    if let Some(error) = self.uploads.take_error() {
                        candidate.uploads.record_error(error);
                    }
                    candidate.journal_suspended = false;
                    candidate.persistent_dirty = true;
                    candidate.checkpoint_local_async().await?;
                    let old = self.persistent;
                    *self = candidate;
                    if let (Some(local), Some(owner)) = (self.volume.local_namespace(), old) {
                        local.abandon_uploads(owner).await?;
                    }
                    return Ok(());
                }
                // Another successful commit may have retired this baseline
                // while we were loading it. Retry without dropping local edits.
                Err(Error::ChunkMissing) => unavailable = Some(etag),
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict)
    }

    async fn rebase(&self, mut latest: Loaded) -> Result<Self> {
        if matches!(&latest.body.content, InodeContent::Indexed(root) if root.size > inode::FILE_INLINE_SIZE as u64)
        {
            let ranges = IntervalSet::from_ranges(
                self.edits
                    .ranges
                    .iter()
                    .chain(&self.edits.resize_ranges)
                    .copied(),
            );
            self.volume
                .check_index_conflicts(
                    &latest,
                    &ranges,
                    self.base.body.generation,
                    self.edits
                        .attributes
                        .different_fields(&self.metadata, &latest.body.metadata),
                    self.edits.append_generation || self.edits.resized,
                    &Default::default(),
                )
                .await?;
        } else {
            self.volume.hydrate_file(&mut latest).await?;
        }
        let original_size = self.base.body.size()?;
        self.edits
            .check_rebase_conflicts(&self.base, &latest, &self.metadata)?;
        if let Some(actor) = self.edits.attributes_actor {
            self.edits.attributes.apply(&latest.body.metadata, actor)?;
        }
        let next_metadata = self.edits.attributes.rebase(
            &self.base.body.metadata,
            &latest.body.metadata,
            &self.metadata,
        )?;
        let mut candidate = self.volume.file_unrestored(latest, &self.cache_dir)?;
        candidate.journal_suspended = true;
        candidate.persistent_owner = self.persistent_owner.clone();
        if self.edits.resized {
            if self.spool.visible_size() < original_size {
                candidate.resize(self.spool.visible_size())?;
            }
            candidate.resize(self.size)?;
        }
        for &(start, end) in self.edits.ranges.iter() {
            if end > candidate.size && !self.edits.append_generation && !self.edits.resized {
                return Err(Error::Conflict);
            }
            let mut offset = start;
            while offset < end {
                let len = (end - offset).min(1024 * 1024) as usize;
                let mut bytes = Zeroizing::new(vec![0; len]);
                self.spool.read_exact_at(&mut bytes, offset)?;
                candidate
                    .write_once(offset, &bytes, self.edits.fence)
                    .await?;
                offset += len as u64;
            }
        }
        candidate.metadata = next_metadata;
        if !self.edits.ranges.is_empty() && self.edits.attributes.mtime.is_none() {
            candidate.metadata.mtime = Timestamp::now();
        }
        candidate.metadata.ctime = Timestamp::now();
        candidate.edits.resize_ranges = self.edits.resize_ranges.clone();
        candidate.edits.resized = self.edits.resized;
        candidate.edits.append_generation = self.edits.append_generation;
        candidate.edits.attributes = self.edits.attributes.clone();
        candidate.edits.attributes_actor = self.edits.attributes_actor;
        candidate.edits.fence = self.edits.fence;
        candidate.edits.changed = true;
        Ok(candidate)
    }

    async fn stage_commit(&mut self) -> Result<()> {
        self.volume.ensure_usable(self.base.body.id)?;
        self.checkpoint_local_async().await?;
        if !self.edits.changed && self.uploads.is_idle() {
            return Ok(());
        }
        self.prepare_edit().await?;
        self.uploads.poll();
        if self.edits.changed
            && let Err(e) = self.seal_gaps(true).await
        {
            self.uploads.record_error(e);
        }
        Ok(())
    }
    async fn prepare_commit(&mut self) -> Result<Option<InodeBody>> {
        self.stage_commit().await?;
        self.finish_commit().await
    }
    async fn finish_commit(&mut self) -> Result<Option<InodeBody>> {
        if !self.edits.changed && self.uploads.is_idle() {
            return Ok(None);
        }
        self.uploads.drain(&self.volume).await;
        if let Some(error) = self.uploads.take_error() {
            return Err(error);
        }
        if !self.edits.changed {
            return Ok(None);
        }
        let content = self.build_commit_content().await?;
        let mut body = self.base.body.clone();
        body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
        body.content = content;
        body.metadata = self.metadata.clone();
        if let Some(mutation) = self.edits.build_mutation(body.generation) {
            super::record_mutation(&mut body, mutation)?;
        }
        if let Some(receipt) = self.persistent {
            body.writeback_receipt = Some(receipt.intent);
        }
        Ok(Some(body))
    }

    async fn accept_commit(&mut self, loaded: Loaded) -> Result<()> {
        self.metadata = loaded.body.metadata.clone();
        let expanded = self.base.index.is_some() && self.base._reader.is_none();
        self.base = loaded;
        // Keep small working states hot. Larger sessions resume by path even
        // when the file first became indexed during this open.
        if !expanded
            && !self.spool.is_materialized()
            && self.base._reader.is_some()
            && let Some(i) = &self.base.index
            && [&i.root.extents, &i.root.versions]
                .into_iter()
                .flatten()
                .any(|r| r.child.count > crate::format::file_index::FANOUT as u64)
        {
            self.base.body.content = InodeContent::Indexed(Box::new(i.root.clone()));
            self.base.body.mutations.clear();
            self.base.index = None;
        }
        // Release the writer batch as soon as its immutable tree can serve
        // the private pages. A pending local WAL overlay remains pinned.
        if self.volume.local_namespace().is_none()
            && let Some(reader) = self.base._reader.as_ref().and_then(|r| r.index_reader(&[]))
        {
            self.base._reader = Some(reader);
        }
        self.edits.reset_after_commit(&self.base);
        self.spool.reset_after_commit(self.size);
        self.uploads.reset();
        let _ = self.account_metadata(0);
        self.persistent_dirty = false;
        self.finish_local_ack_async().await
    }

    async fn commit_once(&mut self) -> Result<()> {
        if let Some(body) = self.prepare_commit().await? {
            let published = if self.paged() {
                self.volume
                    .publish_patch(&self.base, body, self.edits.fence)
                    .await
            } else {
                self.volume
                    .publish_file_guarded(&self.base, body, Some(&self.base.etag), self.edits.fence)
                    .await
            };
            if published.as_ref().is_err_and(Error::is_stale) {
                // All uploads were drained before publication. Keep local edits
                // but force a fresh pack and reservation on explicit retry.
                self.uploads.reset();
            }
            let loaded = published?;
            self.accept_commit(loaded).await?;
        }
        Ok(())
    }

    pub(crate) fn batchable(&self) -> bool {
        !self.volume.store.is_transaction_view()
            && self.size <= inode::MAX_INLINE_SIZE as u64
            && self
                .base
                .body
                .size()
                .is_ok_and(|n| n <= inode::MAX_INLINE_SIZE as u64)
            && matches!(
                self.base.body.content,
                InodeContent::Inline(_) | InodeContent::Chunks(_)
            )
            && self.base.index.is_none()
            && self.base.body.mutations.len() < 512
            && self
                .base
                .body
                .mutations
                .iter()
                .map(|m| m.ranges.len())
                .sum::<usize>()
                + 2 * (self.edits.ranges.len() + self.edits.resize_ranges.len())
                <= 2048
            && self.uploads.is_idle()
    }

    /// A failed root never advances a session's base or clears its dirty edits.
    /// Explicit barriers bypass debounce; background failures stay latched.
    pub(crate) async fn commit_small_batch(
        sessions: &mut [&mut Self],
        explicit: &[bool],
    ) -> Vec<Result<()>> {
        if sessions.len() < 2
            || sessions
                .iter()
                .any(|s| !s.batchable() || !Arc::ptr_eq(&s.volume, &sessions[0].volume))
        {
            let mut results = Vec::new();
            for (s, &explicit) in sessions.iter_mut().zip(explicit) {
                results.push(if explicit {
                    s.commit().await
                } else {
                    s.commit_background().await
                });
            }
            return results;
        }
        let volume = sessions[0].volume.clone();
        let budget = sessions.iter().map(|s| s.size * 3 + 8192).sum();
        let memory = volume.resources.work_memory(budget);
        if memory.is_err() {
            let mut results = Vec::new();
            for (s, &explicit) in sessions.iter_mut().zip(explicit) {
                results.push(if explicit {
                    s.commit().await
                } else {
                    s.commit_background().await
                });
            }
            return results;
        }
        let _memory = memory.unwrap();
        let mut results: Vec<Option<Result<()>>> = (0..sessions.len()).map(|_| None).collect();
        let mut indices = Vec::new();
        let mut prepared = Vec::new();
        // Stage ALL eligible files before draining any pack. A per-file drain
        // here sealed one tiny pack per file even when metadata was batched.
        for (i, s) in sessions.iter_mut().enumerate() {
            if !explicit[i] && s.edits.failed_barrier {
                results[i] = Some(Err(Error::Other(
                    "previous writeback failed; explicit fsync is required".into(),
                )));
                continue;
            }
            if let Err(e) = s.stage_commit().await {
                results[i] = Some(Err(e));
            }
        }
        for (i, s) in sessions.iter_mut().enumerate() {
            if results[i].is_some() {
                continue;
            }
            match s.finish_commit().await {
                Ok(Some(body)) => {
                    indices.push(i);
                    prepared.push((s.base.clone(), body, s.edits.fence));
                }
                Ok(None) => results[i] = Some(Ok(())),
                Err(e) => results[i] = Some(Err(e)),
            }
        }
        if let Some(queue) = volume.commit_queue() {
            // Upload every member's revisions concurrently and outside the shared
            // lane; enqueue each as soon as it is ready, then await the shared CAS.
            let mut uploads = tokio::task::JoinSet::new();
            let mut members = std::collections::HashMap::new();
            for (&i, (base, body, fence)) in indices.iter().zip(prepared) {
                let volume = volume.clone();
                let task = uploads.spawn(async move {
                    let etag = base.etag.clone();
                    volume
                        .prepare_publish_guarded(&base, body, Some(&etag), fence)
                        .await
                });
                members.insert(task.id(), i);
            }
            let mut pending = Vec::new();
            while let Some(joined) = uploads.join_next_with_id().await {
                let (i, publish) = match joined {
                    Ok((task, publish)) => (members[&task], publish),
                    Err(error) => (members[&error.id()], Err(Error::from(error))),
                };
                match publish {
                    Ok(publish) => pending.push((i, queue.enqueue(publish).await)),
                    Err(error) => pending.push((i, Err(error))),
                }
            }
            for (i, receiver) in pending {
                let result = match receiver {
                    Ok(receiver) => super::commit_queue::CommitQueue::receive(receiver)
                        .await
                        .and_then(|r| r.loaded()),
                    Err(error) => Err(error),
                };
                results[i] = Some(match result {
                    Ok(loaded) => sessions[i].accept_commit(loaded).await,
                    Err(Error::Conflict) => sessions[i].commit().await,
                    Err(ref error) if sessions[i].retry_expired(error) => {
                        sessions[i].commit().await
                    }
                    Err(error) => Err(error),
                });
            }
        } else if !prepared.is_empty() {
            match Self::publish_small_batch(&volume, &prepared).await {
                Ok(loaded) => {
                    for (&i, loaded) in indices.iter().zip(loaded) {
                        results[i] = Some(sessions[i].accept_commit(loaded).await);
                    }
                }
                Err((failed, error, safe_to_split)) => {
                    drop(prepared);
                    drop(_memory);
                    for (member, &i) in indices.iter().enumerate() {
                        results[i] = Some(
                            if sessions[i].retry_expired(&error)
                                || (safe_to_split && failed != Some(member))
                            {
                                if explicit[i] {
                                    sessions[i].commit().await
                                } else {
                                    sessions[i].commit_background().await
                                }
                            } else {
                                Err(error.clone_preserving_errno("batched writeback"))
                            },
                        );
                    }
                }
            }
        }
        results
            .into_iter()
            .enumerate()
            .map(|(i, r)| {
                let r = r.unwrap();
                sessions[i].edits.failed_barrier = r.is_err();
                if r.is_ok() {
                    sessions[i].edits.cached_pending = false;
                }
                r
            })
            .collect()
    }

    async fn publish_small_batch(
        volume: &Arc<Volume>,
        prepared: &[(Loaded, InodeBody, Option<super::flock::WriteFence>)],
    ) -> std::result::Result<Vec<Loaded>, (Option<usize>, Error, bool)> {
        let namespace = volume
            .store
            .namespace_store()
            .ok_or((None, Error::Invalid, false))?;
        let transaction = namespace
            .begin()
            .await
            .map_err(|e| (None, Error::Other(e), false))?;
        let view = volume.view(transaction.clone());
        let mut loaded = Vec::new();
        for (i, (base, body, fence)) in prepared.iter().enumerate() {
            match view
                .publish_file_guarded(base, body.clone(), Some(&base.etag), *fence)
                .await
            {
                Ok(next) => loaded.push(next),
                Err(error) => {
                    let failed =
                        if matches!(error, Error::Conflict | Error::NoMemory | Error::TooLarge) {
                            None
                        } else {
                            Some(i)
                        };
                    return Err((failed, error, true));
                }
            }
        }
        match namespace.commit(&transaction).await {
            Ok(true) => Ok(loaded),
            Ok(false) => Err((None, Error::Conflict, true)),
            Err(error) => {
                let failed = error
                    .downcast_ref::<crate::storage::namespace::RevisionUploadFailure>()
                    .and_then(|failure| {
                        prepared.iter().position(|(base, _, _)| {
                            volume
                                .inode_name(&base.body.id)
                                .is_ok_and(|key| key == failure.key)
                        })
                    });
                Err((failed, Error::Other(error), failed.is_some()))
            }
        }
    }

    async fn build_commit_content(&mut self) -> Result<InodeContent> {
        if self.size <= inode::FILE_INLINE_SIZE as u64 {
            return Ok(InodeContent::Inline(
                self.read_once(0, self.size as usize).await?,
            ));
        }
        let next = self.reusable();
        if next.len() > crate::format::file_index::MAX_ENTRIES as usize {
            return Err(Error::TooLarge);
        }
        if !self.uploads.all_ready() {
            return Err(Error::Invalid);
        }
        let chunks = ChunkedContent {
            size: self.size,
            extents: next,
        };
        chunks.validate()?;
        Ok(InodeContent::Chunks(chunks))
    }
}

#[cfg(test)]
mod tests;
