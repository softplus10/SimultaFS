//! Session-local references and error delivery for the volume's shared pack writer.
use super::super::{
    Error, Loaded, Piece, Result, Volume,
    packs::{self, RecordSnapshot},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use tokio::task::{JoinError, JoinSet};
type Id = [u8; 16];
type UploadResult = std::result::Result<(Id, Result<()>), JoinError>;
pub(super) struct UploadPipeline {
    staged: BTreeMap<u64, Piece>,
    in_flight: JoinSet<(Id, Result<()>)>,
    observed: BTreeSet<Id>,
    ready: BTreeSet<Id>,
    error: Option<Error>,
}
impl UploadPipeline {
    pub fn new() -> Self {
        Self {
            staged: BTreeMap::new(),
            in_flight: JoinSet::new(),
            observed: BTreeSet::new(),
            ready: BTreeSet::new(),
            error: None,
        }
    }
    pub fn is_idle(&self) -> bool {
        self.error.is_none() && self.in_flight.is_empty()
    }
    pub fn has_error(&self) -> bool {
        self.error.is_some()
    }
    pub fn record_error(&mut self, error: Error) {
        if self.error.is_none() {
            self.error = Some(error);
        }
    }
    pub fn take_error(&mut self) -> Option<Error> {
        self.error.take()
    }
    pub fn staged_len(&self) -> usize {
        self.staged.len()
    }
    pub fn staged_pieces(&self) -> impl Iterator<Item = &Piece> {
        self.staged.values()
    }
    pub fn all_ready(&self) -> bool {
        self.staged.values().all(|p| self.ready.contains(&p.object))
    }
    pub fn invalidate_range(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let mut affected: Vec<_> = self.staged.range(start..end).map(|(&o, _)| o).collect();
        if let Some((&o, p)) = self.staged.range(..start).next_back()
            && p.offset + u64::from(p.len) > start
        {
            affected.push(o);
        }
        for offset in affected {
            let piece = self.staged.remove(&offset).unwrap();
            for piece in [piece.clip(0, start), piece.clip(end, u64::MAX)]
                .into_iter()
                .flatten()
            {
                self.staged.insert(piece.offset, piece);
            }
        }
    }
    pub fn truncate(&mut self, size: u64) {
        self.invalidate_range(size, u64::MAX);
    }
    pub fn poll(&mut self) {
        while let Some(r) = self.in_flight.try_join_next() {
            self.receive(r);
        }
    }
    fn flush_pending(&self, volume: &Arc<Volume>) {
        if let Some(id) = volume.packs.joining(0, 0, volume.writer.pack_size)
            && self.observed.contains(&id)
        {
            volume.packs.flush_if_pending(volume, id);
        }
    }
    pub async fn drain(&mut self, volume: &Arc<Volume>) {
        if !self.in_flight.is_empty() {
            // Let concurrently polled commit barriers submit their records too.
            tokio::task::yield_now().await;
            self.flush_pending(volume);
        }
        while let Some(r) = self.in_flight.join_next().await {
            self.receive(r);
        }
    }
    pub async fn wait_for_slot(
        &mut self,
        volume: &Arc<Volume>,
        bytes: usize,
        records: usize,
    ) -> Result<()> {
        self.poll();
        while self.in_flight.len() >= volume.writer.parallelism {
            if volume
                .packs
                .joining(bytes, records, volume.writer.pack_size)
                .is_some_and(|id| self.observed.contains(&id))
            {
                break;
            }
            self.flush_pending(volume);
            let result = self.in_flight.join_next().await.ok_or(Error::Invalid)?;
            self.receive(result);
        }
        Ok(())
    }
    pub async fn enqueue(
        &mut self,
        volume: &Arc<Volume>,
        base: &Loaded,
        snapshots: Vec<RecordSnapshot>,
    ) -> Result<()> {
        let (pieces, receipt) =
            if volume.writer.pack_size > crate::format::data_chunk::MAX_CHUNK_PLAINTEXT {
                let volume = volume.clone();
                let base = base.clone();
                tokio::task::spawn_blocking(move || volume.packs.submit(&volume, &base, snapshots))
                    .await??
            } else {
                volume.packs.submit(volume, base, snapshots)?
            };
        let id = pieces[0].object;
        for piece in pieces {
            self.staged.insert(piece.offset, piece);
        }
        if self.observed.insert(id) {
            self.in_flight
                .spawn(async move { (id, packs::completed(receipt).await) });
        }
        Ok(())
    }
    /// Only unpublished pieces live here. Keep all records on open packs
    /// and the epoch-zero logical IDs assigned by local writeback.
    pub fn discard_expired(&mut self, closed: u64) {
        debug_assert!(self.is_idle());
        let keep = |id: &Id| {
            let epoch = crate::storage::namespace::pack_epoch(id);
            epoch == 0 || epoch > closed
        };
        self.staged.retain(|_, piece| keep(&piece.object));
        self.observed.retain(keep);
        self.ready.retain(keep);
    }

    pub fn reset(&mut self) {
        self.staged.clear();
        self.observed.clear();
        self.ready.clear();
    }
    fn receive(&mut self, result: UploadResult) {
        match result {
            Ok((id, Ok(()))) => {
                self.ready.insert(id);
            }
            Ok((id, Err(e))) => {
                self.staged.retain(|_, p| p.object != id);
                self.record_error(e);
            }
            Err(e) => {
                self.staged.retain(|_, p| self.ready.contains(&p.object));
                self.record_error(e.into());
            }
        }
    }
}
