//! Soft budgets apply between safe commit boundaries. The configured object
//! limit still bounds validation of the whole input.
use super::*;
use crate::format::{
    gc::History,
    namespace::{Reference, Root},
};
use std::{collections::VecDeque, time::Duration};

#[derive(Clone, Copy, Debug)]
pub struct GcBatch {
    pub generations: usize,
    pub history_bytes: u64,
    pub deletions: usize,
    pub release_pages: usize,
    pub duration: Duration,
}
impl Default for GcBatch {
    fn default() -> Self {
        Self {
            generations: 1024,
            history_bytes: 32 * 1024 * 1024,
            deletions: 16384,
            release_pages: 64,
            duration: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub enum GcStatus {
    #[default]
    Complete,
    MoreWork,
    Deferred,
}

pub(super) struct Window {
    pub boundary: Root,
    pub pins: Vec<u64>,
    pub total: usize,
    pub more: bool,
    pub prefix: VecDeque<(Reference, History)>,
    bytes: u64,
}
impl Window {
    pub fn new(root: &Root) -> Self {
        Self {
            boundary: root.clone(),
            pins: vec![],
            total: 0,
            more: false,
            prefix: VecDeque::new(),
            bytes: 0,
        }
    }

    // Newest arrives first. Keep the oldest eligible contiguous records,
    // retaining the tree immediately after the cut for metadata deltas.
    fn defer(&mut self) {
        let (r, h) = self.prefix.pop_front().expect("nonempty window");
        self.bytes -= u64::from(r.len);
        self.boundary.generation = h.generation;
        self.boundary.tree = h.tree;
        self.pins.extend(h.retired_snapshots);
    }
    pub fn push(&mut self, r: Reference, h: History, expired: bool, batch: GcBatch) {
        self.total += 1;
        self.bytes += u64::from(r.len);
        self.prefix.push_back((r, h));
        if !expired {
            // A clock reversal can put an expired record after a live one.
            while !self.prefix.is_empty() {
                self.defer()
            }
            self.more = false;
        } else {
            // Permit a single large generation to ensure forward progress.
            while self.prefix.len() > 1
                && (self.prefix.len() > batch.generations || self.bytes > batch.history_bytes)
            {
                self.defer();
                self.more = true;
            }
        }
    }
}

impl Volume {
    pub async fn collect_garbage_online_batch(
        &self,
        delete: bool,
        batch: GcBatch,
    ) -> Result<OnlineGcReport> {
        let policy = self.gc_policy();
        self.run_online_batch(
            OnlineGcOptions {
                delete,
                retention: Duration::from_secs(policy.retention_seconds),
                max_objects: usize::try_from(policy.max_objects).map_err(|_| Error::TooLarge)?,
            },
            batch,
        )
        .await
    }
}
