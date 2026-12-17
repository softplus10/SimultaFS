//! Local working-state mutation tracking, hole map, and conflict checks.
use super::super::{Error, Loaded, MetadataUpdate, Result, intervals::IntervalSet};
use crate::format::{
    inode::{InodeContent, Mutation},
    metadata::Metadata,
};
use std::collections::BTreeMap;

/// A long sequence of fsyncs by one writer needs just one inclusive run.
/// Keep gaps between local commits so a remote write never looks local.
#[derive(Clone, Default)]
pub(in crate::volume) struct LocalGenerations(BTreeMap<u64, u64>);

impl LocalGenerations {
    pub(in crate::volume) fn contains(&self, generation: u64) -> bool {
        self.0
            .range(..=generation)
            .next_back()
            .is_some_and(|(_, end)| generation <= *end)
    }

    pub(super) fn insert(&mut self, generation: u64) {
        if let Some(mut last) = self.0.last_entry()
            && last.get().checked_add(1) == Some(generation)
        {
            *last.get_mut() = generation;
        } else if !self.contains(generation) {
            self.0.insert(generation, generation);
        }
    }
}

pub(super) struct PendingEdits {
    pub changed: bool,
    pub fence: Option<super::super::flock::WriteFence>,
    pub attributes: MetadataUpdate,
    pub attributes_actor: Option<(u32, u32)>,
    pub ranges: IntervalSet,
    pub holes: IntervalSet,
    pub resize_ranges: Vec<(u64, u64)>,
    pub append_generation: bool,
    pub resized: bool,
    pub local_generations: LocalGenerations,
    pub cached_pending: bool,
    pub failed_barrier: bool,
}

fn base_holes(base: &Loaded) -> IntervalSet {
    match &base.body.content {
        InodeContent::Chunks(c) => {
            let covered = IntervalSet::from_ranges(
                c.extents
                    .iter()
                    .map(|p| (p.offset, p.offset + u64::from(p.len))),
            );
            IntervalSet::from_ranges(covered.gaps_within(c.size))
        }
        _ => IntervalSet::new(),
    }
}

impl PendingEdits {
    pub fn new(base: &Loaded) -> Self {
        let holes = base_holes(base);
        Self {
            changed: false,
            fence: None,
            attributes: MetadataUpdate::default(),
            attributes_actor: None,
            ranges: IntervalSet::new(),
            holes,
            resize_ranges: Vec::new(),
            append_generation: false,
            resized: false,
            local_generations: LocalGenerations::default(),
            cached_pending: false,
            failed_barrier: false,
        }
    }

    pub fn metadata_count(&self) -> usize {
        self.holes.len()
            + self.ranges.len()
            + self.resize_ranges.len()
            + self.local_generations.0.len()
    }

    pub fn extend_base_holes(&mut self, base: &Loaded, limit: u64) {
        self.holes
            .extend(base_holes(base).iter().filter_map(|&(start, end)| {
                let end = end.min(limit);
                (start < end).then_some((start, end))
            }));
        self.holes.subtract(&self.ranges);
    }

    pub fn check_cached_origin_conflict(
        &self,
        base: &Loaded,
        offset: u64,
        end: u64,
        origin: u64,
    ) -> Result<()> {
        if base.body.mutations.iter().any(|m| {
            m.generation > origin
                && !self.local_generations.contains(m.generation)
                && m.ranges.iter().any(|&(a, b)| a < end && offset < b)
        }) {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub fn check_rebase_conflicts(
        &self,
        base: &Loaded,
        latest: &Loaded,
        current_metadata: &Metadata,
    ) -> Result<()> {
        let latest_size = latest.body.size()?;
        let different_fields = self
            .attributes
            .different_fields(current_metadata, &latest.body.metadata);
        let local: Vec<_> = self
            .ranges
            .iter()
            .chain(&self.resize_ranges)
            .copied()
            .collect();
        for mutation in latest
            .body
            .mutations
            .iter()
            .filter(|m| m.generation > base.body.generation)
        {
            if (mutation.attribute_fields & different_fields != 0)
                || ((self.resized || self.append_generation) && mutation.size_changed)
                || mutation
                    .ranges
                    .iter()
                    .any(|&(a, b)| local.iter().any(|&(x, y)| a < y && x < b))
            {
                return Err(Error::Conflict);
            }
        }
        if !self.resized
            && self.ranges.iter().any(|&(_, b)| b > latest_size)
            && !self.append_generation
        {
            return Err(Error::Conflict);
        }
        if latest.suite != base.suite || latest.key.0 != base.key.0 {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub fn record_write(&mut self, offset: u64, end: u64, prev_size: u64, base_size: u64) {
        if offset > prev_size {
            self.holes.insert(prev_size, offset);
        }
        self.holes.remove(offset, end);
        self.append_generation |= end > base_size;
        self.ranges.insert(offset, end);
        self.attributes.mtime = None;
        self.changed = true;
    }

    pub fn record_resize(&mut self, prev_size: u64, next_size: u64) {
        self.resize_ranges
            .push((prev_size.min(next_size), prev_size.max(next_size)));
        if next_size > prev_size {
            self.holes.insert(prev_size, next_size);
        } else {
            self.holes.truncate(next_size);
            self.ranges.truncate(next_size);
        }
        self.resized = true;
        self.attributes.mtime = None;
        self.changed = true;
    }

    pub fn build_mutation(&self, next_generation: u64) -> Option<Mutation> {
        let mut ranges = self.ranges.as_slice().to_vec();
        ranges.extend(self.resize_ranges.iter().copied());
        if ranges.is_empty() && self.attributes.is_empty() {
            return None;
        }
        Some(Mutation {
            generation: next_generation,
            size_changed: self.resized || self.append_generation,
            attribute_fields: self.attributes.fields(),
            ranges,
        })
    }

    pub fn prune_local_generations(&mut self, base: &Loaded) {
        if matches!(base.body.content, InodeContent::Indexed(_)) {
            return;
        }
        // Only generations still represented by the bounded mutation map can
        // affect a later cached write; covered history never reappears.
        let mut retained = LocalGenerations::default();
        for m in &base.body.mutations {
            if self.local_generations.contains(m.generation) {
                retained.insert(m.generation);
            }
        }
        self.local_generations = retained;
    }

    pub fn reset_after_commit(&mut self, base: &Loaded) {
        self.local_generations.insert(base.body.generation);
        self.prune_local_generations(base);
        self.changed = false;
        self.fence = None;
        self.ranges.clear();
        self.attributes = MetadataUpdate::default();
        self.attributes_actor = None;
        self.append_generation = false;
        self.resized = false;
        self.resize_ranges.clear();
    }
}

#[test]
fn local_runs_exclude_interleaved_writers() {
    let mut local = LocalGenerations::default();
    for g in (3..100_000).chain(100_001..100_010) {
        local.insert(g);
    }
    assert_eq!(local.0.len(), 2);
    assert!(local.contains(3) && local.contains(99_999) && local.contains(100_009));
    assert!(!local.contains(2) && !local.contains(100_000) && !local.contains(100_010));
}
