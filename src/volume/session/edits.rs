//! Local working-state mutation tracking, hole map, and conflict checks.
use super::super::{Error, Loaded, MetadataUpdate, Result, intervals::IntervalSet};
use crate::format::{
    inode::{InodeContent, Mutation},
    metadata::Metadata,
};
use std::collections::BTreeSet;

pub(super) struct PendingEdits {
    pub changed: bool,
    pub attributes: MetadataUpdate,
    pub attributes_actor: Option<(u32, u32)>,
    pub ranges: IntervalSet,
    pub holes: IntervalSet,
    pub punches: IntervalSet,
    pub resize_ranges: Vec<(u64, u64)>,
    pub append_generation: bool,
    pub resized: bool,
    pub local_generations: BTreeSet<u64>,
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
            attributes: MetadataUpdate::default(),
            attributes_actor: None,
            ranges: IntervalSet::new(),
            holes,
            punches: IntervalSet::new(),
            resize_ranges: Vec::new(),
            append_generation: false,
            resized: false,
            local_generations: BTreeSet::new(),
            cached_pending: false,
            failed_barrier: false,
        }
    }

    pub fn metadata_count(&self) -> usize {
        self.holes.len() + self.ranges.len() + self.resize_ranges.len() + self.punches.len()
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
                && !self.local_generations.contains(&m.generation)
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
            .chain(self.punches.iter())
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
            && self
                .ranges
                .iter()
                .chain(self.punches.iter())
                .any(|&(_, b)| b > latest_size)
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
        self.punches.remove(offset, end);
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
            self.punches.truncate(next_size);
        }
        self.resized = true;
        self.attributes.mtime = None;
        self.changed = true;
    }

    pub fn record_punch(&mut self, offset: u64, end: u64) {
        self.ranges.remove(offset, end);
        self.holes.insert(offset, end);
        self.punches.insert(offset, end);
        self.attributes.mtime = None;
        self.changed = true;
    }

    pub fn build_mutation(&self, next_generation: u64) -> Option<Mutation> {
        let mut ranges = self.ranges.as_slice().to_vec();
        ranges.extend(self.resize_ranges.iter().copied());
        ranges.extend(self.punches.iter().copied());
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
        let retained: BTreeSet<_> = base.body.mutations.iter().map(|m| m.generation).collect();
        self.local_generations.retain(|g| retained.contains(g));
    }

    pub fn reset_after_commit(&mut self, base: &Loaded) {
        self.local_generations.insert(base.body.generation);
        self.prune_local_generations(base);
        self.changed = false;
        self.ranges.clear();
        self.punches.clear();
        self.attributes = MetadataUpdate::default();
        self.attributes_actor = None;
        self.append_generation = false;
        self.resized = false;
        self.resize_ranges.clear();
    }
}
