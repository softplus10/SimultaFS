//! Authenticated generation checkpoints. A control CAS publishes both indexes
//! and consumes exactly one sealed suffix, preserving foreground appends.
use super::*;
use crate::format::gc::{Count, Event, History, Identity, IndexPage, ReleaseJob, Rows};

#[derive(Default)]
pub(crate) struct Checkpoint {
    pub counts: BTreeMap<Identity, Count>,
    pub events: Vec<(u64, Event)>,
    pub pages: BTreeSet<String>,
}

impl Checkpoint {
    fn apply_counts(&mut self, record: &History) -> Result<()> {
        let generation = record
            .generation
            .checked_add(1)
            .ok_or("generation overflow")?;
        self.events
            .push((generation, Event::Clock(record.retired_at)));
        for &pin in &record.retired_snapshots {
            if pin >= generation {
                return Err("future retired snapshot".into());
            }
            self.events.push((generation, Event::Snapshot(pin)));
        }
        for job in &record.releases {
            self.events.push((generation, Event::Release(job.clone())));
        }
        for &(id, n) in &record.inodes {
            let key = Identity::Inode(id);
            let entry = self.counts.entry(key).or_insert(Count {
                refs: n.into(),
                birth: generation,
            });
            if entry.refs == 0 && n > 0 {
                return Err("RC inode resurrection".into());
            }
            entry.refs = n.into();
        }
        for inode in &record.unlinked {
            self.events.push((generation, Event::Unlink(inode.clone())));
        }
        let mut deaths: BTreeMap<_, _> = record
            .deaths
            .iter()
            .map(|death| (death.pack, death))
            .collect();
        if deaths.len() != record.deaths.len() {
            return Err("duplicate pack death".into());
        }
        for &(id, delta, fresh) in &record.packs {
            let key = Identity::Pack(id);
            let n = match self.counts.get(&key) {
                None if fresh && delta >= 0 => delta as u64,
                Some(c) if c.refs > 0 && !fresh => c
                    .refs
                    .checked_add_signed(delta)
                    .ok_or("RC pack underflow/overflow")?,
                _ => return Err(format!("invalid pack birth or resurrection {id:?}").into()),
            };
            self.counts
                .entry(key.clone())
                .or_insert(Count {
                    refs: n,
                    birth: generation,
                })
                .refs = n;
            if n == 0 {
                let death = deaths.remove(&id).ok_or("missing pack retirement")?;
                self.events
                    .push((generation, Event::Retired(key, Some(death.retirement))));
            }
        }
        if !deaths.is_empty() {
            return Err("death without final pack decrement".into());
        }
        Ok(())
    }
}

impl NamespaceStore {
    async fn write_index(&self, kind: &str, applied: u64, leaves: Vec<Rows>) -> Result<Reference> {
        let mut level = leaves;
        loop {
            let mut refs = Vec::new();
            // Poll a bounded group together so the reservation queue can coalesce it.
            let mut jobs = Vec::new();
            for rows in level {
                let bytes = IndexPage { applied, rows }.encode()?;
                let owner = self.clone();
                let kind = kind.to_owned();
                jobs.push(tokio::spawn(
                    async move { owner.put_gc(&kind, bytes).await },
                ));
                if jobs.len() == 8 {
                    for job in jobs.drain(..) {
                        refs.push(job.await??);
                    }
                }
            }
            for job in jobs {
                refs.push(job.await??);
            }
            if refs.len() == 1 {
                return Ok(refs.remove(0));
            }
            level = refs.chunks(256).map(|c| Rows::Branch(c.to_vec())).collect();
        }
    }

    pub(super) async fn write_indexes(
        &self,
        applied: u64,
        index: &Checkpoint,
    ) -> Result<(Reference, Reference)> {
        let counts: Vec<_> = index
            .counts
            .iter()
            .map(|(id, c)| (id.clone(), c.clone()))
            .collect();
        let mut rc: Vec<_> = counts
            .chunks(128)
            .map(|c| Rows::Counts(c.to_vec()))
            .collect();
        let mut expiration: Vec<_> = index
            .events
            .chunks(256)
            .map(|c| Rows::Expirations(c.to_vec()))
            .collect();
        if rc.is_empty() {
            rc.push(Rows::Counts(vec![]));
        }
        if expiration.is_empty() {
            expiration.push(Rows::Expirations(vec![]));
        }
        tokio::try_join!(
            self.write_index("rc", applied, rc),
            self.write_index("expiration", applied, expiration)
        )
    }

    pub(super) async fn read_indexes(&self, root: &Root, limit: usize) -> Result<Checkpoint> {
        let mut index = Checkpoint::default();
        let gc = &root.gc;
        for (kind, head) in [("rc", &gc.rc), ("expiration", &gc.expiration)] {
            let mut todo: Vec<_> = head.iter().cloned().collect();
            while let Some(r) = todo.pop() {
                if index.pages.len() >= limit || !index.pages.insert(self.gc_key(kind, &r)) {
                    return Err("GC index cycle/limit".into());
                }
                let page = IndexPage::decode(&self.get_gc(kind, &r).await?)?;
                if page.applied != gc.applied {
                    return Err("GC index generation mismatch".into());
                }
                match page.rows {
                    Rows::Branch(children) if !children.is_empty() => {
                        todo.extend(children.into_iter().rev())
                    }
                    Rows::Counts(entries) if kind == "rc" => {
                        for (id, c) in entries {
                            if c.birth > gc.applied
                                || index
                                    .counts
                                    .last_key_value()
                                    .is_some_and(|(last, _)| last >= &id)
                            {
                                return Err("invalid RC index order".into());
                            }
                            index.counts.insert(id, c);
                        }
                    }
                    Rows::Expirations(entries) if kind == "expiration" => {
                        for (g, event) in entries {
                            if g > gc.applied
                                || index.events.last().is_some_and(|(last, _)| *last > g)
                            {
                                return Err("invalid expiration index order".into());
                            }
                            index.events.push((g, event));
                        }
                    }
                    _ => return Err("invalid GC index page".into()),
                }
                if index.counts.len() > limit || index.events.len() > limit || todo.len() > limit {
                    return Err("GC index size limit".into());
                }
            }
        }
        Ok(index)
    }

    /// Compare COW frontiers. Equal subtrees at this depth require no reads.
    /// If the tree height changed, final set subtraction also cancels objects
    /// encountered at different depths (root split/collapse).
    async fn metadata_delta(
        &self,
        before: Option<&Reference>,
        after: Option<&Reference>,
        limit: usize,
    ) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
        let roots = |t: Option<&Reference>| {
            t.iter()
                .map(|r| (r.id, ((*r).clone(), Vec::new())))
                .collect::<BTreeMap<_, _>>()
        };
        let mut sides = [roots(before), roots(after)];
        let mut keys = [BTreeSet::new(), BTreeSet::new()];
        for _ in 0..=wire::MAX_DEPTH {
            if sides.iter().all(|s| s.is_empty()) {
                let [old, new] = keys;
                return Ok((
                    old.difference(&new).cloned().collect(),
                    new.difference(&old).cloned().collect(),
                ));
            }
            let common: Vec<_> = sides[0]
                .keys()
                .filter(|id| sides[1].contains_key(*id))
                .copied()
                .collect();
            for id in common {
                let (old, old_path) = sides[0].remove(&id).unwrap();
                let (new, new_path) = sides[1].remove(&id).unwrap();
                if old != new {
                    return Err("metadata reference mismatch".into());
                }
                if old_path != new_path {
                    self.page(&old, &old_path).await?;
                    self.page(&new, &new_path).await?;
                }
            }
            for (side, objects) in sides.iter_mut().zip(keys.iter_mut()) {
                for (_, (r, path)) in std::mem::take(side) {
                    if !objects.insert(self.page_key(&r)) {
                        return Err("duplicate COW page".into());
                    }
                    match self.page(&r, &path).await?.as_ref() {
                        Page::Leaf(entries) => {
                            for entry in entries {
                                if entry.inline.is_empty() {
                                    objects.insert(self.value_key(&entry.key, &entry.value));
                                }
                            }
                        }
                        Page::Branch(children) => {
                            for child in children {
                                if side
                                    .insert(child.page.id, (child.page.clone(), child.context()))
                                    .is_some()
                                {
                                    return Err("repeated child in COW frontier".into());
                                }
                            }
                        }
                    }
                    if objects.len() > limit || side.len() > limit {
                        return Err("metadata delta limit".into());
                    }
                }
            }
        }
        Err("metadata delta depth".into())
    }

    pub(crate) async fn gc_fold(
        &self,
        root: &Root,
        history: &[(Reference, History)],
        limit: usize,
    ) -> Result<Checkpoint> {
        let mut index = self.read_indexes(root, limit).await?;
        let mut applied = root.gc.applied;
        for (i, (_, record)) in history.iter().enumerate().rev() {
            if record.generation != applied {
                return Err("noncontiguous GC delta".into());
            }
            applied = applied.checked_add(1).ok_or("GC generation overflow")?;
            let after = if i == 0 {
                &root.tree
            } else {
                &history[i - 1].1.tree
            };
            let (removed, added) = self
                .metadata_delta(record.tree.as_ref(), after.as_ref(), limit)
                .await?;
            index.apply_counts(record)?;
            for key in removed {
                let id = Identity::Metadata(key);
                let count = index
                    .counts
                    .get_mut(&id)
                    .ok_or("unknown metadata retirement")?;
                if count.refs != 1 {
                    return Err("metadata already retired".into());
                }
                count.refs = 0;
                index.events.push((applied, Event::Retired(id, None)));
            }
            for key in added {
                if index
                    .counts
                    .insert(
                        Identity::Metadata(key),
                        Count {
                            birth: applied,
                            refs: 1,
                        },
                    )
                    .is_some()
                {
                    return Err("metadata identity reused".into());
                }
            }
            if index.counts.len() > limit || index.events.len() > limit {
                return Err("GC fold limit".into());
            }
        }
        if root.generation != applied {
            return Err("missing GC delta suffix".into());
        }
        Ok(index)
    }

    pub(super) async fn mark_releases(
        &self,
        events: Vec<(u64, Event)>,
        marked: &mut BTreeSet<String>,
        limit: usize,
    ) -> Result<()> {
        for (_, event) in events {
            if let Event::Release(head) = event {
                let mut next = Some(head);
                while let Some(r) = next {
                    if marked.len() >= limit || !marked.insert(self.gc_key("releases", &r)) {
                        return Err("release job cycle/limit".into());
                    }
                    next = ReleaseJob::decode(&self.get_gc("releases", &r).await?)?.next;
                }
            }
        }
        Ok(())
    }

    pub(super) async fn gc_ownership(
        &self,
        root: &Root,
        limit: usize,
    ) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
        if root.gc.pending.is_some() || root.gc.scanning.is_some() {
            return Err("GC root in transition".into());
        }
        let history = self.gc_history(root, limit).await?;
        let index = self.gc_fold(root, &history, limit).await?;
        let mut marked = index.pages;
        for (r, _) in history {
            marked.insert(self.gc_key("history", &r));
        }
        self.mark_releases(index.events, &mut marked, limit).await?;
        let adopted = index
            .counts
            .into_keys()
            .filter_map(|id| match id {
                Identity::Metadata(k) => Some(k),
                Identity::Pack(p) => Some(format!(
                    "{}packs/{}",
                    self.inner.prefix,
                    uuid::Uuid::from_bytes(p).simple()
                )),
                Identity::Inode(_) => None,
            })
            .collect();
        Ok((adopted, marked))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::gc::PackDeath;

    #[test]
    fn compacted_zero_and_missing_count_never_authorize_a_stale_increment() {
        let id = [7; 16];
        let mut checkpoint = Checkpoint::default();
        let mut delta = History {
            generation: 0,
            retired_at: 1,
            packs: vec![(id, 1, false)],
            inodes: vec![],
            tree: None,
            previous: None,
            deaths: vec![],
            unlinked: vec![],
            retired_snapshots: vec![],
            releases: vec![],
        };
        assert!(checkpoint.apply_counts(&delta).is_err());
        delta.packs[0] = (id, 1, true);
        checkpoint.apply_counts(&delta).unwrap();
        delta.generation = 1;
        delta.packs[0] = (id, -1, false);
        delta.deaths.push(PackDeath {
            pack: id,
            birth: 1,
            retirement: [8; 16],
        });
        checkpoint.apply_counts(&delta).unwrap();
        assert_eq!(checkpoint.counts[&Identity::Pack(id)].refs, 0);
        delta.generation = 2;
        delta.deaths.clear();
        for fresh in [false, true] {
            delta.packs[0] = (id, 1, fresh);
            assert!(checkpoint.apply_counts(&delta).is_err());
        }
    }
}
