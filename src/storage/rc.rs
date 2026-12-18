//! Fold winning deltas over selected immutable B+Tree paths.
use super::rc_tree::{address, check_page};
use super::*;
use crate::{
    btree::Address,
    format::gc::{
        Count, GcRoot, History, Identity, IndexPage, RcChild, ReleaseJob, Reservation, Rows,
    },
};

#[derive(Default)]
pub(crate) struct Checkpoint {
    pub delta_additions: Vec<crate::format::gc::DeltaRow>,
    pub counts: BTreeMap<Identity, Count>,
    pub pages: BTreeSet<String>,
    pub(super) applied: u64,
    pub(super) revision: u64,
    pub(super) loaded: BTreeMap<Address, Arc<IndexPage>>,
    pub(super) roots: [Option<Reference>; 2],
    pub(super) limit: usize,
}

#[derive(Default)]
pub(super) struct Query {
    keys: BTreeSet<Identity>,
    anchors: [BTreeSet<Identity>; 2],
    all_pages: bool,
}
impl Query {
    fn visits(&self, child: &RcChild) -> bool {
        self.all_pages
            || [&self.keys, &self.anchors[child.pinned as usize]]
                .iter()
                .any(|set| set.range(&child.first..=&child.last).next().is_some())
    }
}

impl Checkpoint {
    fn apply_counts(&mut self, record: &History) -> Result<()> {
        let generation = record
            .generation
            .checked_add(1)
            .ok_or("generation overflow")?;
        let origin = record.release_origin.unwrap_or(generation);
        if origin > generation
            || record
                .retired_snapshots
                .iter()
                .any(|&pin| pin >= generation)
        {
            return Err("invalid GC delta generation".into());
        }
        for &(id, n) in &record.inodes {
            let entry = self.counts.entry(Identity::Inode(id)).or_insert(Count {
                refs: n.into(),
                birth: generation,
                ..Default::default()
            });
            if entry.refs == 0 && n > 0 {
                return Err("RC inode resurrection".into());
            }
            entry.refs = n.into();
            if n == 0 {
                entry.death.get_or_insert(generation);
            }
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
            let c = self.counts.entry(key).or_insert(Count {
                birth: generation,
                ..Default::default()
            });
            c.refs = n;
            if delta < 0 || n == 0 {
                if origin < c.birth {
                    return Err("release before pack birth".into());
                }
                c.last_loss = c.last_loss.max(origin);
            }
            if n == 0 {
                let death = deaths.remove(&id).ok_or("missing pack retirement")?;
                c.death = Some(c.last_loss);
                c.retirement = Some(death.retirement);
            }
        }
        if !deaths.is_empty() {
            return Err("death without final pack decrement".into());
        }
        Ok(())
    }
}

impl NamespaceStore {
    pub(super) async fn read_rc(
        &self,
        gc: &GcRoot,
        limit: usize,
        paths: Option<&Query>,
        scan_pins: bool,
        mark_only: bool,
    ) -> Result<Checkpoint> {
        let mut index = Checkpoint {
            applied: gc.applied,
            revision: gc.revision,
            roots: [gc.rc.clone(), gc.pinned.clone()],
            limit,
            ..Default::default()
        };
        let pages_only = mark_only && paths.is_none();
        let seen = (pages_only && gc.pinned.is_some() && gc.rc.is_some())
            .then(Rebuild::new)
            .transpose()?;
        let mut todo = Vec::new();
        for (pinned, head) in [(false, &gc.rc), (true, &gc.pinned)] {
            if let Some(r) = head {
                todo.push((pinned, r.clone(), None::<RcChild>));
            }
        }
        let mut reads = tokio::task::JoinSet::new();
        loop {
            while reads.len() < 8 {
                let Some((pinned, r, expected)) = todo.pop() else {
                    break;
                };
                if index.pages.len() >= limit || !index.pages.insert(self.gc_key("rc", &r)) {
                    return Err("GC index cycle/limit".into());
                }
                let owner = self.clone();
                reads.spawn(async move {
                    let page = owner.load_rc_page(&r).await?;
                    Ok::<_, ConnectionError>((pinned, address(&r), expected, page))
                });
            }
            let Some(result) = reads.join_next().await else {
                break;
            };
            let (pinned, addr, expected, page) = result??;
            check_page(&page, addr, expected.as_ref(), pinned, gc.applied)?;
            match &page.rows {
                Rows::Branch(children) => {
                    for child in children {
                        if (pinned && scan_pins) || paths.is_none_or(|q| q.visits(child)) {
                            todo.push((pinned, child.page.clone(), Some(child.clone())));
                        }
                    }
                }
                Rows::Counts(entries) => {
                    for (id, c) in entries {
                        if pages_only {
                            if let Some(db) = &seen {
                                db.check_unique(id)?;
                            }
                            continue;
                        }
                        if mark_only && paths.is_some_and(|q| !q.keys.contains(id)) {
                            continue;
                        }
                        if index.counts.insert(id.clone(), c.clone()).is_some() {
                            return Err("duplicate RC entry".into());
                        }
                    }
                }
            }
            if todo.len() > limit {
                return Err("GC index size limit".into());
            }
            if !mark_only {
                index.loaded.insert(addr, page);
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
                .map(|r| ((r.epoch, r.id), ((*r).clone(), Vec::new())))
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
                                    .insert(
                                        (child.page.epoch, child.page.id),
                                        (child.page.clone(), child.context()),
                                    )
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
        self.gc_fold_prefix(root, history, root.generation, limit, true)
            .await
    }

    pub(crate) async fn gc_fold_prefix(
        &self,
        root: &Root,
        history: &[(Reference, History)],
        cut: u64,
        limit: usize,
        full: bool,
    ) -> Result<Checkpoint> {
        self.fold_selected(root, history, cut, limit, full, None)
            .await
    }

    async fn fold_selected(
        &self,
        root: &Root,
        history: &[(Reference, History)],
        cut: u64,
        limit: usize,
        full: bool,
        candidates: Option<&BTreeMap<String, Reservation>>,
    ) -> Result<Checkpoint> {
        let (gc, _) = self.gc_register().await?;
        if gc.applied > root.gc.floor
            || cut < gc.applied
            || cut > root.generation
            || history.len() as u64 != root.generation - gc.applied
        {
            return Err("missing GC delta suffix".into());
        }
        let mut changes = vec![];
        let mut query = Query::default();
        let mut scan_pins = false;
        for (i, (_, h)) in history.iter().enumerate().rev() {
            if h.generation != root.generation - 1 - i as u64 {
                return Err("noncontiguous GC delta".into());
            }
            if h.generation >= cut {
                continue;
            }
            let after = if i == 0 {
                &root.tree
            } else {
                &history[i - 1].1.tree
            };
            let (removed, added) = self
                .metadata_delta(h.tree.as_ref(), after.as_ref(), limit)
                .await?;
            scan_pins |= !h.retired_snapshots.is_empty();
            for k in removed.iter().chain(&added) {
                query.keys.insert(Identity::Metadata(k.clone()));
            }
            for (id, _, _) in &h.packs {
                query.keys.insert(Identity::Pack(*id));
            }
            for (id, _) in &h.inodes {
                query.keys.insert(Identity::Inode(*id));
            }
            if query.keys.len() > limit {
                return Err("GC delta size limit".into());
            }
            changes.push((h, removed, added));
        }
        // RC pages never count themselves. An immutable page is reachable
        // only along the search path for its first key, at any height. A
        // root collapse can change its depth but cannot change that key.
        if let Some(logs) = candidates {
            for member in logs.values().flat_map(|log| &log.members) {
                match self
                    .parse_address(&member.key)
                    .ok_or("invalid reservation key")?
                    .0
                {
                    Kind::Rc => match &member.rc {
                        None => query.all_pages = true,
                        Some(location) => {
                            if let Some(first) = &location.first {
                                query.anchors[location.pinned as usize].insert(first.clone());
                            }
                        }
                    },
                    Kind::Pack => {
                        query.keys.insert(Identity::Pack(
                            self.pack_id(&member.key).ok_or("invalid pack")?,
                        ));
                    }
                    Kind::Page | Kind::Value | Kind::Journal => {
                        query.keys.insert(Identity::Metadata(member.key.clone()));
                    }
                    _ => {} // History and release chains are marked separately.
                }
            }
        }
        let mut index = self
            .read_rc(
                &gc,
                limit,
                (!full).then_some(&query),
                scan_pins && candidates.is_none(),
                candidates.is_some(),
            )
            .await?;
        for (h, removed, added) in changes {
            index.apply_counts(h)?;
            index.applied += 1;
            for k in removed {
                let c = index
                    .counts
                    .get_mut(&Identity::Metadata(k))
                    .ok_or("unknown metadata retirement")?;
                if c.refs != 1 {
                    return Err("metadata already retired".into());
                }
                c.refs = 0;
                c.death = Some(index.applied);
            }
            for k in added {
                if index
                    .counts
                    .insert(
                        Identity::Metadata(k),
                        Count {
                            birth: index.applied,
                            refs: 1,
                            ..Default::default()
                        },
                    )
                    .is_some()
                {
                    return Err("metadata identity reused".into());
                }
            }
        }
        Ok(index)
    }

    pub(super) async fn gc_ownership(
        &self,
        root: &Root,
        limit: usize,
        candidates: Option<&BTreeMap<String, Reservation>>,
    ) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
        let (gc, _) = self.gc_register().await?;
        if gc.pending.is_some() || root.gc.scanning.is_some() {
            return Err("GC root in transition".into());
        }
        let history = self.gc_history(root, limit).await?;
        let index = self
            .fold_selected(
                root,
                &history,
                root.generation,
                limit,
                candidates.is_none(),
                candidates,
            )
            .await?;
        let mut marked = index.pages;
        if let Some(c) = gc.delta {
            self.mark_delta(&c, &mut marked, limit).await?;
        }
        for (r, h) in history {
            marked.insert(self.gc_key("history", &r));
            for head in h.releases {
                let mut next = Some(head);
                while let Some(r) = next {
                    if marked.len() >= limit || !marked.insert(self.gc_key("releases", &r)) {
                        return Err("release job cycle/limit".into());
                    }
                    next = ReleaseJob::decode(&self.get_gc("releases", &r).await?)?.next;
                }
            }
        }
        let adopted = index
            .counts
            .into_keys()
            .filter_map(|id| match id {
                Identity::Metadata(k) => Some(k),
                Identity::Pack(p) => Some(self.pack_name(p)),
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
    fn deferred_last_owner_uses_the_latest_logical_loss() {
        let id = [7; 16];
        let mut checkpoint = Checkpoint::default();
        checkpoint.counts.insert(
            Identity::Pack(id),
            Count {
                birth: 1,
                refs: 2,
                ..Default::default()
            },
        );
        let mut delta = History {
            generation: 4,
            retired_at: 1,
            release_origin: None,
            packs: vec![(id, -1, false)],
            inodes: vec![],
            tree: None,
            previous: None,
            deaths: vec![],
            unlinked: vec![],
            retired_snapshots: vec![],
            releases: vec![],
        };
        checkpoint.apply_counts(&delta).unwrap();
        // An older owner lost its edge at 3. Its cursor runs only at 8.
        delta.generation = 7;
        delta.release_origin = Some(3);
        delta.deaths.push(PackDeath {
            pack: id,
            birth: 1,
            retirement: [8; 16],
        });
        checkpoint.apply_counts(&delta).unwrap();
        assert_eq!(checkpoint.counts[&Identity::Pack(id)].death, Some(5));
    }

    #[test]
    fn compacted_zero_and_missing_count_never_authorize_a_stale_increment() {
        let id = [7; 16];
        let mut checkpoint = Checkpoint::default();
        let mut delta = History {
            generation: 0,
            retired_at: 1,
            release_origin: None,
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
