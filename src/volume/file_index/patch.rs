//! File sessions supply only newly sealed slices and the new mutation. Existing
//! records are spliced at the boundaries of the normalized dirty intervals.
use super::*;
use crate::format::gc::PackStamp;
use crate::volume::{
    commit_queue::{Mutation as Command, PreparedPublish},
    intervals::IntervalSet,
};

type Packs = BTreeMap<[u8; 16], PackStamp>;
type Changes = BTreeMap<u64, Change<Record>>;

#[derive(Default)]
struct Patch {
    before: Packs,
    after: Packs,
    retired: Vec<String>,
    pages: BTreeMap<[u8; 16], Page>,
    memory: Vec<crate::volume::resources::Memory>,
}

fn intersects(ranges: &IntervalSet, start: u64, end: u64) -> bool {
    let v = ranges.as_slice();
    v.get(v.partition_point(|&(_, b)| b <= start))
        .is_some_and(|&(a, _)| a < end)
}

fn note(packs: &mut Packs, p: &Piece) -> Result<()> {
    if p.lifetime.owner == [0; 16]
        || packs
            .insert(p.object, p.lifetime.clone())
            .is_some_and(|s| s != p.lifetime)
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

impl Patch {
    async fn select(
        &mut self,
        v: &Volume,
        l: &Loaded,
        root: &Option<Root>,
        ranges: &IntervalSet,
    ) -> Result<Vec<Record>> {
        let Some(tree) = root else { return Ok(vec![]) };
        let mut todo = vec![(tree.child.clone(), tree.height)];
        let mut out = vec![];
        while let Some((c, h)) = todo.pop() {
            if !intersects(ranges, c.first, c.end) {
                continue;
            }
            self.memory
                .push(v.resources.work_memory(u64::from(c.len) * 8 + 4096)?);
            match v.index_page(l, &c, h, &mut self.pages).await? {
                Page::Branch(children) => {
                    todo.extend(children.into_iter().rev().map(|c| (c, h - 1)))
                }
                Page::Leaf(records) => out.extend(
                    records
                        .into_iter()
                        .filter(|r| intersects(ranges, r.start, r.end)),
                ),
            }
        }
        Ok(out)
    }

    async fn edit(
        &mut self,
        v: &Volume,
        l: &Loaded,
        tree: &mut Option<Root>,
        changes: Changes,
    ) -> Result<()> {
        if changes.is_empty() {
            return Ok(());
        }
        let store = FileStore {
            volume: v,
            loaded: l,
            cache: tokio::sync::Mutex::new(&mut self.pages),
        };
        let engine = Engine::<FileTree, _>::new(&store);
        let input = tree.take().map(|r| Input::child(r.child, r.height));
        let edit = engine
            .apply(input, changes, &mut Prepared::new(), &mut ())
            .await?;
        let result = engine.finish(edit, &mut ()).await?;
        for address in result.retired {
            self.retired.push(v.file_page_id(l, &address.id)?);
        }
        if let Some(r) = result.root {
            if r.height > MAX_HEIGHT {
                return Err(Error::TooLarge);
            }
            *tree = Some(Root {
                child: r.child,
                height: r.height,
            });
        }
        Ok(())
    }

    // RC counts inode membership, not individual slices. A pack with no
    // surviving fragment in the edit can still occur in a distant leaf.
    // Check cached leaves first, then stream other leaves only if necessary.
    async fn check_remaining(
        &mut self,
        v: &Volume,
        l: &Loaded,
        root: &Option<Root>,
        removed: &BTreeSet<u64>,
    ) -> Result<()> {
        let mut pending: BTreeSet<_> = self
            .before
            .keys()
            .filter(|id| !self.after.contains_key(*id))
            .copied()
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        let mut check = |records: &[Record]| -> Result<bool> {
            for r in records {
                if let Value::Extent { object, .. } = &r.value
                    && !removed.contains(&r.start)
                    && pending.remove(object)
                {
                    let piece = r.piece()?;
                    if self.before[object] != piece.lifetime {
                        return Err(Error::Invalid);
                    }
                    note(&mut self.after, &piece)?;
                }
            }
            Ok(pending.is_empty())
        };
        for p in self.pages.values() {
            if let Page::Leaf(records) = p
                && check(records)?
            {
                return Ok(());
            }
        }
        let Some(tree) = root else { return Ok(()) };
        let mut todo = vec![(tree.child.clone(), tree.height)];
        while let Some((c, h)) = todo.pop() {
            if h == 0 && self.pages.contains_key(&c.id) {
                continue;
            }
            let _memory = v.resources.work_memory(u64::from(c.len) * 8 + 1024)?;
            let page = match self.pages.get(&c.id) {
                Some(p) => p.clone(),
                None => v.index_page(l, &c, h, &mut BTreeMap::new()).await?,
            };
            match page {
                Page::Branch(children) => todo.extend(children.into_iter().map(|c| (c, h - 1))),
                Page::Leaf(records) => {
                    if check(&records)? {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    async fn splice(&mut self, v: &Volume, l: &Loaded, body: &mut inode::InodeBody) -> Result<()> {
        let InodeContent::Indexed(base) = &l.body.content else {
            return Err(Error::Invalid);
        };
        let mut root = base.clone();
        root.size = body.size()?;
        let mut versions = Changes::new();
        let mut extents = Changes::new();
        let mut ranges = IntervalSet::new();
        for m in &body.mutations {
            ranges.extend(m.ranges.iter().copied());
            if m.size_changed {
                root.flags[0] = m.generation
            }
            for i in 0..5 {
                if m.attribute_fields & (1 << i) != 0 {
                    root.flags[i + 1] = m.generation
                }
            }
        }
        let mut cut = ranges.clone();
        if matches!(body.content, InodeContent::Inline(_)) {
            cut.insert(0, base.size)
        }
        let old = self.select(v, l, &root.extents, &cut).await?;
        let mut removed = BTreeSet::new();
        for r in old {
            let p = r.piece()?;
            note(&mut self.before, &p)?;
            removed.insert(r.start);
            extents.insert(r.start, Change::any(None));
            root.allocated = root
                .allocated
                .checked_sub(r.end - r.start)
                .ok_or(Error::Invalid)?;
            let mut keep = IntervalSet::from_ranges([(r.start, r.end)]);
            keep.subtract(&cut);
            for (a, b) in keep.into_vec() {
                let slice = p.clip(a, b).ok_or(Error::Invalid)?;
                note(&mut self.after, &slice)?;
                root.allocated += b - a;
                extents.insert(a, Change::any(Some(Record::extent(&slice))));
            }
        }
        self.check_remaining(v, l, &root.extents, &removed).await?;
        let birth = v
            .store
            .namespace_store()
            .ok_or(Error::Invalid)?
            .generation_lower_bound()
            .checked_add(1)
            .ok_or(Error::TooLarge)?;
        match &mut body.content {
            InodeContent::Chunks(content) => {
                for p in &mut content.extents {
                    p.lifetime = PackStamp {
                        owner: body.id,
                        birth,
                    };
                    note(&mut self.after, p)?;
                    root.allocated = root
                        .allocated
                        .checked_add(u64::from(p.len))
                        .ok_or(Error::TooLarge)?;
                    extents.insert(p.offset, Change::any(Some(Record::extent(p))));
                }
            }
            InodeContent::Inline(bytes) => {
                root.inline = bytes.clone();
                root.allocated = root.size;
            }
            _ => return Err(Error::Invalid),
        }
        for r in self.select(v, l, &root.versions, &ranges).await? {
            let Value::Version(g) = r.value else {
                return Err(Error::Invalid);
            };
            if g > l.body.generation {
                return Err(Error::Invalid);
            }
            versions.insert(r.start, Change::any(None));
            let mut keep = IntervalSet::from_ranges([(r.start, r.end)]);
            keep.subtract(&ranges);
            for (start, end) in keep.into_vec() {
                versions.insert(
                    start,
                    Change::any(Some(Record {
                        start,
                        end,
                        value: Value::Version(g),
                    })),
                );
            }
        }
        for (start, end) in ranges.into_vec() {
            versions.insert(
                start,
                Change::any(Some(Record {
                    start,
                    end,
                    value: Value::Version(body.generation),
                })),
            );
        }
        self.edit(v, l, &mut root.extents, extents).await?;
        self.edit(v, l, &mut root.versions, versions).await?;
        root.validate(body.generation)?;
        body.content = InodeContent::Indexed(root);
        body.mutations.clear();
        Ok(())
    }
}

impl Volume {
    pub(in crate::volume) async fn overlapping_allocation(
        &self,
        l: &Loaded,
        ranges: &IntervalSet,
    ) -> Result<u64> {
        let InodeContent::Indexed(root) = &l.body.content else {
            return Err(Error::Invalid);
        };
        let mut bytes = 0u64;
        let intervals = ranges.as_slice();
        for r in Patch::default()
            .select(self, l, &root.extents, ranges)
            .await?
        {
            let first = intervals.partition_point(|&(_, b)| b <= r.start);
            for &(a, b) in &intervals[first..] {
                if a >= r.end {
                    break;
                }
                bytes = bytes
                    .checked_add(b.min(r.end) - a.max(r.start))
                    .ok_or(Error::Invalid)?;
            }
        }
        Ok(bytes)
    }

    pub(in crate::volume) async fn validate_index_root(&self, l: &Loaded, r: &Root) -> Result<()> {
        self.index_page(l, &r.child, r.height, &mut BTreeMap::new())
            .await?;
        Ok(())
    }
    // Preserve the same scalar conflict checks as the expanded mutation map.
    pub(in crate::volume) async fn check_index_conflicts(
        &self,
        l: &Loaded,
        ranges: &IntervalSet,
        origin: u64,
        fields: u8,
        eof: bool,
        local: &crate::volume::session::LocalGenerations,
    ) -> Result<()> {
        let InodeContent::Indexed(root) = &l.body.content else {
            return Ok(());
        };
        if (eof && root.flags[0] > origin)
            || (0..5).any(|i| fields & (1 << i) != 0 && root.flags[i + 1] > origin)
        {
            return Err(Error::Conflict);
        }
        for r in Patch::default()
            .select(self, l, &root.versions, ranges)
            .await?
        {
            match r.value {
                Value::Version(g) if g <= l.body.generation => {
                    if g > origin && !local.contains(g) {
                        return Err(Error::Conflict);
                    }
                }
                _ => return Err(Error::Invalid),
            }
        }
        Ok(())
    }

    pub(in crate::volume) async fn publish_patch(
        &self,
        l: &Loaded,
        mut body: inode::InodeBody,
        fence: Option<crate::volume::flock::WriteFence>,
    ) -> Result<Loaded> {
        if self.store.is_transaction_view() {
            return Err(Error::Invalid);
        }
        let ns = self.store.namespace_store().ok_or(Error::Invalid)?;
        let recorder = if self.local_namespace().is_some()
            && body.size()? <= crate::volume::persistent_writeback::SMALL_FILE_LIMIT as u64
        {
            ns.preupload_deferred(self.store.clone())
        } else {
            ns.preupload()
        };
        let view = self.view(recorder.clone());
        let mut patch = Patch::default();
        if l.body.metadata.mode & 0o777 != body.metadata.mode & 0o777
            && let Some(acl) = &mut body.access_acl
        {
            acl.chmod(body.metadata.mode);
        }
        patch.splice(&view, l, &mut body).await?;
        let memory = Arc::new(
            self.resources
                .memory(body.encoded_len()? as u64 * 8 + 4096)?,
        );
        let etag = view.publish(l, &body, Some(&l.etag)).await?;
        let removed: Vec<_> = patch
            .before
            .iter()
            .filter(|(id, _)| !patch.after.contains_key(*id))
            .map(|(id, s)| (*id, s.clone()))
            .collect();
        let release = if removed.len() > 128 || patch.retired.len() > 128 {
            self.create_release_job(body.id, removed, patch.retired)
                .await?
        } else {
            view.delete_objects(patch.retired).await;
            None
        };
        let command = Command::Publish(Box::new(PreparedPublish {
            loaded: Loaded {
                body,
                etag,
                index: None,
                _reader: None,
                _memory: memory,
                ..l.clone()
            },
            writes: recorder.finish().await?,
            fence,
            before: patch.before,
            after: patch.after,
            release,
        }));
        if let Some(queue) = self.commit_queue() {
            return queue.submit(command).await?.loaded();
        }
        let tx = ns.begin().await?;
        let result = crate::volume::commit_queue::apply_local(&self.view(tx.clone()), &tx, command)
            .await?
            .loaded()?;
        if !ns.commit(&tx).await? {
            return Err(Error::Conflict);
        }
        Ok(result)
    }
}
