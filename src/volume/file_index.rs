//! Encrypted file-index pages and batched COW path edits.
mod patch;
mod refs;
pub(super) mod scan;
use super::{Error, Loaded, Piece, Result, Volume};
use crate::{
    btree::{Address, Change, Engine, Input, Node, Packing, Prepared, Spec, Store, View},
    crypto::{self, objects},
    format::{
        file_index::{Child, FileRoot, MAX_ENTRIES, MAX_HEIGHT, Page, Record, Root, Value},
        inode::{self, ChunkedContent, InodeContent, Mutation},
    },
    storage::{BoxFuture, s3::PutResult},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
#[derive(Clone)]
pub(super) struct IndexState {
    pub root: FileRoot,
    pub pages: BTreeMap<[u8; 16], Page>,
    pack_pages: refs::Pages,
    _memory: Arc<super::resources::Memory>,
}
impl IndexState {
    fn ids(&self) -> impl Iterator<Item = &[u8; 16]> {
        self.pages.keys().chain(self.pack_pages.keys())
    }
    fn contains(&self, id: &[u8; 16]) -> bool {
        self.pages.contains_key(id) || self.pack_pages.contains_key(id)
    }
}

#[derive(Clone)]
struct FileTree;
impl Spec for FileTree {
    const PACKING: Packing = Packing::new(crate::btree::MAX_ITEMS, 16 * 1024);
    type Key = u64;
    type Entry = Record;
    type Child = Child;
    type Page = Page;
    fn key(entry: &Record) -> &u64 {
        &entry.start
    }
    fn first(child: &Child) -> &u64 {
        &child.first
    }
    fn address(child: &Child) -> Address {
        Address {
            epoch: 0,
            id: child.id,
            len: child.len,
        }
    }
    fn view(page: &Page) -> View<'_, Record, Child> {
        match page {
            Page::Leaf(v) => View::Leaf(v),
            Page::Branch(v) => View::Branch(v),
        }
    }
    fn leaf(entries: Vec<Record>) -> Page {
        Page::Leaf(entries)
    }
    fn branch(children: Vec<Child>) -> Page {
        Page::Branch(children)
    }
    fn encode(page: &Page) -> std::result::Result<Vec<u8>, crate::format::header::FormatError> {
        page.encode()
    }
    fn summarize(
        page: &Page,
        address: Address,
        _height: u8,
    ) -> std::result::Result<Child, crate::format::header::FormatError> {
        let (first, end, count) = page.bounds();
        let child = Child {
            first,
            end,
            count,
            id: address.id,
            len: address.len,
        };
        child.validate()?;
        Ok(child)
    }
}
struct FileStore<'a> {
    volume: &'a Volume,
    loaded: &'a Loaded,
    cache: tokio::sync::Mutex<&'a mut BTreeMap<[u8; 16], Page>>,
}
impl Store<FileTree> for FileStore<'_> {
    type Error = Error;
    type Writes = ();
    fn invalid(&self, _: &'static str) -> Error {
        Error::Invalid
    }
    fn too_large(&self) -> Error {
        Error::TooLarge
    }
    fn conflict(&self) -> Error {
        Error::Conflict
    }
    fn load<'a>(&'a self, input: &'a Input<FileTree>) -> BoxFuture<'a, Result<(Arc<Page>, u8)>> {
        Box::pin(async move {
            let (child, height) = input.expected.as_ref().ok_or(Error::Invalid)?;
            let mut cache = self.cache.lock().await;
            let page = self
                .volume
                .index_page(self.loaded, child, *height, &mut cache)
                .await?;
            Ok((Arc::new(page), *height))
        })
    }
    fn stage<'a>(&'a self, node: &'a Node<FileTree>, _: &'a mut ()) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let name = self.volume.file_page_name(self.loaded, &node.child)?;
            let bytes = objects::seal_chunk(
                &self.loaded.key,
                &self.volume.fs_id,
                &name,
                &self.loaded.suite,
                node.plain.as_ref().ok_or(Error::Invalid)?,
            )?;
            match self.volume.store.put(&name, bytes, None).await? {
                PutResult::Applied(_) => {}
                PutResult::Conflict => return Err(Error::Conflict),
            }
            let page = node.page.as_ref().ok_or(Error::Invalid)?;
            self.cache
                .lock()
                .await
                .insert(node.child.id, (**page).clone());
            Ok(())
        })
    }
}
impl Volume {
    pub(super) fn file_page_name(&self, l: &Loaded, c: &Child) -> Result<String> {
        self.file_page_id(l, &c.id)
    }
    pub(super) fn file_page_id(&self, l: &Loaded, id: &[u8; 16]) -> Result<String> {
        let key = crypto::kdf::derive(&l.key, &self.fs_id, crypto::kdf::Purpose::FileIndexNaming)?;
        let naming = crate::format::header::NamingConfig {
            algorithm: crypto::naming::algorithm()?,
            key: key.0,
        };
        self.chunk_name(&naming, id, 0)
    }

    pub(super) async fn index_page(
        &self,
        l: &Loaded,
        c: &Child,
        height: u8,
        cache: &mut BTreeMap<[u8; 16], Page>,
    ) -> Result<Page> {
        let p = if let Some(p) = cache.get(&c.id) {
            p.clone()
        } else {
            let name = self.file_page_name(l, c)?;
            let stored = l
                ._reader
                .as_ref()
                .unwrap_or(&self.store)
                .get(&name, c.len as usize + 64)
                .await?
                .ok_or(Error::ChunkMissing)?;
            let plain =
                objects::open_chunk(&l.key, &self.fs_id, &name, &l.suite, c.len, &stored.bytes)?;
            let p = Page::decode(&plain)?;
            cache.insert(c.id, p.clone());
            p
        };
        if p.bounds() != (c.first, c.end, c.count) || (height == 0) != matches!(p, Page::Leaf(_)) {
            return Err(Error::Invalid);
        }
        Ok(p)
    }
    async fn index_records(
        &self,
        l: &Loaded,
        root: &Option<Root>,
        cache: &mut BTreeMap<[u8; 16], Page>,
        range: Option<(u64, u64)>,
    ) -> Result<Vec<Record>> {
        let Some(root) = root else { return Ok(vec![]) };
        root.validate()?;
        let store = FileStore {
            volume: self,
            loaded: l,
            cache: tokio::sync::Mutex::new(cache),
        };
        let engine = Engine::<FileTree, _>::new(&store);
        let input = Input::child(root.child.clone(), root.height);
        // An extent starting before the lower bound can overlap it.
        let mut cursor = match range {
            Some((_, end)) => engine.range(input, 0..end),
            None => engine.scan(input),
        };
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        while let Some(records) = cursor
            .next_batch(|input| {
                let (c, _) = input.expected.as_ref().ok_or(Error::Invalid)?;
                if range.is_some_and(|(a, b)| c.end <= a || c.first >= b) {
                    return Ok(false);
                }
                if !seen.insert(c.id)
                    || seen.len() as u64 > root.child.count * (u64::from(root.height) + 1)
                {
                    return Err(Error::Invalid);
                }
                Ok(true)
            })
            .await?
        {
            out.extend(
                records
                    .into_iter()
                    .filter(|r| range.is_none_or(|(a, _)| r.end > a)),
            );
        }
        if range.is_none() && out.len() as u64 != root.child.count {
            return Err(Error::Invalid);
        }
        Ok(out)
    }
    pub(super) async fn indexed_read_pieces(
        &self,
        l: &Loaded,
        start: u64,
        end: u64,
    ) -> Result<(Vec<Piece>, Vec<super::resources::Memory>)> {
        let InodeContent::Indexed(root) = &l.body.content else {
            return Err(Error::Invalid);
        };
        let Some(tree) = &root.extents else {
            return Ok((vec![], vec![]));
        };
        let mut seen = BTreeSet::new();
        let mut cache = BTreeMap::new();
        let mut pieces = vec![];
        let mut memory = vec![];
        let store = FileStore {
            volume: self,
            loaded: l,
            cache: tokio::sync::Mutex::new(&mut cache),
        };
        let mut cursor =
            Engine::<FileTree, _>::new(&store).scan(Input::child(tree.child.clone(), tree.height));
        while let Some(records) = cursor
            .next_batch(|input| {
                let (child, _) = input.expected.as_ref().ok_or(Error::Invalid)?;
                if child.end <= start || child.first >= end {
                    return Ok(false);
                }
                if !seen.insert(child.id) {
                    return Err(Error::Invalid);
                }
                memory.push(
                    self.resources
                        .work_memory(u64::from(child.len) * 8 + 1024)?,
                );
                Ok(true)
            })
            .await?
        {
            for r in records {
                if r.end > root.size {
                    return Err(Error::Invalid);
                }
                pieces.push(r.piece()?);
            }
        }
        Ok((pieces, memory))
    }
    /// Enumerate pack membership directly when present. Unlink also needs
    /// all three sets of physical index page names.
    pub(super) async fn file_gc_summary(
        &self,
        l: &Loaded,
        names: bool,
    ) -> Result<(
        std::collections::BTreeMap<[u8; 16], crate::format::gc::PackStamp>,
        Vec<String>,
    )> {
        let InodeContent::Indexed(root) = &l.body.content else {
            let mut packs = std::collections::BTreeMap::new();
            for p in super::pieces(&l.body) {
                if p.lifetime.owner == [0; 16]
                    || packs
                        .insert(p.object, p.lifetime.clone())
                        .is_some_and(|old| old != p.lifetime)
                {
                    return Err(Error::Invalid);
                }
            }
            return Ok((
                packs,
                if names {
                    self.index_page_names(l)?
                } else {
                    vec![]
                },
            ));
        };
        let mut packs = std::collections::BTreeMap::new();
        let mut keys = vec![];
        if let Some(tree) = &root.packs {
            self.walk_pack_index(l, tree, |c, page| {
                if names {
                    keys.push(self.file_page_id(l, &c.id)?);
                }
                if let crate::format::pack_index::Page::Leaf(rows) = page.as_ref() {
                    for row in rows {
                        packs.insert(row.pack, row.stamp.clone());
                    }
                }
                Ok(())
            })
            .await?;
            if !names {
                return Ok((packs, keys));
            }
        }
        let mut seen = BTreeSet::new();
        for (tree, extents) in [(&root.extents, true), (&root.versions, false)] {
            if !extents && !names {
                continue;
            }
            let Some(tree) = tree else { continue };
            let mut todo = vec![(tree.child.clone(), tree.height)];
            while let Some((child, height)) = todo.pop() {
                if !seen.insert(child.id) {
                    return Err(Error::Invalid);
                }
                let _memory = self
                    .resources
                    .work_memory(u64::from(child.len) * 8 + 1024)?;
                let mut cache = BTreeMap::new();
                if let Some(page) = l.index.as_ref().and_then(|i| i.pages.get(&child.id)) {
                    cache.insert(child.id, page.clone());
                }
                let page = self.index_page(l, &child, height, &mut cache).await?;
                if names {
                    keys.push(self.file_page_name(l, &child)?);
                }
                match page {
                    Page::Branch(children) => {
                        todo.extend(children.into_iter().map(|c| (c, height - 1)))
                    }
                    Page::Leaf(records) if extents => {
                        for r in records {
                            let p = r.piece()?;
                            if p.lifetime.owner == [0; 16]
                                || packs
                                    .insert(p.object, p.lifetime.clone())
                                    .is_some_and(|old| old != p.lifetime)
                            {
                                return Err(Error::Invalid);
                            }
                        }
                    }
                    Page::Leaf(_) => {}
                }
            }
        }
        Ok((packs, keys))
    }
    pub(super) async fn hydrate_file(&self, l: &mut Loaded) -> Result<()> {
        let InodeContent::Indexed(root) = &l.body.content else {
            return Ok(());
        };
        let root = (**root).clone();
        let estimated = (root.extents.as_ref().map_or(0, |r| r.child.count)
            + root.versions.as_ref().map_or(0, |r| r.child.count))
        .checked_mul(512)
        .ok_or(Error::TooLarge)?
            + 4096;
        let memory = Arc::new(self.resources.memory(estimated)?);
        let mut cache = BTreeMap::new();
        let extents = self
            .index_records(l, &root.extents, &mut cache, None)
            .await?;
        let versions = self
            .index_records(l, &root.versions, &mut cache, None)
            .await?;
        let pieces = extents
            .iter()
            .map(Record::piece)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let allocated: u64 = pieces.iter().map(|p| u64::from(p.len)).sum();
        let content = ChunkedContent {
            size: root.size,
            extents: pieces,
        };
        content.validate()?;
        let mut pack_pages = refs::Pages::new();
        if let Some(packs) = &root.packs {
            let mut counts = refs::Counts::new();
            for p in &content.extents {
                refs::add(&mut counts, p)?;
            }
            self.walk_pack_index(l, packs, |c, page| {
                if let crate::format::pack_index::Page::Leaf(rows) = page.as_ref() {
                    for row in rows {
                        if counts.remove(&row.pack).as_ref() != Some(row) {
                            return Err(Error::Invalid);
                        }
                    }
                }
                pack_pages.insert(c.id, page);
                Ok(())
            })
            .await?;
            if !counts.is_empty() {
                return Err(Error::Invalid);
            }
        }
        let mut mutations: BTreeMap<u64, Mutation> = BTreeMap::new();
        for r in versions {
            let Value::Version(generation) = r.value else {
                return Err(Error::Invalid);
            };
            if generation > l.body.generation {
                return Err(Error::Invalid);
            };
            mutations
                .entry(generation)
                .or_insert(Mutation {
                    generation,
                    size_changed: false,
                    attribute_fields: 0,
                    ranges: vec![],
                })
                .ranges
                .push((r.start, r.end));
        }
        for (i, &g) in root.flags.iter().enumerate().filter(|(_, g)| **g != 0) {
            let m = mutations.entry(g).or_insert(Mutation {
                generation: g,
                size_changed: false,
                attribute_fields: 0,
                ranges: vec![],
            });
            if i == 0 {
                m.size_changed = true;
            } else {
                m.attribute_fields |= 1 << (i - 1);
            }
        }
        l.body.mutations = mutations.into_values().collect();
        if root.size <= inode::FILE_INLINE_SIZE as u64 {
            l.body.content = InodeContent::Inline(root.inline.clone());
        } else {
            if allocated != root.allocated {
                return Err(Error::Invalid);
            }
            l.body.content = InodeContent::Chunks(content);
        }

        l.index = Some(Arc::new(IndexState {
            root,
            pages: cache,
            pack_pages,
            _memory: memory,
        }));
        l._reader = None; // the complete private index is now in the bounded page cache
        Ok(())
    }
    async fn reconcile_index(
        &self,
        l: &Loaded,
        old: Option<Root>,
        records: Vec<Record>,
        cache: &mut BTreeMap<[u8; 16], Page>,
    ) -> Result<Option<Root>> {
        if records.len() as u64 > MAX_ENTRIES {
            return Err(Error::TooLarge);
        }
        let store = FileStore {
            volume: self,
            loaded: l,
            cache: tokio::sync::Mutex::new(cache),
        };
        let engine = Engine::<FileTree, _>::new(&store);
        let tree = if let Some(root) = old {
            let mut cache = store.cache.lock().await;
            let previous = self
                .index_records(l, &Some(root.clone()), &mut cache, None)
                .await?;
            drop(cache);
            let next: BTreeMap<_, _> = records.into_iter().map(|r| (r.start, r)).collect();
            let previous: BTreeMap<_, _> = previous.into_iter().map(|r| (r.start, r)).collect();
            let mut changes = BTreeMap::new();
            for (&key, record) in &previous {
                if next.get(&key) != Some(record) {
                    changes.insert(key, Change::any(next.get(&key).cloned()));
                }
            }
            for (&key, record) in &next {
                if !previous.contains_key(&key) {
                    changes.insert(key, Change::any(Some(record.clone())));
                }
            }
            let edit = engine
                .apply(
                    Some(Input::child(root.child, root.height)),
                    changes,
                    &mut Prepared::new(),
                    &mut (),
                )
                .await?;
            engine.finish(edit, &mut ()).await?
        } else {
            engine.build(records, &mut ()).await?
        };
        match tree.root {
            None => Ok(None),
            Some(root) => {
                if root.height > MAX_HEIGHT {
                    return Err(Error::TooLarge);
                }
                Ok(Some(Root {
                    child: root.child,
                    height: root.height,
                }))
            }
        }
    }
    pub(super) async fn publish_file(&self, l: &Loaded, body: inode::InodeBody) -> Result<Loaded> {
        self.publish_file_expected(l, body, Some(&l.etag)).await
    }

    /// Upload a file publication's immutable revisions (inode and index pages)
    /// before it joins the shared commit lane, so a slow revision PUT delays only
    /// its own file. The lane replays the references, repeats the expected-ETag
    /// check, and publishes them with the root CAS.
    #[cfg(test)]
    pub(super) async fn prepare_publish(
        &self,
        l: &Loaded,
        body: inode::InodeBody,
        expected: Option<&str>,
    ) -> Result<super::commit_queue::Mutation> {
        self.prepare_publish_guarded(l, body, expected, None).await
    }

    pub(super) async fn prepare_publish_guarded(
        &self,
        l: &Loaded,
        body: inode::InodeBody,
        expected: Option<&str>,
        fence: Option<super::flock::WriteFence>,
    ) -> Result<super::commit_queue::Mutation> {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let recorder = if self.local_namespace().is_some()
            && body.size()? <= super::persistent_writeback::SMALL_FILE_LIMIT as u64
        {
            namespace.preupload_deferred(self.store.clone())
        } else {
            namespace.preupload()
        };
        let loaded = self
            .view(recorder.clone())
            .publish_file_expected_inner(l, body, expected)
            .await?;
        let writes = recorder.finish().await?;
        Ok(super::commit_queue::Mutation::Publish(Box::new({
            let before = if expected.is_some() {
                self.file_gc_summary(l, false).await?.0
            } else {
                BTreeMap::new()
            };
            let after = self.file_gc_summary(&loaded, false).await?.0;
            let removed: Vec<_> = before
                .iter()
                .filter(|(id, _)| !after.contains_key(*id))
                .map(|(id, s)| (*id, s.clone()))
                .collect();
            let retired = if let Some(old) = &l.index {
                old.ids()
                    .filter(|id| !loaded.index.as_ref().is_some_and(|i| i.contains(id)))
                    .map(|id| self.file_page_id(l, id))
                    .collect::<Result<Vec<_>>>()?
            } else {
                vec![]
            };
            let keys = if retired.len() > 128 { retired } else { vec![] };
            let release = if removed.len() > 128 || !keys.is_empty() {
                self.create_release_job(loaded.body.id, removed, keys)
                    .await?
            } else {
                None
            };
            super::commit_queue::PreparedPublish {
                loaded,
                writes,
                fence,
                before,
                after,
                release,
            }
        })))
    }

    /// New clone inodes use create-only publication after their private pages upload.
    pub(super) async fn publish_file_expected(
        &self,
        l: &Loaded,
        body: inode::InodeBody,
        expected: Option<&str>,
    ) -> Result<Loaded> {
        self.publish_file_guarded(l, body, expected, None).await
    }

    pub(super) async fn publish_file_guarded(
        &self,
        l: &Loaded,
        body: inode::InodeBody,
        expected: Option<&str>,
        fence: Option<super::flock::WriteFence>,
    ) -> Result<Loaded> {
        if let Some(queue) = self.commit_queue() {
            let publish = self
                .prepare_publish_guarded(l, body, expected, fence)
                .await?;
            return queue.submit(publish).await?.loaded();
        }
        self.transaction(|v| {
            let body = body.clone();
            async move {
                v.check_write_fence(l.body.id, fence).await?;
                v.publish_file_expected_inner(l, body, expected).await
            }
        })
        .await
    }
    pub(super) async fn publish_file_expected_inner(
        &self,
        l: &Loaded,
        mut body: inode::InodeBody,
        expected: Option<&str>,
    ) -> Result<Loaded> {
        if l.body.metadata.mode & 0o777 != body.metadata.mode & 0o777
            && let Some(acl) = &mut body.access_acl
        {
            acl.chmod(body.metadata.mode);
        }
        if let InodeContent::Chunks(chunks) = &mut body.content {
            let birth = self
                .store
                .namespace_store()
                .ok_or(Error::Invalid)?
                .generation_lower_bound()
                .checked_add(1)
                .ok_or(Error::TooLarge)?;
            for p in &mut chunks.extents {
                if p.lifetime.owner == [0; 16] {
                    p.lifetime = crate::format::gc::PackStamp {
                        owner: body.id,
                        birth,
                    };
                }
            }
        }
        if self.store.capture_generation().is_some() {
            if let Some(expected) = expected
                && self.store.head_etag(&self.inode_name(&body.id)?).await? != expected
            {
                return Err(Error::Conflict);
            }
            let mut after = l.clone();
            after.body = body.clone();
            self.reconcile_pack_refs(expected.map(|_| l), &after)
                .await?;
        }
        let count = super::pieces(&body).len();
        let range_count: usize = body.mutations.iter().map(|m| m.ranges.len()).sum();
        if l.index.is_none()
            && count <= 1024
            && body.mutations.len() <= 512
            && range_count <= 2048
            && body.encoded_len().is_ok_and(|len| len <= 1024)
        {
            let wire_memory = Arc::new(
                self.resources
                    .memory(body.encoded_len()? as u64 * 8 + 4096)?,
            );
            let etag = self.publish(l, &body, expected).await?;
            return Ok(Loaded {
                _memory: wire_memory,
                body,
                etag,
                index: None,
                ..l.clone()
            });
        }
        let memory = Arc::new(
            self.resources
                .memory((count as u64 + range_count as u64) * 512 + 4096)?,
        );
        let old = l.index.as_ref().map(|i| &i.root);
        let mut cache = l
            .index
            .as_ref()
            .map(|i| i.pages.clone())
            .unwrap_or_default();
        let extents = super::pieces(&body)
            .into_iter()
            .map(|p| Record::extent(&p))
            .collect::<Vec<_>>();
        let mut pack_pages = refs::Pages::new();
        let packs = if let Some(tree) = old.and_then(|r| r.packs.as_ref()) {
            // Expanded sessions already hold the previous pages. Reconcile
            // the counts by key so unrelated branches keep their IDs.
            pack_pages = l.index.as_ref().unwrap().pack_pages.clone();
            let mut delta = refs::Delta::default();
            for p in super::pieces(&l.body) {
                refs::add(&mut delta.removed, &p)?;
            }
            for r in &extents {
                refs::add(&mut delta.added, &r.piece()?)?;
            }
            delta
                .apply(self, l, tree, &mut pack_pages, &mut Vec::new())
                .await?
                .0
        } else if extents.len() > crate::format::file_index::FANOUT {
            let mut counts = refs::Counts::new();
            for r in &extents {
                refs::add(&mut counts, &r.piece()?)?;
            }
            refs::build(self, l, counts, &mut pack_pages).await?
        } else {
            None
        };
        let allocated = extents.iter().map(|r| r.end - r.start).sum();
        let mut versions = vec![];
        let mut flags = [0; 6];
        for m in &body.mutations {
            if m.size_changed {
                flags[0] = m.generation;
            }
            for i in 0..5 {
                if m.attribute_fields & (1 << i) != 0 {
                    flags[i + 1] = m.generation;
                }
            }
            for &(start, end) in &m.ranges {
                versions.push(Record {
                    start,
                    end,
                    value: Value::Version(m.generation),
                });
            }
        }
        versions.sort_by_key(|r| r.start);
        let extents = self
            .reconcile_index(l, old.and_then(|r| r.extents.clone()), extents, &mut cache)
            .await?;
        let versions = self
            .reconcile_index(
                l,
                old.and_then(|r| r.versions.clone()),
                versions,
                &mut cache,
            )
            .await?;
        let inline = match &body.content {
            InodeContent::Inline(bytes) => bytes.clone(),
            _ => vec![],
        };
        let root = FileRoot {
            size: body.size()?,
            allocated: if inline.is_empty() {
                allocated
            } else {
                inline.len() as u64
            },
            extents,
            packs,
            versions,
            flags,
            inline,
        };
        root.validate(body.generation)?;
        let mut wire = body.clone();
        wire.content = InodeContent::Indexed(Box::new(root.clone()));
        wire.mutations.clear();
        // Authenticate all page summaries and retain only pages reachable from the new roots.
        let mut live_cache = BTreeMap::new();
        for r in [&root.extents, &root.versions].into_iter().flatten() {
            let mut todo = vec![(r.child.clone(), r.height)];
            while let Some((c, h)) = todo.pop() {
                let p = self.index_page(l, &c, h, &mut cache).await?;
                if let Page::Branch(v) = &p {
                    todo.extend(v.iter().cloned().map(|c| (c, h - 1)));
                }
                live_cache.insert(c.id, p);
            }
        }
        let retired: Vec<_> = l
            .index
            .iter()
            .flat_map(|i| i.ids())
            .filter(|id| !live_cache.contains_key(*id) && !pack_pages.contains_key(*id))
            .map(|id| self.file_page_id(l, id))
            .collect::<Result<_>>()?;
        let wire_memory = Arc::new(
            self.resources
                .memory(wire.encoded_len()? as u64 * 8 + 4096)?,
        );
        let etag = self.publish(l, &wire, expected).await?;
        if retired.len() > 128 {
            if self.store.is_transaction_view()
                && let Some(job) = self.create_release_job(body.id, vec![], retired).await?
            {
                self.store.retire_pack_refs(job)?;
            } // preupload's caller registers the combined job outside the lane
        } else {
            self.delete_objects(retired).await;
        }
        Ok(Loaded {
            _reader: Some(self.store.clone()),
            _memory: wire_memory,
            body,
            etag,
            index: Some(Arc::new(IndexState {
                root,
                pages: live_cache,
                pack_pages,
                _memory: memory,
            })),
            ..l.clone()
        })
    }
    pub(super) fn index_page_names(&self, l: &Loaded) -> Result<Vec<String>> {
        let mut out = vec![];
        if let Some(i) = &l.index {
            for id in i.ids() {
                out.push(self.file_page_id(l, id)?);
            }
        }
        Ok(out)
    }
}
