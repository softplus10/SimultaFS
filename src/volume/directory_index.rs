//! Immutable directory B+tree pages; only the directory inode CAS publishes them.
use super::{Error, Loaded, Result, Volume};
use crate::{
    btree::{Address, Change, Engine, Input, Node, Packing, Prepared, Spec, Store, View},
    crypto::objects,
    format::{
        directory::{Directory, Entry, validate_entries},
        directory_tree::{Child, MAX_ENTRIES, MAX_HEIGHT, Page, PageRef, Root},
        inode::{self, InodeContent},
    },
    storage::{BoxFuture, s3::PutResult},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

pub(super) type DirectoryEdits = BTreeMap<String, (Option<Entry>, Option<Entry>)>;

#[derive(Clone)]
struct DirectoryTree;
impl Spec for DirectoryTree {
    // Shorter edits, with room for the encrypted chunk envelope below the
    // namespace's embedded-revision limit. The wire format still allows 128.
    const PACKING: Packing = Packing::new(96, crate::format::namespace::MAX_INLINE - 64);
    type Key = String;
    type Entry = Entry;
    type Child = Child;
    type Page = Page;
    fn key(entry: &Entry) -> &String {
        &entry.name
    }
    fn first(child: &Child) -> &String {
        &child.first
    }
    fn address(child: &Child) -> Address {
        Address {
            epoch: 0,
            id: child.page.id,
            len: child.page.len,
        }
    }
    fn view(page: &Page) -> View<'_, Entry, Child> {
        match page {
            Page::Leaf(v) => View::Leaf(v),
            Page::Branch(v) => View::Branch(v),
        }
    }
    fn leaf(entries: Vec<Entry>) -> Page {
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
        Ok(Child {
            first: page.first().into(),
            page: PageRef {
                id: address.id,
                len: address.len,
            },
        })
    }
}
struct DirectoryStore<'a> {
    volume: &'a Volume,
    loaded: &'a Loaded,
}
impl Store<DirectoryTree> for DirectoryStore<'_> {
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
    fn load<'a>(
        &'a self,
        input: &'a Input<DirectoryTree>,
    ) -> BoxFuture<'a, Result<(Arc<Page>, u8)>> {
        Box::pin(async move {
            let (child, height) = input.expected.as_ref().ok_or(Error::Invalid)?;
            Ok((
                Arc::new(self.volume.read_page(self.loaded, child, *height).await?),
                *height,
            ))
        })
    }
    fn stage<'a>(
        &'a self,
        node: &'a Node<DirectoryTree>,
        _: &'a mut (),
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let name = self.volume.page_name(&node.child.page)?;
            let bytes = objects::seal_chunk(
                &self.loaded.key,
                &self.volume.fs_id,
                &name,
                &self.loaded.suite,
                node.plain.as_ref().ok_or(Error::Invalid)?,
            )?;
            match self.volume.store.put(&name, bytes, None).await? {
                PutResult::Applied(_) => Ok(()),
                PutResult::Conflict => Err(Error::Other(
                    "immutable directory page name collision".into(),
                )),
            }
        })
    }
}

fn payload(loaded: &Loaded) -> Result<&[u8]> {
    if loaded.body.deleted {
        return Err(Error::Missing);
    }
    if loaded.body.kind != inode::DIRECTORY {
        return Err(Error::NotDirectory);
    }
    match &loaded.body.content {
        InodeContent::Inline(bytes) => Ok(bytes),
        _ => Err(Error::Invalid),
    }
}
fn edit(
    entries: &mut Vec<Entry>,
    name: &str,
    expected: &Option<Entry>,
    next: Option<Entry>,
) -> Result<()> {
    let index = entries.partition_point(|e| e.name.as_str() < name);
    let current = entries.get(index).filter(|e| e.name == name).cloned();
    if &current != expected {
        return Err(Error::Conflict);
    }
    if current.is_some() {
        entries.remove(index);
    }
    if let Some(entry) = next {
        entries.insert(index, entry);
    }
    Ok(())
}
impl Volume {
    fn page_name(&self, page: &PageRef) -> Result<String> {
        self.chunk_name(&self.names, &page.id, 0)
    }

    async fn read_page(&self, loaded: &Loaded, child: &Child, height: u8) -> Result<Page> {
        let name = self.page_name(&child.page)?;
        let bytes = self
            .store
            .get(&name, child.page.len as usize + 64)
            .await?
            .ok_or(Error::ChunkMissing)?
            .bytes;
        let plain = objects::open_chunk(
            &loaded.key,
            &self.fs_id,
            &name,
            &loaded.suite,
            child.page.len,
            &bytes,
        )?;
        let page = Page::decode(&plain)?;
        if page.first() != child.first || (height == 0) != matches!(page, Page::Leaf(_)) {
            return Err(Error::Invalid);
        }
        Ok(page)
    }
    #[cfg(test)]
    pub(super) async fn write_page(&self, loaded: &Loaded, page: Page) -> Result<Child> {
        let plain = zeroize::Zeroizing::new(page.encode()?);
        let mut id = crate::crypto::random_array()?;
        while id == [0; 16] {
            id = crate::crypto::random_array()?;
        }
        let reference = PageRef {
            id,
            len: plain.len() as u32,
        };
        let name = self.page_name(&reference)?;
        let bytes = objects::seal_chunk(&loaded.key, &self.fs_id, &name, &loaded.suite, &plain)?;
        match self.store.put(&name, bytes, None).await? {
            PutResult::Applied(_) => Ok(Child {
                first: page.first().into(),
                page: reference,
            }),
            PutResult::Conflict => Err(Error::Other(
                "immutable directory page name collision".into(),
            )),
        }
    }
    pub(super) async fn lookup_loaded(&self, loaded: &Loaded, name: &str) -> Result<Option<Entry>> {
        let bytes = payload(loaded)?;
        if !Root::is_tree(bytes) {
            return Ok(Directory::decode(bytes)?
                .entries
                .into_iter()
                .find(|e| e.name == name));
        }
        let root = Root::decode(bytes)?;
        let mut child = root.child;
        let mut height = root.height;
        loop {
            match self.read_page(loaded, &child, height).await? {
                Page::Leaf(entries) => return Ok(entries.into_iter().find(|e| e.name == name)),
                Page::Branch(children) => {
                    let index = children
                        .partition_point(|c| c.first.as_str() <= name)
                        .saturating_sub(1);
                    child = children[index].clone();
                    height -= 1;
                }
            }
        }
    }
    async fn lookup_inner(&self, id: [u8; 16], name: &str) -> Result<Option<Entry>> {
        self.read_consistent(id, |loaded| async move {
            self.lookup_loaded(&loaded, name).await
        })
        .await
    }
    pub(super) async fn directory_pages(
        &self,
        loaded: &Loaded,
    ) -> Result<(Directory, Vec<String>)> {
        let bytes = payload(loaded)?;
        if !Root::is_tree(bytes) {
            return Ok((Directory::decode(bytes)?, vec![]));
        }
        let root = Root::decode(bytes)?;
        let mut todo = vec![(root.child, root.height)];
        let mut seen = BTreeSet::new();
        let mut entries = Vec::new();
        let mut names = Vec::new();
        while let Some((child, height)) = todo.pop() {
            if !seen.insert(child.page.id)
                || seen.len() as u64 > root.entries * (u64::from(root.height) + 1)
            {
                return Err(Error::Invalid);
            }
            names.push(self.page_name(&child.page)?);
            match self.read_page(loaded, &child, height).await? {
                Page::Leaf(leaf) => {
                    entries.extend(leaf);
                    if entries.len() as u64 > root.entries {
                        return Err(Error::Invalid);
                    }
                }
                Page::Branch(children) => {
                    todo.extend(children.into_iter().rev().map(|child| (child, height - 1)))
                }
            }
        }
        if entries.len() as u64 != root.entries {
            return Err(Error::Invalid);
        }
        validate_entries(&entries, MAX_ENTRIES as usize)?;
        Ok((Directory { entries }, names))
    }
    pub(super) async fn directory(&self, loaded: &Loaded) -> Result<Directory> {
        Ok(self.directory_pages(loaded).await?.0)
    }
    pub(super) fn directory_is_empty(&self, loaded: &Loaded) -> Result<bool> {
        let bytes = payload(loaded)?;
        if Root::is_tree(bytes) {
            Root::decode(bytes)?;
            Ok(false)
        } else {
            Ok(Directory::decode(bytes)?.entries.is_empty())
        }
    }
    pub(super) async fn prepare_directory(
        &self,
        loaded: &Loaded,
        directory: &Directory,
    ) -> Result<(InodeContent, Vec<String>)> {
        let (_, retired) = self.directory_pages(loaded).await?;
        Ok((self.build_directory(loaded, directory).await?, retired))
    }
    pub(super) async fn build_directory(
        &self,
        loaded: &Loaded,
        directory: &Directory,
    ) -> Result<InodeContent> {
        validate_entries(&directory.entries, MAX_ENTRIES as usize)?;
        match directory.encode() {
            Ok(bytes) if bytes.len() <= 512 => return Ok(InodeContent::Inline(bytes)),
            Ok(_) => {}
            Err(crate::format::header::FormatError::TooLarge) => {}
            Err(error) => return Err(error.into()),
        }
        let store = DirectoryStore {
            volume: self,
            loaded,
        };
        let tree = Engine::<DirectoryTree, _>::new(&store)
            .build(directory.entries.clone(), &mut ())
            .await?;
        let root = tree.root.ok_or(Error::Invalid)?;
        if root.height > MAX_HEIGHT {
            return Err(Error::TooLarge);
        }
        Ok(InodeContent::Inline(
            Root {
                child: root.child,
                height: root.height,
                entries: directory.entries.len() as u64,
            }
            .encode()?,
        ))
    }
    /// Copy the affected path and compatible neighbors. Old pages stay immutable.
    pub(super) async fn prepare_directory_edit(
        &self,
        loaded: &Loaded,
        name: &str,
        expected: &Option<Entry>,
        next: Option<Entry>,
    ) -> Result<(InodeContent, Vec<String>)> {
        self.prepare_directory_edits(
            loaded,
            BTreeMap::from([(name.to_owned(), (expected.clone(), next))]),
        )
        .await
    }
    pub(super) async fn prepare_directory_edits(
        &self,
        loaded: &Loaded,
        edits: DirectoryEdits,
    ) -> Result<(InodeContent, Vec<String>)> {
        let bytes = payload(loaded)?;
        if !Root::is_tree(bytes) {
            let mut directory = Directory::decode(bytes)?;
            for (name, (expected, next)) in edits {
                edit(&mut directory.entries, &name, &expected, next)?;
            }
            return Ok((self.build_directory(loaded, &directory).await?, vec![]));
        }
        let root = Root::decode(bytes)?;
        let removed = edits.values().filter(|(e, _)| e.is_some()).count() as u64;
        let added = edits.values().filter(|(_, n)| n.is_some()).count() as u64;
        let count = root
            .entries
            .checked_sub(removed)
            .and_then(|n| n.checked_add(added))
            .ok_or(Error::TooLarge)?;
        if count > MAX_ENTRIES {
            return Err(Error::TooLarge);
        }
        let store = DirectoryStore {
            volume: self,
            loaded,
        };
        let engine = Engine::<DirectoryTree, _>::new(&store);
        let changes = edits
            .into_iter()
            .map(|(name, (expected, next))| (name, Change::exact(expected, next)))
            .collect();
        let edit = engine
            .apply(
                Some(Input::child(root.child, root.height)),
                changes,
                &mut Prepared::new(),
                &mut (),
            )
            .await?;
        let tree = engine.finish(edit, &mut ()).await?;
        let content = match tree.root {
            None => InodeContent::Inline(Directory::default().encode()?),
            Some(root) => {
                if root.height > MAX_HEIGHT {
                    return Err(Error::TooLarge);
                }
                InodeContent::Inline(
                    Root {
                        child: root.child,
                        height: root.height,
                        entries: count,
                    }
                    .encode()?,
                )
            }
        };
        let retired = tree
            .retired
            .into_iter()
            .map(|r| {
                self.page_name(&PageRef {
                    id: r.id,
                    len: r.len,
                })
            })
            .collect::<Result<_>>()?;
        Ok((content, retired))
    }
}

impl Volume {
    /// Return a bounded lexicographic batch, without materializing the directory.
    async fn directory_after_inner(
        &self,
        id: [u8; 16],
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        if limit == 0 || limit > 256 {
            return Err(Error::Invalid);
        }
        self.read_consistent(id, |loaded| async move {
            let bytes = payload(&loaded)?;
            if !Root::is_tree(bytes) {
                return Ok(Directory::decode(bytes)?
                    .entries
                    .into_iter()
                    .filter(|e| after.is_none_or(|a| e.name.as_str() > a))
                    .take(limit)
                    .collect());
            }
            let root = Root::decode(bytes)?;
            let mut todo = vec![(root.child, root.height)];
            let mut entries = vec![];
            while let Some((child, height)) = todo.pop() {
                match self.read_page(&loaded, &child, height).await? {
                    Page::Leaf(leaf) => {
                        for entry in leaf {
                            if after.is_none_or(|a| entry.name.as_str() > a) {
                                entries.push(entry);
                                if entries.len() == limit {
                                    return Ok(entries);
                                }
                            }
                        }
                    }
                    Page::Branch(children) => {
                        let first = after.map_or(0, |a| {
                            children
                                .partition_point(|c| c.first.as_str() <= a)
                                .saturating_sub(1)
                        });
                        todo.extend(
                            children
                                .into_iter()
                                .skip(first)
                                .rev()
                                .map(|c| (c, height - 1)),
                        );
                    }
                }
            }
            Ok(entries)
        })
        .await
    }
}

impl Volume {
    /// Look up an entry and its attributes from the same committed root.
    pub async fn lookup_with_inode(
        &self,
        id: [u8; 16],
        name: &str,
    ) -> Result<Option<(Entry, Loaded)>> {
        self.read_transaction(|v| async move {
            let Some(entry) = v.lookup_inner(id, name).await? else {
                return Ok(None);
            };
            let loaded = v.load(entry.id).await?;
            Ok(Some((entry, loaded)))
        })
        .await
    }
    pub async fn lookup(&self, id: [u8; 16], name: &str) -> Result<Option<Entry>> {
        self.read_transaction(|v| async move { v.lookup_inner(id, name).await })
            .await
    }
    pub async fn directory_after(
        &self,
        id: [u8; 16],
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Entry>> {
        self.read_transaction(|v| async move { v.directory_after_inner(id, after, limit).await })
            .await
    }

    /// Names and attributes from one committed root. Missing children remain in
    /// the result so a caller can advance its cursor past a dangling entry.
    /// Read parallelism is independent of the writer's upload configuration.
    pub async fn directory_after_with_inodes(
        &self,
        id: [u8; 16],
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<(Entry, Option<Loaded>)>> {
        self.read_transaction(|view| async move {
            let entries = view.directory_after_inner(id, after, limit).await?;
            let mut loaded = vec![None; entries.len()];
            for (chunk_index, chunk) in entries.chunks(8).enumerate() {
                let mut jobs = tokio::task::JoinSet::new();
                for (offset, entry) in chunk.iter().enumerate() {
                    let view = view.clone();
                    let id = entry.id;
                    jobs.spawn(async move { (chunk_index * 8 + offset, view.load(id).await) });
                }
                while let Some(result) = jobs.join_next().await {
                    let (index, result) = result?;
                    match result {
                        Ok(value) => loaded[index] = Some(value),
                        Err(Error::Missing) => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            Ok(entries.into_iter().zip(loaded).collect())
        })
        .await
    }
}
