//! Atomic namespace edits over one immutable root snapshot.
use super::{Error, Loaded, Result, Volume, cas_backoff, retry_cas};
use crate::format::{
    directory::{Directory, Entry},
    inode::{self, InodeContent},
    metadata::{Metadata, Timestamp},
};
use std::collections::BTreeSet;

pub(super) fn validate_name(name: &str) -> Result<()> {
    Directory {
        entries: vec![Entry {
            name: name.into(),
            id: [1; 16],
            kind: inode::FILE,
        }],
    }
    .encode()?;
    Ok(())
}
impl Volume {
    pub(super) async fn edit_entry(
        &self,
        parent: [u8; 16],
        name: &str,
        expected: Option<Entry>,
        next: Option<Entry>,
    ) -> Result<()> {
        self.transaction(|v| {
            let expected = expected.clone();
            let next = next.clone();
            async move { v.edit_entry_inner(parent, name, expected, next).await }
        })
        .await
    }
    async fn edit_entry_inner(
        &self,
        parent: [u8; 16],
        name: &str,
        expected: Option<Entry>,
        next: Option<Entry>,
    ) -> Result<()> {
        validate_name(name)?;
        retry_cas(|attempt| {
            let expected = &expected;
            let next = &next;
            async move {
                let loaded = match self.load_writable(parent).await {
                    Ok(l) => l,
                    Err(Error::Conflict) => {
                        cas_backoff(attempt).await;
                        return Ok(None);
                    }
                    Err(e) => return Err(e),
                };
                let (content, retired) = match self
                    .prepare_directory_edit(&loaded, name, expected, next.clone())
                    .await
                {
                    Err(Error::ChunkMissing) if self.inode_etag(parent).await? != loaded.etag => {
                        return Ok(None);
                    }
                    result => result?,
                };
                let mut body = loaded.body.clone();
                body.content = content;
                body.nlink = body
                    .nlink
                    .checked_sub(u32::from(
                        expected
                            .as_ref()
                            .is_some_and(|e| e.kind == inode::DIRECTORY),
                    ))
                    .and_then(|n| {
                        n.checked_add(u32::from(
                            next.as_ref().is_some_and(|e| e.kind == inode::DIRECTORY),
                        ))
                    })
                    .ok_or(Error::TooLarge)?;
                body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
                body.metadata.mtime = Timestamp::now();
                body.metadata.ctime = body.metadata.mtime;
                match self.publish(&loaded, &body, Some(&loaded.etag)).await {
                    Ok(_) => {
                        self.delete_objects(retired).await;
                        Ok(Some(()))
                    }
                    Err(Error::Conflict) => Ok(None),
                    Err(e) => Err(e),
                }
            }
        })
        .await
    }
    pub async fn create(&self, parent: [u8; 16], name: &str, kind: u8) -> Result<Loaded> {
        self.create_with_metadata(
            parent,
            name,
            kind,
            Metadata::new(
                0,
                0,
                if kind == inode::DIRECTORY {
                    0o755
                } else {
                    0o644
                },
            ),
        )
        .await
    }
    pub(super) async fn create_with_metadata_inner(
        &self,
        parent: [u8; 16],
        name: &str,
        kind: u8,
        metadata: Metadata,
    ) -> Result<Loaded> {
        if !matches!(kind, inode::FILE | inode::DIRECTORY) {
            return Err(Error::Invalid);
        }
        self.create_entry(parent, name, kind, metadata, None, None)
            .await
    }
    /// Apply POSIX setgid, default ACL and umask using one parent read.
    pub(super) async fn create_inheriting_metadata_inner(
        &self,
        parent: [u8; 16],
        name: &str,
        kind: u8,
        mut metadata: Metadata,
        umask: u16,
    ) -> Result<Loaded> {
        if !matches!(kind, inode::FILE | inode::DIRECTORY) {
            return Err(Error::Invalid);
        }
        let loaded = self.load(parent).await?;
        let default_acl = loaded.body.default_acl.clone();
        let access_acl = if let Some(mut access) = default_acl.clone() {
            access.inherit(metadata.mode);
            metadata.mode = access.changes_mode(metadata.mode);
            access.is_extended().then_some(access)
        } else {
            metadata.mode &= !umask;
            None
        };
        if loaded.body.metadata.mode & 0o2000 != 0 {
            metadata.gid = loaded.body.metadata.gid;
            if kind == inode::DIRECTORY {
                metadata.mode |= 0o2000;
            }
        }
        let mut child = self
            .create_entry(parent, name, kind, metadata, None, Some(loaded))
            .await?;
        if access_acl.is_some() || (kind == inode::DIRECTORY && default_acl.is_some()) {
            child.body.access_acl = access_acl;
            if kind == inode::DIRECTORY {
                child.body.default_acl = default_acl;
            }
            child.etag = self.publish(&child, &child.body, Some(&child.etag)).await?;
        }
        Ok(child)
    }
    async fn create_entry(
        &self,
        parent: [u8; 16],
        name: &str,
        kind: u8,
        metadata: Metadata,
        content: Option<Vec<u8>>,
        parent_snapshot: Option<Loaded>,
    ) -> Result<Loaded> {
        validate_name(name)?;
        let existing = match parent_snapshot {
            Some(loaded) => match self.lookup_loaded(&loaded, name).await {
                // A concurrent directory edit may have retired a tree page.
                Err(Error::ChunkMissing) => self.lookup(parent, name).await?,
                result => result?,
            },
            None => self.lookup(parent, name).await?,
        };
        if existing.is_some() {
            return Err(Error::Exists);
        }
        let loaded = self
            .create_child_inode(parent, kind, metadata, content.as_deref())
            .await?;
        let e = Entry {
            name: name.into(),
            id: loaded.body.id,
            kind,
        };
        self.edit_entry(parent, name, None, Some(e)).await?;
        Ok(loaded)
    }
    pub(super) async fn create_child_inode(
        &self,
        parent: [u8; 16],
        kind: u8,
        metadata: Metadata,
        content: Option<&[u8]>,
    ) -> Result<Loaded> {
        for _ in 0..8 {
            let id = self.allocate_inode(&parent)?;
            let result = if let Some(content) = content {
                self.create_inode_content(id, kind, metadata.clone(), content.to_vec())
                    .await
            } else {
                self.create_inode(id, kind, metadata.clone()).await
            };
            match result {
                Ok(loaded) => return Ok(loaded),
                Err(Error::Conflict) => continue, // create-only ID collision, never overwrite
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict)
    }
    pub(super) async fn symlink_inner(
        &self,
        parent: [u8; 16],
        name: &str,
        target: &[u8],
        metadata: Metadata,
    ) -> Result<Loaded> {
        if target.is_empty() || target.len() > 4096 || target.contains(&0) {
            return Err(Error::Invalid);
        }
        self.create_entry(
            parent,
            name,
            inode::SYMLINK,
            metadata,
            Some(target.to_vec()),
            None,
        )
        .await
    }
    pub async fn readlink(&self, id: [u8; 16]) -> Result<Vec<u8>> {
        let l = self.load(id).await?;
        if l.body.kind != inode::SYMLINK {
            return Err(Error::Invalid);
        }
        let InodeContent::Inline(bytes) = l.body.content else {
            return Err(Error::Invalid);
        };
        Ok(bytes)
    }
    async fn change_links(&self, id: [u8; 16], delta: i32) -> Result<Loaded> {
        retry_cas(|_| async {
            let mut l = self.load_writable(id).await?;
            let mut b = l.body.clone();
            b.nlink = if delta < 0 {
                b.nlink
                    .checked_sub(delta.unsigned_abs())
                    .ok_or(Error::Invalid)?
            } else {
                b.nlink.checked_add(delta as u32).ok_or(Error::TooLarge)?
            };
            b.generation = b.generation.checked_add(1).ok_or(Error::TooLarge)?;
            b.metadata.ctime = Timestamp::now();
            match self.publish(&l, &b, Some(&l.etag)).await {
                Ok(e) => {
                    l.body = b;
                    l.etag = e;
                    Ok(Some(l))
                }
                Err(Error::Conflict) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await
    }
    pub(super) async fn link_inner(
        &self,
        id: [u8; 16],
        parent: [u8; 16],
        name: &str,
    ) -> Result<Loaded> {
        validate_name(name)?;
        let l = self.load(id).await?;
        if l.body.nlink == 0 {
            return Err(Error::Missing);
        }
        if l.body.kind == inode::DIRECTORY {
            return Err(Error::Permission);
        }
        if self.lookup(parent, name).await?.is_some() {
            return Err(Error::Exists);
        }
        self.change_links(id, 1).await?;
        if let Err(e) = self
            .edit_entry(
                parent,
                name,
                None,
                Some(Entry {
                    name: name.into(),
                    id,
                    kind: l.body.kind,
                }),
            )
            .await
        {
            let _ = self.change_links(id, -1).await;
            return Err(e);
        }
        self.load(id).await
    }
    pub(super) async fn unlink_inner(&self, parent: [u8; 16], name: &str) -> Result<()> {
        let e = self.lookup(parent, name).await?.ok_or(Error::Missing)?;
        if e.kind == inode::DIRECTORY {
            return Err(Error::IsDirectory);
        }
        self.edit_entry(parent, name, Some(e.clone()), None).await?;
        self.change_links(e.id, -1).await?;
        Ok(())
    }
    pub(super) async fn rmdir_inner(&self, parent: [u8; 16], name: &str) -> Result<()> {
        validate_name(name)?;
        let e = self.lookup(parent, name).await?.ok_or(Error::Missing)?;
        if e.kind != inode::DIRECTORY {
            return Err(Error::NotDirectory);
        }
        let loaded = self.load_writable(e.id).await?;
        self.retire_directory(&loaded).await?;
        self.edit_entry(parent, name, Some(e), None).await
    }
    async fn retire_directory(&self, loaded: &Loaded) -> Result<()> {
        if !self.directory_is_empty(loaded)? {
            return Err(Error::NotEmpty);
        }
        let mut body = loaded.body.clone();
        body.deleted = true;
        body.nlink = 0;
        body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
        body.metadata.ctime = Timestamp::now();
        self.publish(loaded, &body, Some(&loaded.etag)).await?;
        Ok(())
    }
    async fn directory_tree(&self, root: [u8; 16]) -> Result<BTreeSet<[u8; 16]>> {
        let mut todo = vec![root];
        let mut seen = BTreeSet::new();
        while let Some(id) = todo.pop() {
            if !seen.insert(id) {
                continue;
            }
            if seen.len() > 65536 {
                return Err(Error::TooLarge);
            }
            todo.extend(
                self.list(id)
                    .await?
                    .into_iter()
                    .filter(|e| e.kind == inode::DIRECTORY)
                    .map(|e| e.id),
            );
        }
        Ok(seen)
    }
    pub async fn rename(
        &self,
        parent: [u8; 16],
        name: &str,
        new_parent: [u8; 16],
        new_name: &str,
        no_replace: bool,
    ) -> Result<()> {
        self.rename_entry(parent, name, new_parent, new_name, no_replace)
            .await?;
        Ok(())
    }
    pub(super) async fn rename_entry_inner(
        &self,
        parent: [u8; 16],
        name: &str,
        new_parent: [u8; 16],
        new_name: &str,
        no_replace: bool,
    ) -> Result<Entry> {
        validate_name(name)?;
        validate_name(new_name)?;
        let source = self.lookup(parent, name).await?.ok_or(Error::Missing)?;
        let target = self.lookup(new_parent, new_name).await?;
        if no_replace && target.is_some() {
            return Err(Error::Exists);
        }
        if parent == new_parent && name == new_name {
            return Ok(source);
        }
        if target.as_ref().is_some_and(|e| e.id == source.id) {
            return Ok(source);
        }
        if let Some(t) = &target {
            match (source.kind == inode::DIRECTORY, t.kind == inode::DIRECTORY) {
                (true, false) => return Err(Error::NotDirectory),
                (false, true) => return Err(Error::IsDirectory),
                _ => {}
            }
        }
        let topology = source.kind == inode::DIRECTORY;
        let tree = if topology {
            self.directory_tree(source.id).await?
        } else {
            BTreeSet::new()
        };
        if tree.contains(&new_parent) {
            return Err(Error::Invalid);
        }
        if let Some(t) = &target
            && t.kind == inode::DIRECTORY
        {
            self.retire_directory(&self.load_writable(t.id).await?)
                .await?;
        }
        let moved = Entry {
            name: new_name.into(),
            ..source.clone()
        };
        self.edit_entry(parent, name, Some(source.clone()), None)
            .await?;
        self.edit_entry(new_parent, new_name, target.clone(), Some(moved))
            .await?;
        self.change_links(source.id, 0).await?;
        if let Some(t) = &target
            && t.kind != inode::DIRECTORY
        {
            self.change_links(t.id, -1).await?;
        }
        Ok(Entry {
            name: new_name.into(),
            ..source
        })
    }
}

impl Volume {
    pub async fn create_with_metadata(
        &self,
        parent: [u8; 16],
        name: &str,
        kind: u8,
        metadata: Metadata,
    ) -> Result<Loaded> {
        if let Some(queue) = self.commit_queue() {
            return queue
                .submit(super::commit_queue::Mutation::Create {
                    parent,
                    name: name.into(),
                    kind,
                    metadata,
                    inherit: None,
                })
                .await?
                .loaded();
        }
        self.transaction(|v| {
            let metadata = metadata.clone();
            async move {
                v.create_with_metadata_inner(parent, name, kind, metadata.clone())
                    .await
            }
        })
        .await
    }
}

impl Volume {
    pub async fn create_inheriting_metadata(
        &self,
        parent: [u8; 16],
        name: &str,
        kind: u8,
        metadata: Metadata,
    ) -> Result<Loaded> {
        self.create_with_umask(parent, name, kind, metadata, 0)
            .await
    }

    pub async fn create_with_umask(
        &self,
        parent: [u8; 16],
        name: &str,
        kind: u8,
        metadata: Metadata,
        umask: u16,
    ) -> Result<Loaded> {
        if let Some(queue) = self.commit_queue() {
            return queue
                .submit(super::commit_queue::Mutation::Create {
                    parent,
                    name: name.into(),
                    kind,
                    metadata,
                    inherit: Some(umask),
                })
                .await?
                .loaded();
        }
        self.transaction(|v| {
            let metadata = metadata.clone();
            async move {
                v.create_inheriting_metadata_inner(parent, name, kind, metadata.clone(), umask)
                    .await
            }
        })
        .await
    }
}

impl Volume {
    pub async fn symlink(
        &self,
        parent: [u8; 16],
        name: &str,
        target: &[u8],
        metadata: Metadata,
    ) -> Result<Loaded> {
        if let Some(queue) = self.commit_queue() {
            return queue
                .submit(super::commit_queue::Mutation::Symlink {
                    parent,
                    name: name.into(),
                    target: target.to_vec(),
                    metadata,
                })
                .await?
                .loaded();
        }
        self.transaction(|v| {
            let metadata = metadata.clone();
            async move {
                v.symlink_inner(parent, name, target, metadata.clone())
                    .await
            }
        })
        .await
    }
}

impl Volume {
    pub async fn link(&self, id: [u8; 16], parent: [u8; 16], name: &str) -> Result<Loaded> {
        if let Some(queue) = self.commit_queue() {
            return queue
                .submit(super::commit_queue::Mutation::Link {
                    id,
                    parent,
                    name: name.into(),
                })
                .await?
                .loaded();
        }
        self.transaction(|v| async move { v.link_inner(id, parent, name).await })
            .await
    }
}

impl Volume {
    pub async fn unlink(&self, parent: [u8; 16], name: &str) -> Result<()> {
        if let Some(queue) = self.commit_queue() {
            return queue
                .submit(super::commit_queue::Mutation::Unlink {
                    parent,
                    name: name.into(),
                })
                .await?
                .done();
        }
        self.transaction(|v| async move { v.unlink_inner(parent, name).await })
            .await
    }
}

impl Volume {
    pub async fn rmdir(&self, parent: [u8; 16], name: &str) -> Result<()> {
        if let Some(queue) = self.commit_queue() {
            return queue
                .submit(super::commit_queue::Mutation::Rmdir {
                    parent,
                    name: name.into(),
                })
                .await?
                .done();
        }
        self.transaction(|v| async move { v.rmdir_inner(parent, name).await })
            .await
    }
}

impl Volume {
    pub async fn rename_entry(
        &self,
        parent: [u8; 16],
        name: &str,
        new_parent: [u8; 16],
        new_name: &str,
        no_replace: bool,
    ) -> Result<Entry> {
        if let Some(queue) = self.commit_queue() {
            return queue
                .submit(super::commit_queue::Mutation::Rename {
                    parent,
                    name: name.into(),
                    new_parent,
                    new_name: new_name.into(),
                    no_replace,
                })
                .await?
                .entry();
        }
        self.transaction(|v| async move {
            v.rename_entry_inner(parent, name, new_parent, new_name, no_replace)
                .await
        })
        .await
    }
}
