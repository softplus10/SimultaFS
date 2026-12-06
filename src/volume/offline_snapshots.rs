//! Offline metadata copies with a separate authenticated catalog publication.
use super::{Error, FileSession, Loaded, Result, Volume, gc::Reachable};
use crate::{
    crypto::{self, SecretKey, encryption, kdf},
    format::{
        directory::Entry,
        header::{Extension, Header, MAX_SIZE, ProtectedConfig},
        inode::{self, InodeContent},
        metadata::Timestamp,
        snapshot::{Catalog, CatalogObject, MAX_SNAPSHOTS, SnapshotInfo, validate_name},
    },
    storage::s3::PutResult,
};
use std::{collections::BTreeMap, path::Path, sync::Arc};
use zeroize::Zeroizing;

#[derive(Clone, Copy, Debug)]
pub struct SnapshotOptions {
    /// Assert ALL mounts, mappings, uploaders, GC and other administrators are stopped.
    pub offline: bool,
    pub max_objects: usize,
}
impl Default for SnapshotOptions {
    fn default() -> Self {
        Self {
            offline: false,
            max_objects: 100_000,
        }
    }
}
impl SnapshotOptions {
    fn check(self) -> Result<()> {
        if !self.offline || self.max_objects == 0 {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

/// Read-only access to a published snapshot. No mutable Volume is exposed.
pub struct SnapshotView {
    pub info: SnapshotInfo,
    volume: Arc<Volume>,
}
pub struct SnapshotFile {
    session: FileSession,
}
impl SnapshotFile {
    pub fn size(&self) -> u64 {
        self.session.size
    }
    pub async fn read(&mut self, offset: u64, size: usize) -> Result<Vec<u8>> {
        self.session.read(offset, size).await
    }
}
impl SnapshotView {
    pub fn root(&self) -> [u8; 16] {
        self.volume.root
    }
    pub async fn load(&self, id: [u8; 16]) -> Result<Loaded> {
        self.volume.load(id).await
    }
    pub async fn list(&self, id: [u8; 16]) -> Result<Vec<Entry>> {
        self.volume.list(id).await
    }
    pub async fn lookup(&self, parent: [u8; 16], name: &str) -> Result<Option<Entry>> {
        self.volume.lookup(parent, name).await
    }
    pub async fn readlink(&self, id: [u8; 16]) -> Result<Vec<u8>> {
        self.volume.readlink(id).await
    }
    pub fn file(&self, loaded: Loaded, cache: &Path) -> Result<SnapshotFile> {
        Ok(SnapshotFile {
            session: self.volume.file(loaded, cache)?,
        })
    }
}

pub(super) struct LoadedCatalog {
    pub catalog: Catalog,
    pub extensions: Vec<Extension>,
    pub etag: String,
}

impl Volume {
    pub(super) fn snapshot_catalog_name(&self) -> String {
        format!("{}snapshots/catalog", self.prefix)
    }

    async fn validate_snapshot_header(&self) -> Result<()> {
        let stored = self
            .store
            .get(&format!("{}header", self.prefix), MAX_SIZE)
            .await?
            .ok_or(Error::Missing)?;
        let header = Header::decode(&stored.bytes)?;
        if header.filesystem_id != self.fs_id {
            return Err(Error::Conflict);
        }
        let key = kdf::derive(&self.master, &self.fs_id, kdf::Purpose::Header)?;
        let config = ProtectedConfig::decode(&encryption::open(
            &header.protected,
            &key,
            &header.protected_aad()?,
        )?)?;
        if config.root_inode != self.root || config.naming != self.names {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    pub(super) async fn read_snapshot_catalog(&self) -> Result<LoadedCatalog> {
        let name = self.snapshot_catalog_name();
        let stored = self
            .store
            .get(&name, MAX_SIZE)
            .await?
            .ok_or(Error::Missing)?;
        let _memory = self
            .resources
            .work_memory(stored.bytes.len() as u64 * 4 + 4096)?;
        let object = CatalogObject::decode(&stored.bytes)?;
        let key = kdf::derive(&self.master, &self.fs_id, kdf::Purpose::SnapshotCatalog)?;
        let plain = encryption::open(&object.protected, &key, &object.aad(&self.fs_id, &name)?)?;
        let catalog = Catalog::decode(&plain)?;
        Ok(LoadedCatalog {
            catalog,
            extensions: object.extensions,
            etag: stored.etag,
        })
    }

    pub(super) async fn publish_snapshot_catalog(
        &self,
        catalog: &Catalog,
        extensions: &[Extension],
        expected: Option<&str>,
    ) -> Result<()> {
        let name = self.snapshot_catalog_name();
        let plain = Zeroizing::new(catalog.encode()?);
        let mut object = CatalogObject {
            protected: encryption::region(self.suite.clone())?,
            extensions: extensions.to_vec(),
        };
        let key = kdf::derive(&self.master, &self.fs_id, kdf::Purpose::SnapshotCatalog)?;
        let aad = object.aad(&self.fs_id, &name)?;
        encryption::seal(&mut object.protected, &key, &aad, &plain)?;
        match self.store.put(&name, object.encode()?, expected).await? {
            PutResult::Applied(_) => Ok(()),
            PutResult::Conflict => Err(Error::Conflict),
        }
    }

    pub(super) fn snapshot_volume(&self, info: &SnapshotInfo) -> Arc<Self> {
        Arc::new(Self {
            fs_id: self.fs_id,
            root: info.root,
            prefix: format!(
                "{}snapshots/{}/",
                self.prefix,
                uuid::Uuid::from_bytes(info.id).simple()
            ),
            data_prefix: self.data_prefix.clone(),
            store: self.store.clone(),
            master: SecretKey::from_bytes(self.master.0),
            names: self.names.clone(),
            suite: self.suite.clone(),
            writer: self.writer,
            resources: self.resources.clone(),
            packs: Arc::default(),
        })
    }

    pub async fn list_snapshots(&self) -> Result<Vec<SnapshotInfo>> {
        self.validate_snapshot_header().await?;
        Ok(self.read_snapshot_catalog().await?.catalog.snapshots)
    }
    pub async fn open_snapshot(&self, id: [u8; 16]) -> Result<SnapshotView> {
        let info = self
            .list_snapshots()
            .await?
            .into_iter()
            .find(|s| s.id == id)
            .ok_or(Error::Missing)?;
        let volume = self.snapshot_volume(&info);
        volume.load(info.root).await?;
        Ok(SnapshotView { info, volume })
    }

    async fn check_tree_etags(&self, tree: &Reachable) -> Result<()> {
        for (key, etag) in &tree.etags {
            if self.store.head_etag(key).await? != *etag {
                return Err(Error::Conflict);
            }
        }
        Ok(())
    }

    async fn copy_snapshot_tree(
        &self,
        target: &Volume,
        tree: &Reachable,
        ids: &BTreeMap<[u8; 16], [u8; 16]>,
    ) -> Result<()> {
        for (&id, &kind) in &tree.inodes {
            let mut source = self.load(id).await?;
            if source.etag != tree.etags[&self.inode_name(&id)?] {
                return Err(Error::Conflict);
            }
            self.hydrate_file(&mut source).await?;
            let mut directory = if kind == inode::DIRECTORY {
                Some(self.directory(&source).await?)
            } else {
                None
            };
            let bytes = match &source.body.content {
                InodeContent::Inline(b) => b.len() as u64,
                InodeContent::Chunks(c) => c.extents.len() as u64 * 512,
                _ => return Err(Error::Invalid),
            } + source
                .body
                .mutations
                .iter()
                .map(|m| m.ranges.len() as u64 * 32 + 64)
                .sum::<u64>();
            let memory = Arc::new(
                target.resources.memory(
                    bytes
                        + directory
                            .as_ref()
                            .map_or(0, |d| d.entries.len() as u64 * 512)
                        + 4096,
                )?,
            );
            let mut body = source.body;
            body.id = ids[&id];
            let mut loaded = Loaded {
                body,
                object_extensions: source.object_extensions,
                key: Arc::new(SecretKey::generate()?),
                suite: source.suite,
                etag: String::new(),
                index: None,
                _memory: memory,
            };
            if let Some(directory) = &mut directory {
                for entry in &mut directory.entries {
                    entry.id = *ids.get(&entry.id).ok_or(Error::Conflict)?;
                }
                loaded.body.content = target.build_directory(&loaded, directory).await?;
                target.publish(&loaded, &loaded.body, None).await?;
            } else if kind == inode::FILE {
                target
                    .publish_file_expected(&loaded, loaded.body.clone(), None)
                    .await?;
            } else {
                target.publish(&loaded, &loaded.body, None).await?;
            }
        }
        self.check_tree_etags(tree).await
    }

    async fn create_snapshot_inner(
        &self,
        name: &str,
        options: SnapshotOptions,
    ) -> Result<SnapshotInfo> {
        options.check()?;
        validate_name(name)?;
        self.validate_snapshot_header().await?;
        let LoadedCatalog {
            mut catalog,
            extensions,
            etag,
        } = self.read_snapshot_catalog().await?;
        if catalog.snapshots.iter().any(|s| s.name == name) {
            return Err(Error::Exists);
        }
        if catalog.snapshots.len() >= MAX_SNAPSHOTS {
            return Err(Error::TooLarge);
        }
        let inventory = self.gc_inventory(options.max_objects).await?;
        let tree = self.reachable(&inventory).await?;
        let info = SnapshotInfo {
            id: crypto::random_uuid()?,
            name: name.into(),
            created: Timestamp::now(),
            root: self.root,
            inodes: tree.inodes.len() as u64,
            logical_bytes: tree.logical_bytes,
            extensions: vec![],
        };
        let target = self.snapshot_volume(&info);
        let ids = tree.inodes.keys().map(|id| (*id, *id)).collect();
        self.copy_snapshot_tree(&target, &tree, &ids).await?;
        // Validate the private tree and its data dependencies before publication.
        let after = self.gc_inventory(options.max_objects).await?;
        let copied = target.reachable(&after).await?;
        if copied.inodes.len() as u64 != info.inodes || copied.logical_bytes != info.logical_bytes {
            return Err(Error::Invalid);
        }
        self.check_tree_etags(&tree).await?;
        catalog.snapshots.push(info.clone());
        catalog.snapshots.sort_by(|a, b| a.name.cmp(&b.name));
        self.publish_snapshot_catalog(&catalog, &extensions, Some(&etag))
            .await?;
        Ok(info)
    }

    async fn delete_snapshot_inner(&self, id: [u8; 16], options: SnapshotOptions) -> Result<()> {
        options.check()?;
        self.validate_snapshot_header().await?;
        let LoadedCatalog {
            mut catalog,
            extensions,
            etag,
        } = self.read_snapshot_catalog().await?;
        let index = catalog
            .snapshots
            .iter()
            .position(|s| s.id == id)
            .ok_or(Error::Missing)?;
        catalog.snapshots.remove(index);
        self.publish_snapshot_catalog(&catalog, &extensions, Some(&etag))
            .await
    }

    /// Restore the complete saved tree under one new directory, with fresh inode
    /// IDs/keys and private index pages. Preserve saved metadata and hard links.
    async fn restore_snapshot_inner(
        &self,
        id: [u8; 16],
        parent: [u8; 16],
        name: &str,
        options: SnapshotOptions,
    ) -> Result<Loaded> {
        options.check()?;
        super::namespace::validate_name(name)?;
        if self.lookup(parent, name).await?.is_some() {
            return Err(Error::Exists);
        }
        let snapshot = self.open_snapshot(id).await?;
        let inventory = self.gc_inventory(options.max_objects).await?;
        let tree = snapshot.volume.reachable(&inventory).await?;
        if tree.inodes.len() as u64 != snapshot.info.inodes
            || tree.logical_bytes != snapshot.info.logical_bytes
        {
            return Err(Error::Invalid);
        }
        let ids: BTreeMap<_, _> = tree
            .inodes
            .keys()
            .map(|id| Ok((*id, crypto::random_uuid()?)))
            .collect::<Result<_>>()?;
        snapshot
            .volume
            .copy_snapshot_tree(self, &tree, &ids)
            .await?;
        if !self.list_snapshots().await?.contains(&snapshot.info) {
            return Err(Error::Conflict);
        }
        let root = ids[&snapshot.info.root];
        let loaded = self.load(root).await?;
        self.edit_entry(
            parent,
            name,
            None,
            Some(Entry {
                name: name.into(),
                id: root,
                kind: inode::DIRECTORY,
            }),
        )
        .await?;
        Ok(loaded)
    }
}

impl Volume {
    pub async fn create_snapshot(
        &self,
        name: &str,
        options: SnapshotOptions,
    ) -> Result<SnapshotInfo> {
        self.transaction_once(|v| async move { v.create_snapshot_inner(name, options).await })
            .await
    }
}

impl Volume {
    pub async fn delete_snapshot(&self, id: [u8; 16], options: SnapshotOptions) -> Result<()> {
        self.transaction_once(|v| async move { v.delete_snapshot_inner(id, options).await })
            .await
    }
}

impl Volume {
    pub async fn restore_snapshot(
        &self,
        id: [u8; 16],
        parent: [u8; 16],
        name: &str,
        options: SnapshotOptions,
    ) -> Result<Loaded> {
        self.transaction_once(|v| async move {
            v.restore_snapshot_inner(id, parent, name, options).await
        })
        .await
    }
}
