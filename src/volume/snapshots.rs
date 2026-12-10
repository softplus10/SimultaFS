//! Online immutable-root snapshots; subtree restore remains offline.
use super::{
    Error, FileSession, Loaded, Result, Volume,
    gc::{Inventory, Reachable},
};
use crate::{
    crypto::{self, SecretKey, encryption, kdf},
    format::{
        directory::Entry,
        header::{Extension, Header, MAX_SIZE, ProtectedConfig},
        inode::{self, InodeContent},
        metadata::Timestamp,
        snapshot::{Catalog, CatalogObject, MAX_SNAPSHOTS, SnapshotInfo, validate_name},
    },
    storage::{
        ObjectStore,
        namespace::{NamespaceStore, TransactionLimit},
        s3::PutResult,
    },
};
use std::{collections::BTreeMap, path::Path, sync::Arc};
use zeroize::Zeroizing;

#[derive(Clone, Copy, Debug)]
pub struct SnapshotOptions {
    /// Required for subtree restore only. Capture/delete are online.
    /// Assert ALL mounts, mappings, uploaders, GC and other administrators are stopped.
    pub offline: bool,
    /// Inventory limit for subtree restore; capture/delete perform no inventory.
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

/// Read-only view of the metadata committed when it was pinned. Later
/// commits stay invisible, so readers see one consistent tree.
pub struct CommittedView {
    volume: Arc<Volume>,
}
impl CommittedView {
    pub fn root(&self) -> [u8; 16] {
        self.volume.root
    }
    pub async fn load(&self, id: [u8; 16]) -> Result<Loaded> {
        self.volume.load(id).await
    }
    pub async fn lookup(&self, parent: [u8; 16], name: &str) -> Result<Option<Entry>> {
        self.volume.lookup(parent, name).await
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

struct RestorePlan {
    snapshot: SnapshotView,
    tree: Reachable,
    ids: BTreeMap<[u8; 16], [u8; 16]>,
}

#[derive(Clone, Copy)]
enum RestoreDestination<'a> {
    Subtree { parent: [u8; 16], name: &'a str },
    LiveRoot,
}

fn restore_batch_limit(error: &Error) -> bool {
    matches!(error, Error::NoMemory)
        || matches!(error, Error::Other(e) if e.downcast_ref::<TransactionLimit>().is_some())
}

impl Volume {
    pub(super) async fn check_rollback_epoch(&self) -> Result<()> {
        if self.load(self.root).await?.body.rollback_epoch()? != self.rollback_epoch {
            return Err(std::io::Error::from_raw_os_error(libc::ESTALE).into());
        }
        Ok(())
    }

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
        let namespace = self
            .store
            .namespace_store()
            .expect("namespace-backed volume");
        let mut volume =
            self.view(namespace.frozen_with_pin(info.tree.clone(), self.store.reader_pin()));
        volume.root = info.root;
        Arc::new(volume)
    }

    /// Reuse the one physical inventory across all roots; only metadata differs.
    pub(super) async fn snapshot_inventory(
        &self,
        info: &SnapshotInfo,
        physical: &Inventory,
        max: usize,
    ) -> Result<Inventory> {
        let packs = format!("{}packs/", self.data_prefix);
        let header = format!("{}header", self.prefix);
        let mut inventory: Inventory = physical
            .iter()
            .filter(|(key, _)| key.starts_with(&packs) || **key == header)
            .map(|(key, object)| (key.clone(), object.clone()))
            .collect();
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        for object in namespace
            .tree_inventory(
                &info.tree,
                &self.prefix,
                max.saturating_sub(inventory.len()),
            )
            .await?
        {
            if inventory.len() >= max {
                return Err(Error::TooLarge);
            }
            inventory.insert(object.key.clone(), object);
        }
        Ok(inventory)
    }

    pub async fn list_snapshots(&self) -> Result<Vec<SnapshotInfo>> {
        self.transaction(|v| async move {
            v.validate_snapshot_header().await?;
            Ok(v.read_snapshot_catalog().await?.catalog.snapshots)
        })
        .await
    }
    /// Pin the currently committed namespace tree without publishing a snapshot.
    pub async fn pin_committed(&self) -> Result<CommittedView> {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let volume = Arc::new(self.view(namespace.read_view().await?));
        volume.load(volume.root).await?;
        Ok(CommittedView { volume })
    }
    pub async fn open_snapshot(&self, id: [u8; 16]) -> Result<SnapshotView> {
        self.read_transaction(|view| async move {
            let info = view
                .read_snapshot_catalog()
                .await?
                .catalog
                .snapshots
                .into_iter()
                .find(|s| s.id == id)
                .ok_or(Error::Missing)?;
            let volume = view.snapshot_volume(&info);
            volume.load(info.root).await?;
            Ok(SnapshotView { info, volume })
        })
        .await
    }

    async fn check_tree_etags(&self, tree: &Reachable) -> Result<()> {
        for (key, etag) in &tree.etags {
            if self.store.head_etag(key).await? != *etag {
                return Err(Error::Conflict);
            }
        }
        Ok(())
    }

    async fn copy_snapshot_inode(
        &self,
        target: &Volume,
        tree: &Reachable,
        ids: &BTreeMap<[u8; 16], [u8; 16]>,
        id: [u8; 16],
        kind: u8,
    ) -> Result<()> {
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
        // The snapshot root's epoch identifies a live volume, not a directory
        // copied beneath a new parent.
        body.extensions
            .retain(|e| e.kind != inode::ROLLBACK_EPOCH || !e.required);
        let mut loaded = Loaded {
            body,
            object_extensions: source.object_extensions,
            key: Arc::new(SecretKey::generate()?),
            suite: source.suite,
            etag: String::new(),
            index: None,
            _memory: memory,
            _pin: self.store.reader_pin(),
            _reader: None,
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
        Ok(())
    }

    async fn create_snapshot_inner(
        &self,
        name: &str,
        options: SnapshotOptions,
    ) -> Result<SnapshotInfo> {
        let _ = options;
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
        let info = SnapshotInfo {
            id: crypto::random_uuid()?,
            name: name.into(),
            created: Timestamp::now(),
            root: self.root,
            tree: self.store.capture_tree().ok_or(Error::Invalid)?,
            generation: self.store.capture_generation().ok_or(Error::Invalid)?,
            extensions: vec![],
        };
        catalog.snapshots.push(info.clone());
        catalog.snapshots.sort_by(|a, b| a.name.cmp(&b.name));
        self.publish_snapshot_catalog(&catalog, &extensions, Some(&etag))
            .await?;
        Ok(info)
    }

    async fn delete_snapshot_inner(&self, id: [u8; 16], options: SnapshotOptions) -> Result<()> {
        let _ = options;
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
        let removed = catalog.snapshots.remove(index);
        self.store.retire_snapshot_tree(removed.tree)?;
        self.publish_snapshot_catalog(&catalog, &extensions, Some(&etag))
            .await
    }

    async fn plan_restore(
        &self,
        id: [u8; 16],
        destination: RestoreDestination<'_>,
        options: SnapshotOptions,
    ) -> Result<RestorePlan> {
        // Offline restore must fail after any concurrent namespace commit.
        self.store.require_unchanged_root();
        let new_root = match destination {
            RestoreDestination::Subtree { parent, name } => {
                super::namespace::validate_name(name)?;
                if self.lookup(parent, name).await?.is_some() {
                    return Err(Error::Exists);
                }
                self.allocate_inode(&parent)?
            }
            RestoreDestination::LiveRoot => {
                self.check_rollback_epoch().await?;
                self.root
            }
        };
        let snapshot = self.open_snapshot(id).await?;
        let physical = self.gc_inventory(options.max_objects).await?;
        let inventory = self
            .snapshot_inventory(&snapshot.info, &physical, options.max_objects)
            .await?;
        let tree = snapshot.volume.reachable(&inventory).await?;
        let mut ids = BTreeMap::from([(snapshot.info.root, new_root)]);
        let mut queue = std::collections::VecDeque::from([snapshot.info.root]);
        while let Some(old_parent) = queue.pop_front() {
            let loaded = snapshot.volume.load(old_parent).await?;
            let new_parent = ids[&old_parent];
            for entry in snapshot.volume.directory(&loaded).await?.entries {
                if let std::collections::btree_map::Entry::Vacant(slot) = ids.entry(entry.id) {
                    slot.insert(self.allocate_inode(&new_parent)?);
                    if entry.kind == inode::DIRECTORY {
                        queue.push_back(entry.id);
                    }
                }
            }
        }
        if ids.len() != tree.inodes.len() {
            return Err(Error::Invalid);
        }
        Ok(RestorePlan {
            snapshot,
            tree,
            ids,
        })
    }

    async fn publish_restored(
        &self,
        plan: &RestorePlan,
        destination: RestoreDestination<'_>,
    ) -> Result<Loaded> {
        if !self.list_snapshots().await?.contains(&plan.snapshot.info) {
            return Err(Error::Conflict);
        }
        let root = plan.ids[&plan.snapshot.info.root];
        let (parent, name) = match destination {
            RestoreDestination::Subtree { parent, name } => (parent, name),
            RestoreDestination::LiveRoot => return self.replace_live_root(plan).await,
        };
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

    async fn replace_live_root(&self, plan: &RestorePlan) -> Result<Loaded> {
        let saved = plan.snapshot.load(plan.snapshot.info.root).await?;
        let live = self.load_writable(self.root).await?;
        let mut directory = plan.snapshot.volume.directory(&saved).await?;
        for entry in &mut directory.entries {
            entry.id = *plan.ids.get(&entry.id).ok_or(Error::Conflict)?;
        }
        let mut body = saved.body;
        body.id = self.root;
        body.generation = live.body.generation.checked_add(1).ok_or(Error::TooLarge)?;
        body.content = self.build_directory(&live, &directory).await?;
        body.extensions.retain(|e| e.kind != inode::ROLLBACK_EPOCH);
        body.extensions.push(Extension {
            kind: inode::ROLLBACK_EPOCH,
            required: true,
            value: crypto::random_uuid()?.to_vec(),
        });
        body.extensions.sort_by_key(|e| e.kind);
        let target = Loaded {
            object_extensions: saved.object_extensions,
            ..live
        };
        let etag = self.publish(&target, &body, Some(&target.etag)).await?;
        Ok(Loaded {
            body,
            etag,
            ..target
        })
    }

    async fn restore_snapshot_batches(
        &self,
        namespace: &NamespaceStore,
        id: [u8; 16],
        destination: RestoreDestination<'_>,
        options: SnapshotOptions,
    ) -> Result<Loaded> {
        let mut transaction = namespace.begin().await?;
        let plan = self
            .view(transaction.clone())
            .plan_restore(id, destination, options)
            .await?;
        let source = &plan.snapshot.volume;
        let rollback = matches!(destination, RestoreDestination::LiveRoot);
        let mut remaining = plan.tree.inodes.iter().peekable();
        loop {
            let target = self.view(transaction.clone());
            let mut progress = false;
            while let Some(&(&inode, &kind)) = remaining.peek() {
                if rollback && inode == plan.snapshot.info.root {
                    remaining.next();
                    continue;
                }
                let point = transaction.savepoint();
                let copied = source
                    .copy_snapshot_inode(&target, &plan.tree, &plan.ids, inode, kind)
                    .await;
                match copied {
                    Ok(()) => {
                        remaining.next();
                        progress = true;
                    }
                    Err(e) if progress && restore_batch_limit(&e) => {
                        transaction.restore(point);
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
            let mut attached = None;
            if remaining.peek().is_none() {
                source.check_tree_etags(&plan.tree).await?;
                let point = transaction.savepoint();
                match target.publish_restored(&plan, destination).await {
                    Ok(loaded) => attached = Some(loaded),
                    Err(e) if progress && restore_batch_limit(&e) => transaction.restore(point),
                    Err(e) => return Err(e),
                }
            }
            if rollback && attached.is_some() {
                transaction.fence_readers()?;
            }
            // Only the final edit connects the restored tree to the live root.
            let next_generation = transaction
                .generation()
                .checked_add(1)
                .ok_or(Error::TooLarge)?;
            if !namespace.commit(&transaction).await? {
                return Err(Error::Conflict);
            }
            if let Some(loaded) = attached {
                return Ok(loaded);
            }
            transaction = namespace.begin().await?;
            if transaction.generation() != next_generation {
                return Err(Error::Conflict);
            }
            transaction.require_unchanged_root();
        }
    }
}

impl Volume {
    pub async fn create_snapshot(
        &self,
        name: &str,
        options: SnapshotOptions,
    ) -> Result<SnapshotInfo> {
        self.transaction(|v| async move { v.create_snapshot_inner(name, options).await })
            .await
    }
}

impl Volume {
    pub async fn delete_snapshot(&self, id: [u8; 16], options: SnapshotOptions) -> Result<()> {
        self.transaction(|v| async move { v.delete_snapshot_inner(id, options).await })
            .await
    }
}

impl Volume {
    /// Restore the saved tree under a new directory. Large restores stage
    /// complete inodes in bounded transactions before linking the final tree.
    pub async fn restore_snapshot(
        &self,
        id: [u8; 16],
        parent: [u8; 16],
        name: &str,
        options: SnapshotOptions,
    ) -> Result<Loaded> {
        let destination = RestoreDestination::Subtree { parent, name };
        self.restore_snapshot_at(id, destination, options).await
    }

    /// Restore a saved tree as the live volume. Exclusive offline maintenance
    /// is required. Subsequent callers must reopen the volume.
    pub async fn rollback_snapshot(&self, id: [u8; 16], options: SnapshotOptions) -> Result<()> {
        if self.store.is_transaction_view() || self.persistent_writeback_enabled() {
            return Err(Error::Invalid);
        }
        self.restore_snapshot_at(id, RestoreDestination::LiveRoot, options)
            .await
            .map(|_| ())
    }

    async fn restore_snapshot_at(
        &self,
        id: [u8; 16],
        destination: RestoreDestination<'_>,
        options: SnapshotOptions,
    ) -> Result<Loaded> {
        options.check()?;
        if self.store.is_transaction_view() {
            let plan = self.plan_restore(id, destination, options).await?;
            let source = &plan.snapshot.volume;
            for (&inode, &kind) in &plan.tree.inodes {
                source
                    .copy_snapshot_inode(self, &plan.tree, &plan.ids, inode, kind)
                    .await?;
            }
            source.check_tree_etags(&plan.tree).await?;
            return self.publish_restored(&plan, destination).await;
        }
        let namespace = self
            .store
            .namespace_store()
            .ok_or(Error::Invalid)?
            .with_empty_caches();
        let result = self
            .restore_snapshot_batches(&namespace, id, destination, options)
            .await;
        if let Err(e) = namespace.release_idle_reader_fence().await {
            log::debug!("administrative reader cleanup deferred: {e}");
        }
        result
    }
}
