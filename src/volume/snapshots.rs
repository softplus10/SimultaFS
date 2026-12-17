//! Online immutable-root snapshots and directory restore.
use super::{
    Error, FileSession, Loaded, Result, Volume,
    gc::{Inventory, Reachable},
    packs::{self, RecordSnapshot},
    resources::record_buffer_bytes,
};
use crate::{
    crypto::{self, SecretKey, encryption, kdf},
    format::{
        data_chunk::{MAX_CHUNK_PLAINTEXT, MAX_PACK_RECORDS},
        directory::Entry,
        header::{Extension, Header, MAX_SIZE, ProtectedConfig},
        inode::{self, InodeBody, InodeContent},
        metadata::Timestamp,
        snapshot::{Catalog, CatalogObject, MAX_SNAPSHOTS, SnapshotInfo, validate_name},
    },
    storage::{
        namespace::{NamespaceStore, TransactionLimit},
        s3::PutResult,
    },
};
use std::{collections::BTreeMap, path::Path, sync::Arc};
use zeroize::Zeroizing;

#[derive(Clone, Copy, Debug)]
pub struct SnapshotOptions {
    /// Retained for compatibility. All snapshot operations support online use.
    pub offline: bool,
    /// Inventory limit for subtree restore; capture/delete perform no inventory.
    pub max_objects: usize,
}
impl Default for SnapshotOptions {
    fn default() -> Self {
        Self {
            offline: false,
            max_objects: crate::format::gc::DEFAULT_MAX_OBJECTS as usize,
        }
    }
}
impl SnapshotOptions {
    fn check(self) -> Result<()> {
        if self.max_objects == 0 {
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

/// Read-only view of a committed tree. Later commits stay invisible, and
/// objects reclaimed by online GC yield ESTALE.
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

fn restore_batch_limit(error: &Error) -> bool {
    matches!(error, Error::NoMemory)
        || matches!(error, Error::Other(e) if e.downcast_ref::<TransactionLimit>().is_some())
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
        let namespace = self
            .store
            .namespace_store()
            .expect("namespace-backed volume");
        let mut volume = self.view(namespace.frozen(info.tree.clone()));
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
        let mut inventory = Inventory::new(max)?;
        physical.visit(|object, _| {
            if object.key.starts_with(&packs) || object.key == header {
                inventory.push(object)?
            }
            Ok(())
        })?;
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        namespace
            .tree_inventory(
                &info.tree,
                &self.prefix,
                max.saturating_sub(inventory.len()),
                &mut |object| {
                    inventory.push(object)?;
                    Ok(())
                },
            )
            .await?;
        Ok(inventory)
    }

    pub async fn list_snapshots(&self) -> Result<Vec<SnapshotInfo>> {
        self.transaction(|v| async move {
            v.validate_snapshot_header().await?;
            Ok(v.read_snapshot_catalog().await?.catalog.snapshots)
        })
        .await
    }
    /// Open a view of the currently committed tree without publishing a snapshot.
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

    /// A snapshot can still read an expired pack, but its live RC cannot rise
    /// from zero. Keep live packs shared and copy only the retired records.
    async fn restore_file_body(&self, target: &Volume, loaded: &Loaded) -> Result<InodeBody> {
        let mut body = loaded.body.clone();
        let InodeContent::Chunks(chunks) = &mut body.content else {
            return Ok(body);
        };
        let mut groups = BTreeMap::new();
        for (i, piece) in chunks.extents.iter().enumerate() {
            groups.entry(piece.object).or_insert_with(Vec::new).push(i);
        }
        // A saved record may exceed the restoring client's local chunk target.
        // Reuse the ordinary upload, reservation and encryption path with an
        // isolated queue so a restore never flushes a foreground writer.
        let mut writer = target.view(target.store.clone());
        writer.packs = Arc::default();
        writer.writer.chunk_size = MAX_CHUNK_PLAINTEXT;
        writer.writer.pack_size = MAX_CHUNK_PLAINTEXT;
        let writer = Arc::new(writer);
        let mut owner = None;
        for (id, indices) in groups {
            let stamp = &chunks.extents[indices[0]].lifetime;
            let live = match target.read_shared_pack(&id).await? {
                Some((row, _)) => {
                    // A deferred release can leave a stale owner in the sharing
                    // row. Require an actual, transaction-validated live edge.
                    let mut found = false;
                    for inode in row.inodes {
                        if owner.as_ref().is_none_or(|(o, _, _)| *o != inode) {
                            owner = Some(target.pack_baseline(inode).await?);
                        }
                        if owner.as_ref().unwrap().2.get(&id) == Some(stamp) {
                            found = true;
                            break;
                        }
                    }
                    found
                }
                None => target.pack_owner_live(&id, stamp, &mut owner).await?,
            };
            if live {
                continue;
            }
            // Multiple clipped slices can name the same authenticated record.
            // Reseal it once and retain every slice's logical and chunk offsets.
            let mut offsets = BTreeMap::new();
            for i in indices {
                offsets
                    .entry(chunks.extents[i].record_offset)
                    .or_insert_with(Vec::new)
                    .push(i);
            }
            let records: Vec<_> = offsets.into_values().collect();
            // A saved pack can be larger than the restore buffer. Preserve record
            // boundaries and split the copies at the isolated writer's byte limit.
            let mut remaining = records.as_slice();
            while !remaining.is_empty() {
                let mut total = 0;
                let n = remaining
                    .iter()
                    .take(MAX_PACK_RECORDS)
                    .take_while(|slices| {
                        total += chunks.extents[slices[0]].chunk_len as usize;
                        total <= writer.writer.pack_size
                    })
                    .count();
                if n == 0 {
                    return Err(Error::Invalid);
                }
                let (group, rest) = remaining.split_at(n);
                remaining = rest;
                let mut snapshots = Vec::with_capacity(group.len());
                for slices in group {
                    let piece = &chunks.extents[slices[0]];
                    let memory = target
                        .resources
                        .work_memory(record_buffer_bytes(piece.chunk_len))?;
                    snapshots.push(RecordSnapshot {
                        offset: piece.offset,
                        bytes: self.read_data_record(piece, &loaded.suite).await?,
                        memory,
                        journal_receipt: None,
                    });
                }
                let (copies, receipt) = writer.packs.submit(&writer, loaded, snapshots)?;
                writer.packs.flush_pending(&writer);
                packs::completed(receipt).await?;
                for (slices, copy) in group.iter().zip(copies) {
                    for &index in slices {
                        let piece = &mut chunks.extents[index];
                        piece.object = copy.object;
                        piece.record_offset = copy.record_offset;
                        piece.data = copy.data.clone();
                        piece.lifetime = copy.lifetime.clone();
                    }
                }
            }
        }
        Ok(body)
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
        let mut loaded = Loaded {
            body,
            object_extensions: source.object_extensions,
            key: Arc::new(SecretKey::generate()?),
            suite: source.suite,
            etag: String::new(),
            index: None,
            _memory: memory,
            _reader: None,
        };
        if let Some(directory) = &mut directory {
            for entry in &mut directory.entries {
                entry.id = *ids.get(&entry.id).ok_or(Error::Conflict)?;
            }
            loaded.body.content = target.build_directory(&loaded, directory).await?;
            target.publish(&loaded, &loaded.body, None).await?;
        } else if kind == inode::FILE {
            let body = self.restore_file_body(target, &loaded).await?;
            target.publish_file_expected(&loaded, body, None).await?;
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
        self.store.retire_snapshot_tree(removed.generation)?;
        self.publish_snapshot_catalog(&catalog, &extensions, Some(&etag))
            .await
    }

    async fn plan_restore(
        &self,
        id: [u8; 16],
        parent: [u8; 16],
        name: &str,
        options: SnapshotOptions,
    ) -> Result<RestorePlan> {
        super::namespace::validate_name(name)?;
        if self.lookup(parent, name).await?.is_some() {
            return Err(Error::Exists);
        }
        let snapshot = self.open_snapshot(id).await?;
        let physical = self.gc_inventory(options.max_objects).await?;
        let inventory = self
            .snapshot_inventory(&snapshot.info, &physical, options.max_objects)
            .await?;
        let tree = snapshot
            .volume
            .reachable_with_records(&inventory, &mut |_, _| Ok(()))
            .await?;
        let mut ids = BTreeMap::from([(snapshot.info.root, self.allocate_inode(&parent)?)]);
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

    async fn attach_restored(
        &self,
        plan: &RestorePlan,
        parent: [u8; 16],
        name: &str,
    ) -> Result<Loaded> {
        self.validate_snapshot_header().await?;
        if self.lookup(parent, name).await?.is_some() {
            return Err(Error::Exists);
        }
        let root = plan.ids[&plan.snapshot.info.root];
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

    async fn restore_snapshot_batches(
        &self,
        namespace: &NamespaceStore,
        id: [u8; 16],
        parent: [u8; 16],
        name: &str,
        options: SnapshotOptions,
    ) -> Result<Loaded> {
        // Inventory marks its transaction as a full scan. Keep it out of the
        // write batches so unrelated commits can rebase on their read sets.
        let plan = self
            .view(namespace.with_empty_caches().begin().await?)
            .plan_restore(id, parent, name, options)
            .await?;
        let source = &plan.snapshot.volume;
        let mut remaining = plan.tree.inodes.iter().peekable();
        let mut conflicts = 0;
        let mut source_checked = false;
        loop {
            let transaction = namespace.begin().await?;
            let target = self.view(transaction.clone());
            // Include the exact snapshot in every batch's CAS read set. A
            // replacement under the same name cannot authorize publication.
            if !target
                .read_snapshot_catalog()
                .await?
                .catalog
                .snapshots
                .contains(&plan.snapshot.info)
            {
                return Err(Error::Conflict);
            }
            let checkpoint = remaining.clone();
            let mut progress = false;
            while let Some(&(&inode, &kind)) = remaining.peek() {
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
                // The saved tree is immutable. Retries revalidate its catalog
                // entry without repeating a full walk of the source.
                if !source_checked {
                    source.check_tree_etags(&plan.tree).await?;
                    source_checked = true;
                }
                let point = transaction.savepoint();
                match target.attach_restored(&plan, parent, name).await {
                    Ok(loaded) => attached = Some(loaded),
                    Err(e) if progress && restore_batch_limit(&e) => transaction.restore(point),
                    Err(e) => return Err(e),
                }
            }
            // The only path to the detached subtree is the final directory
            // edit. All earlier commits create inode/index/share records only.
            if !namespace.commit(&transaction).await? {
                // Only replay the uncommitted batch, keeping all assigned IDs.
                conflicts += 1;
                if conflicts >= super::NAMESPACE_ATTEMPTS {
                    return Err(Error::Conflict);
                }
                remaining = checkpoint;
                super::cas_backoff(conflicts - 1).await;
                continue;
            }
            if let Some(loaded) = attached {
                return Ok(loaded);
            }
            conflicts = 0;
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
        options.check()?;
        if self.store.is_transaction_view() {
            let plan = self.plan_restore(id, parent, name, options).await?;
            let source = &plan.snapshot.volume;
            for (&inode, &kind) in &plan.tree.inodes {
                source
                    .copy_snapshot_inode(self, &plan.tree, &plan.ids, inode, kind)
                    .await?;
            }
            source.check_tree_etags(&plan.tree).await?;
            return self.attach_restored(&plan, parent, name).await;
        }
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        self.restore_snapshot_batches(&namespace, id, parent, name, options)
            .await
    }
}
