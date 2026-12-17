//! Offline reachability scan and sweep. Never repairs namespace state.
use super::file_index::scan::Reference;
use super::{Error, Loaded, Piece, Result, Volume, snapshots::LoadedCatalog};
use crate::{
    crypto::{encryption, kdf},
    format::{
        header::{Header, ProtectedConfig},
        inode,
    },
    storage::sweep_spool::SweepSpool,
};
use crate::{
    format::gc::Identity,
    storage::namespace::{Census, Rebuild},
};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Copy)]
pub struct GcOptions {
    pub delete: bool,
    /// Bound inventory/mark memory; exceeding the limit aborts before deletion.
    pub max_objects: usize,
}
impl Default for GcOptions {
    fn default() -> Self {
        Self {
            delete: false,
            max_objects: crate::format::gc::DEFAULT_MAX_OBJECTS as usize,
        }
    }
}
#[derive(Debug, Default)]
pub struct GcReport {
    pub listed_objects: usize,
    pub listed_bytes: u128,
    pub live_inodes: usize,
    pub snapshots: usize,
    pub snapshot_inodes: usize,
    pub live_objects: usize,
    pub live_bytes: u128,
    /// Regular-file logical bytes, counting hard-linked inodes once.
    pub logical_file_bytes: u128,
    pub ignored_objects: usize,
    pub unreferenced_objects: usize,
    pub unreferenced_bytes: u128,
    pub deleted_objects: usize,
    /// Retired physical namespace pages/revisions reclaimed only by offline sweep.
    pub namespace_versions_deleted: usize,
    pub deleted_bytes: u128,
}
mod inventory;
pub(super) use inventory::Inventory;
pub(super) struct Reachable {
    links: BTreeMap<[u8; 16], u32>,
    pub inodes: BTreeMap<[u8; 16], u8>,
    pub etags: BTreeMap<String, String>,
    pub logical_bytes: u128,
}

fn add(total: &mut u128, value: u64) -> Result<()> {
    *total = total
        .checked_add(u128::from(value))
        .ok_or(Error::TooLarge)?;
    Ok(())
}
fn owned_key(prefix: &str, key: &str) -> bool {
    key.strip_prefix(prefix).is_some_and(|name| {
        if name.starts_with("shared-packs/") || name.starts_with("gc/releases/") {
            return true;
        }
        if crate::crypto::naming::route_hmac(name).is_some() {
            return true;
        }
        if name == "snapshots/catalog" {
            return true;
        }
        if let Some(rest) = name.strip_prefix("snapshots/") {
            return rest.split_once('/').is_some_and(|(id, metadata)| {
                id.len() == 32
                    && metadata.len() == 64
                    && id
                        .bytes()
                        .chain(metadata.bytes())
                        .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            });
        }
        let (value, len) = match name.strip_prefix("packs/") {
            Some(id) => (id, 32),
            None => (name, 64),
        };
        value.len() == len
            && value
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    })
}

impl Volume {
    pub(super) async fn gc_inventory(&self, max: usize) -> Result<Inventory> {
        if max == 0 {
            return Err(Error::Invalid);
        }
        let mut inventory = Inventory::new(max)?;
        self.store
            .scan_inventory(&self.prefix, max, &mut |object| {
                inventory.push(object)?;
                Ok(())
            })
            .await?;
        Ok(inventory)
    }
    pub(super) async fn reachable_with_records(
        &self,
        inventory: &Inventory,
        inspect: &mut impl FnMut(&Loaded, &Piece) -> Result<()>,
    ) -> Result<Reachable> {
        let mut links = BTreeMap::new();
        let mut seen = BTreeMap::from([(self.root, inode::DIRECTORY)]);
        let mut todo = vec![(self.root, inode::DIRECTORY)];
        let mut etags = BTreeMap::new();
        let mut logical_bytes = 0;
        while let Some((id, kind)) = todo.pop() {
            let name = self.inode_name(&id)?;
            inventory.mark(&name)?;
            let loaded = self.load(id).await?;
            if loaded.body.kind != kind || loaded.body.deleted {
                return Err(Error::Invalid);
            }
            if inventory.get(&name)?.ok_or(Error::Invalid)?.etag != loaded.etag {
                return Err(Error::Conflict);
            }
            links.insert(id, loaded.body.nlink);
            etags.insert(name, loaded.etag.clone());
            match kind {
                inode::DIRECTORY => {
                    let (directory, pages) = self.directory_pages(&loaded).await?;
                    for page in pages {
                        inventory.mark(&page)?;
                    }
                    for entry in directory.entries {
                        if let Some(previous) = seen.get(&entry.id) {
                            if *previous != entry.kind || entry.kind == inode::DIRECTORY {
                                return Err(Error::Invalid);
                            }
                        } else {
                            // Deduplicate before queueing: many hard-link names
                            // must not create an unbounded traversal queue.
                            if seen.len() >= inventory.len() {
                                return Err(Error::Invalid);
                            }
                            seen.insert(entry.id, entry.kind);
                            todo.push((entry.id, entry.kind));
                        }
                    }
                }
                inode::FILE => {
                    add(&mut logical_bytes, loaded.body.size()?)?;
                    let mut previous_pack = None;
                    self.scan_file(&loaded, |reference| {
                        match reference {
                            Reference::Page(key) => inventory.mark(&key)?,
                            Reference::Piece(piece) => {
                                let size = match previous_pack {
                                    Some((id, size)) if id == piece.object => size,
                                    _ => {
                                        let name = self.data_name(&piece.object);
                                        inventory.mark(&name)?;
                                        inventory.mark_if_present(
                                            &self.shared_pack_name(&piece.object),
                                        )?;
                                        let size =
                                            inventory.get(&name)?.ok_or(Error::Invalid)?.size;
                                        previous_pack = Some((piece.object, size));
                                        size
                                    }
                                };
                                let end = piece.record_offset
                                    + u64::from(piece.chunk_len)
                                    + encryption::nonce_size(&loaded.suite)? as u64
                                    + encryption::TAG_SIZE as u64;
                                if end > size || size > crate::format::data_chunk::MAX_PACK_BYTES {
                                    return Err(Error::Invalid);
                                }
                                inspect(&loaded, piece)?;
                            }
                        }
                        Ok(())
                    })
                    .await?;
                }
                inode::SYMLINK => {} // Do not follow pathname targets.
                _ => return Err(Error::Invalid),
            }
        }
        Ok(Reachable {
            links,
            inodes: seen,
            etags,
            logical_bytes,
        })
    }
    pub(super) async fn read_inventory_catalog(
        &self,
        inventory: &Inventory,
    ) -> Result<LoadedCatalog> {
        let header_key = format!("{}header", self.prefix);
        let stored = self
            .store
            .get(&header_key, crate::format::header::MAX_SIZE)
            .await?
            .ok_or(Error::Missing)?;
        let header = Header::decode(&stored.bytes)?;
        if header.filesystem_id != self.fs_id {
            return Err(Error::Conflict);
        }
        // Authenticate current root/naming against this Volume's master key.
        let key = kdf::derive(&self.master, &self.fs_id, kdf::Purpose::Header)?;
        let plain = encryption::open(&header.protected, &key, &header.protected_aad()?)?;
        let config = ProtectedConfig::decode(&plain)?;
        if config.root_inode != self.root || config.naming != self.names {
            return Err(Error::Conflict);
        }
        if inventory
            .get(&header_key)?
            .is_none_or(|o| o.etag != stored.etag)
        {
            return Err(Error::Conflict);
        }
        let catalog = self.read_snapshot_catalog().await?;
        if inventory
            .get(&self.snapshot_catalog_name())?
            .is_none_or(|o| o.etag != catalog.etag)
        {
            return Err(Error::Conflict);
        }
        Ok(catalog)
    }
    /// All clients, including unlinked open files/mappings and upload workers,
    /// MUST be stopped for the entire scan/sweep. ETags detect some violations,
    /// but cannot turn this protocol into an online collector.
    async fn collect_garbage_inner(
        &self,
        options: GcOptions,
        rebuild: Option<&Rebuild>,
    ) -> Result<GcReport> {
        let inventory = self.gc_inventory(options.max_objects).await?;
        let catalog = self.read_inventory_catalog(&inventory).await?.catalog;
        let tree = self
            .reachable_with_records(&inventory, &mut |inode, piece| {
                if let Some(db) = rebuild {
                    db.own(piece.object, &piece.lifetime, inode.body.id)?;
                }
                Ok(())
            })
            .await?;
        if let Some(db) = rebuild {
            for (&id, &refs) in &tree.links {
                db.live(Identity::Inode(id), refs)?;
            }
        }
        inventory.mark(&format!("{}header", self.prefix))?;
        let mut report = GcReport {
            listed_objects: inventory.len(),
            live_inodes: tree.inodes.len(),
            logical_file_bytes: tree.logical_bytes,
            ..Default::default()
        };
        drop(tree);
        inventory.mark(&self.snapshot_catalog_name())?;
        for info in &catalog.snapshots {
            let view = self.snapshot_volume(info);
            let saved_inventory = self
                .snapshot_inventory(info, &inventory, options.max_objects)
                .await?;
            let tree = view
                .reachable_with_records(&saved_inventory, &mut |_, p| {
                    inventory.mark(&self.data_name(&p.object))?;
                    inventory.mark_if_present(&self.shared_pack_name(&p.object))?;
                    if let Some(db) = rebuild {
                        db.pin(Identity::Pack(p.object), info)?;
                    }
                    Ok(())
                })
                .await?;
            if let Some(db) = rebuild {
                for &id in tree.inodes.keys() {
                    db.pin(Identity::Inode(id), info)?;
                }
            }
            report.snapshots += 1;
            report.snapshot_inodes += tree.inodes.len();
        }
        let mut candidates = options.delete.then(SweepSpool::new).transpose()?;
        inventory.visit(|object, live| {
            let name = &object.key;
            add(&mut report.listed_bytes, object.size)?;
            if live {
                report.live_objects += 1;
                add(&mut report.live_bytes, object.size)?;
            } else if owned_key(&self.prefix, name)
                || self
                    .store
                    .namespace_store()
                    .is_some_and(|n| n.pack_id(name).is_some())
            {
                report.unreferenced_objects += 1;
                add(&mut report.unreferenced_bytes, object.size)?;
                if let Some(spool) = &mut candidates {
                    spool.push(&object)?;
                }
            } else {
                report.ignored_objects += 1;
            }
            Ok(())
        })?;
        let candidates = candidates.map(SweepSpool::finish).transpose()?;
        // Re-list before any DELETE, comparing the complete ordered inventories.
        inventory.verify(&self.gc_inventory(options.max_objects).await?)?;
        if let Some(mut candidates) = candidates {
            let mut jobs = tokio::task::JoinSet::new();
            while let Some((key, etag)) = candidates.next()? {
                let store = self.store.clone();
                let object = inventory.get(&key)?.ok_or(Error::Invalid)?;
                jobs.spawn(async move {
                    store.delete_checked(&key, &etag).await
                        .map_err(|e| Error::Other(format!("GC delete failed for {}: {e}; earlier deletions may have completed", object.key).into()))?;
                    Ok::<_, Error>(object.size)
                });
                if jobs.len() >= self.writer.parallelism {
                    add(&mut report.deleted_bytes, jobs.join_next().await.unwrap()??)?;
                    report.deleted_objects += 1;
                }
            }
            while let Some(result) = jobs.join_next().await {
                add(&mut report.deleted_bytes, result??)?;
                report.deleted_objects += 1;
            }
        }
        Ok(report)
    }
}

impl Volume {
    // Exclusive GC can reconstruct the complete checkpoint even when old
    // history is corrupt. Keep snapshot-only bytes as zero references with
    // conservative intervals so online snapshot deletion can retire them.
    async fn rebuild_gc_indexes(&self, db: &Rebuild, limit: usize) -> Result<()> {
        let ns = self.store.namespace_store().ok_or(Error::Invalid)?;
        let (root, etag) = ns.gc_root().await?;
        let tree = root.tree.as_ref().ok_or(Error::Invalid)?;
        let view = self.view(ns.frozen(tree.clone()));
        ns.mark_rebuild_tree(tree, db, limit, None).await?;
        for snapshot in view.read_snapshot_catalog().await?.catalog.snapshots {
            ns.mark_rebuild_tree(&snapshot.tree, db, limit, Some(&snapshot))
                .await?;
        }
        db.check_pins(limit)?;
        let mut cursor = vec![];
        loop {
            let batch = db.batch(&mut cursor)?;
            if batch.is_empty() {
                break;
            }
            for row in batch {
                let retirement = if let Identity::Pack(id) = &row.id
                    && row.refs == 0
                {
                    let (pack, _) = view.read_shared_pack(id).await?.ok_or(Error::Invalid)?;
                    if !pack.inodes.is_empty() || pack.retirement.is_none() {
                        return Err(Error::Invalid);
                    }
                    pack.retirement
                } else {
                    None
                };
                db.stage(row, root.generation, retirement)?;
            }
        }
        ns.reset_checkpoint(root, etag, Census::Disk(db)).await?;
        Ok(())
    }

    async fn repair_pack_owners(&self, db: &Rebuild) -> Result<()> {
        let mut cursor = vec![];
        loop {
            let batch = db.batch(&mut cursor)?;
            if batch.is_empty() {
                break;
            }
            let mut group = vec![];
            let mut pinned = BTreeSet::new();
            for row in batch {
                let Identity::Pack(id) = row.id else { continue };
                if row.refs == 0 {
                    pinned.insert(id);
                } else {
                    group.push((id, row.stamp.ok_or(Error::Invalid)?));
                }
            }
            self.retain_snapshot_pack_deaths(&pinned).await?;
            if group.is_empty() {
                continue;
            }
            let group = &group;
            self.transaction(|view| async move {
                for (id, stamp) in group {
                    let old = view.read_shared_pack(id).await?;
                    let refs = db.owners(*id)?;
                    if old.is_none() && refs.as_slice() == [stamp.owner] {
                        continue;
                    }
                    let pack = crate::format::gc::SharedPack {
                        birth: stamp.birth,
                        sealed: false,
                        retirement: None,
                        inodes: refs,
                    };
                    view.write_shared_pack(id, &pack, old.as_ref().map(|(_, e)| e.as_str()))
                        .await?;
                }
                Ok(())
            })
            .await?;
        }
        Ok(())
    }

    pub async fn collect_garbage(&self, options: GcOptions) -> Result<GcReport> {
        if options.delete {
            let preflight = Rebuild::new()?;
            let db = &preflight;
            self.transaction_once(|v| async move {
                v.collect_garbage_inner(
                    GcOptions {
                        delete: false,
                        ..options
                    },
                    Some(db),
                )
                .await
            })
            .await?;
            self.repair_pack_owners(db).await?;
        }
        let rebuild = options.delete.then(Rebuild::new).transpose()?;
        let db = rebuild.as_ref();
        let mut report = self
            .transaction_once(|v| async move { v.collect_garbage_inner(options, db).await })
            .await?;
        if let Some(db) = rebuild
            && let Some(namespace) = self.store.namespace_store()
        {
            self.rebuild_gc_indexes(&db, options.max_objects).await?;
            drop(db);
            let namespace = namespace.with_empty_caches();
            let transaction = namespace.begin().await?;
            let view = self.view(transaction.clone());
            let roots: Vec<_> = view
                .read_snapshot_catalog()
                .await?
                .catalog
                .snapshots
                .into_iter()
                .map(|info| info.tree)
                .collect();
            let guard = view.store.root_etag().ok_or(Error::Invalid)?;
            report.namespace_versions_deleted = namespace
                .sweep_versions(&roots, Some(&guard), options.max_objects)
                .await?;
        }
        Ok(report)
    }
}
