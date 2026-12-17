//! Offline reachability scan and sweep. Never repairs namespace state.
use super::file_index::scan::Reference;
use super::{Error, Loaded, Piece, Result, Volume, snapshots::LoadedCatalog};
use crate::{
    crypto::{encryption, kdf},
    format::{
        header::{Header, ProtectedConfig},
        inode,
    },
    storage::s3::ListedObject,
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
            max_objects: 100_000,
        }
    }
}
#[derive(Debug, Default)]
pub struct GcReport {
    pub(super) snapshot_only_packs: BTreeSet<[u8; 16]>,
    pub listed_objects: usize,
    pub listed_bytes: u64,
    pub live_inodes: usize,
    pub snapshots: usize,
    pub snapshot_inodes: usize,
    pub live_objects: usize,
    pub live_bytes: u64,
    /// Regular-file logical bytes, counting hard-linked inodes once.
    pub logical_file_bytes: u64,
    pub ignored_objects: usize,
    pub unreferenced_objects: usize,
    pub unreferenced_bytes: u64,
    pub deleted_objects: usize,
    /// Retired physical namespace pages/revisions reclaimed only by offline sweep.
    pub namespace_versions_deleted: usize,
    snapshot_lifetimes: BTreeMap<crate::format::gc::Identity, (u64, u64, u64)>,
    inode_links: BTreeMap<[u8; 16], u32>,
    pub(super) current_packs:
        BTreeMap<[u8; 16], (crate::format::gc::PackStamp, BTreeSet<[u8; 16]>)>,
    pub deleted_bytes: u64,
}
pub(super) type Inventory = BTreeMap<String, ListedObject>;
pub(super) struct Reachable {
    links: BTreeMap<[u8; 16], u32>,
    pub packs: BTreeMap<[u8; 16], (crate::format::gc::PackStamp, BTreeSet<[u8; 16]>)>,
    pub objects: BTreeSet<String>,
    pub inodes: BTreeMap<[u8; 16], u8>,
    pub etags: BTreeMap<String, String>,
    pub logical_bytes: u64,
}

fn note_snapshot(
    lifetimes: &mut BTreeMap<crate::format::gc::Identity, (u64, u64, u64)>,
    id: crate::format::gc::Identity,
    g: u64,
) {
    let (min, max, count) = lifetimes.entry(id).or_insert((g, g, 0));
    *min = (*min).min(g);
    *max = (*max).max(g);
    *count += 1;
}

fn add(total: &mut u64, value: u64) -> Result<()> {
    *total = total.checked_add(value).ok_or(Error::TooLarge)?;
    Ok(())
}
fn mark(live: &mut BTreeSet<String>, inventory: &Inventory, key: String) -> Result<()> {
    if !inventory.contains_key(&key) {
        return Err(Error::Other(
            format!("GC: referenced object missing from inventory: {key}").into(),
        ));
    }
    live.insert(key);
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
        let mut inventory = BTreeMap::new();
        let mut token = None;
        loop {
            let page = self
                .store
                .list_page_limited(
                    &self.prefix,
                    token.as_deref(),
                    max.saturating_sub(inventory.len()),
                )
                .await?;
            for object in page.objects {
                if inventory.len() >= max {
                    return Err(Error::Other(
                        "GC inventory exceeds --max-objects; nothing deleted".into(),
                    ));
                }
                if inventory.insert(object.key.clone(), object).is_some() {
                    return Err(Error::Other(
                        "GC inventory repeated an object; nothing deleted".into(),
                    ));
                }
            }
            match page.next {
                Some(next) => token = Some(next),
                None => return Ok(inventory),
            }
        }
    }
    pub(super) async fn reachable(&self, inventory: &Inventory) -> Result<Reachable> {
        let mut packs: BTreeMap<[u8; 16], (crate::format::gc::PackStamp, BTreeSet<[u8; 16]>)> =
            BTreeMap::new();
        let mut tree = self
            .reachable_with_records(inventory, &mut |inode, piece| {
                packs
                    .entry(piece.object)
                    .or_insert_with(|| (piece.lifetime.clone(), BTreeSet::new()))
                    .1
                    .insert(inode.body.id);
                Ok(())
            })
            .await?;
        tree.packs = packs;
        Ok(tree)
    }
    pub(super) async fn reachable_with_records(
        &self,
        inventory: &Inventory,
        inspect: &mut impl FnMut(&Loaded, &Piece) -> Result<()>,
    ) -> Result<Reachable> {
        let mut live = BTreeSet::new();
        let mut links = BTreeMap::new();
        let mut seen = BTreeMap::from([(self.root, inode::DIRECTORY)]);
        let mut todo = vec![(self.root, inode::DIRECTORY)];
        let mut etags = BTreeMap::new();
        let mut logical_bytes = 0;
        while let Some((id, kind)) = todo.pop() {
            let name = self.inode_name(&id)?;
            mark(&mut live, inventory, name.clone())?;
            let loaded = self.load(id).await?;
            if loaded.body.kind != kind || loaded.body.deleted {
                return Err(Error::Invalid);
            }
            if inventory[&name].etag != loaded.etag {
                return Err(Error::Conflict);
            }
            links.insert(id, loaded.body.nlink);
            etags.insert(name, loaded.etag.clone());
            match kind {
                inode::DIRECTORY => {
                    let (directory, pages) = self.directory_pages(&loaded).await?;
                    for page in pages {
                        mark(&mut live, inventory, page)?;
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
                    self.scan_file(&loaded, |reference| {
                        match reference {
                            Reference::Page(key) => mark(&mut live, inventory, key)?,
                            Reference::Piece(piece) => {
                                let name = self.data_name(&piece.object);
                                mark(&mut live, inventory, name.clone())?;
                                let shared = self.shared_pack_name(&piece.object);
                                if inventory.contains_key(&shared) {
                                    mark(&mut live, inventory, shared)?;
                                }
                                let end = u64::from(piece.record_offset)
                                    + u64::from(piece.chunk_len)
                                    + encryption::nonce_size(&loaded.suite)? as u64
                                    + encryption::TAG_SIZE as u64;
                                if end > inventory[&name].size
                                    || inventory[&name].size
                                        > crate::format::data_chunk::MAX_PACK_BYTES
                                {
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
            packs: BTreeMap::new(),
            objects: live,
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
            .get(&header_key)
            .is_none_or(|o| o.etag != stored.etag)
        {
            return Err(Error::Conflict);
        }
        let catalog = self.read_snapshot_catalog().await?;
        if inventory
            .get(&self.snapshot_catalog_name())
            .is_none_or(|o| o.etag != catalog.etag)
        {
            return Err(Error::Conflict);
        }
        Ok(catalog)
    }
    /// All clients, including unlinked open files/mappings and upload workers,
    /// MUST be stopped for the entire scan/sweep. ETags detect some violations,
    /// but cannot turn this protocol into an online collector.
    async fn collect_garbage_inner(&self, options: GcOptions) -> Result<GcReport> {
        let inventory = self.gc_inventory(options.max_objects).await?;
        let catalog = self.read_inventory_catalog(&inventory).await?.catalog;
        let tree = self.reachable(&inventory).await?;
        let current_objects = tree.objects.clone();
        let mut live = tree.objects;
        mark(&mut live, &inventory, format!("{}header", self.prefix))?;
        let mut report = GcReport {
            listed_objects: inventory.len(),
            live_inodes: tree.inodes.len(),
            inode_links: tree.links,
            current_packs: tree.packs,
            logical_file_bytes: tree.logical_bytes,
            ..Default::default()
        };
        mark(&mut live, &inventory, self.snapshot_catalog_name())?;
        for info in &catalog.snapshots {
            let view = self.snapshot_volume(info);
            let saved_inventory = self
                .snapshot_inventory(info, &inventory, options.max_objects)
                .await?;
            let tree = view.reachable(&saved_inventory).await?;
            use crate::format::gc::Identity;
            for id in tree
                .inodes
                .keys()
                .copied()
                .map(Identity::Inode)
                .chain(tree.packs.keys().copied().map(Identity::Pack))
            {
                note_snapshot(&mut report.snapshot_lifetimes, id, info.generation);
            }
            for key in &tree.objects {
                if !current_objects.contains(key)
                    && let Some(id) = self
                        .store
                        .namespace_store()
                        .ok_or(Error::Invalid)?
                        .pack_id(key)
                {
                    report.snapshot_only_packs.insert(id);
                }
            }
            for id in &report.snapshot_only_packs {
                let key = self.shared_pack_name(id);
                if inventory.contains_key(&key) {
                    live.insert(key);
                }
            }
            report.snapshots += 1;
            report.snapshot_inodes += tree.inodes.len();
            live.extend(
                tree.objects
                    .into_iter()
                    .filter(|key| key.starts_with(&format!("{}packs/", self.data_prefix))),
            );
        }
        report.live_objects = live.len();
        let mut candidates = Vec::new();
        for (name, object) in &inventory {
            add(&mut report.listed_bytes, object.size)?;
            if live.contains(name) {
                add(&mut report.live_bytes, object.size)?;
            } else if owned_key(&self.prefix, name)
                || self
                    .store
                    .namespace_store()
                    .is_some_and(|n| n.pack_id(name).is_some())
            {
                report.unreferenced_objects += 1;
                add(&mut report.unreferenced_bytes, object.size)?;
                candidates.push(object);
            } else {
                report.ignored_objects += 1;
            }
        }
        // Re-list before any DELETE. Fail closed on observed concurrent changes
        // or incomplete inventories. This is deliberately not an online lock.
        if inventory != self.gc_inventory(options.max_objects).await? {
            return Err(Error::Conflict);
        }
        if options.delete {
            let mut jobs = tokio::task::JoinSet::new();
            for object in candidates {
                let store = self.store.clone();
                let object = object.clone();
                jobs.spawn(async move {
                    store.delete_checked(&object.key, &object.etag).await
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
    async fn rebuild_gc_indexes(&self, report: &GcReport, limit: usize) -> Result<()> {
        use crate::format::gc::{Count, Identity};
        let ns = self.store.namespace_store().ok_or(Error::Invalid)?;
        let (root, etag) = ns.gc_root().await?;
        let mut index = crate::storage::namespace::Checkpoint::default();
        let mut lifetimes = report.snapshot_lifetimes.clone();
        let view = self.view(ns.frozen(root.tree.clone().ok_or(Error::Invalid)?));
        let mut live = BTreeSet::new();
        ns.gc_mark_tree(
            root.tree.as_ref().ok_or(Error::Invalid)?,
            &mut live,
            &mut BTreeMap::new(),
            limit,
            None,
        )
        .await?;
        for snapshot in view.read_snapshot_catalog().await?.catalog.snapshots {
            let mut saved = BTreeSet::new();
            ns.gc_mark_tree(
                &snapshot.tree,
                &mut saved,
                &mut BTreeMap::new(),
                limit,
                None,
            )
            .await?;
            for key in saved {
                note_snapshot(&mut lifetimes, Identity::Metadata(key), snapshot.generation);
            }
            if lifetimes.len() > limit {
                return Err(Error::TooLarge);
            }
        }
        let current = report
            .inode_links
            .iter()
            .map(|(&id, &n)| (Identity::Inode(id), u64::from(n)))
            .chain(
                report
                    .current_packs
                    .iter()
                    .map(|(&id, (_, owners))| (Identity::Pack(id), owners.len() as u64)),
            )
            .chain(live.into_iter().map(|k| (Identity::Metadata(k), 1)));
        for (id, refs) in current {
            let birth = lifetimes.remove(&id).map_or(root.generation, |v| v.0);
            index.counts.insert(
                id,
                Count {
                    birth,
                    refs,
                    ..Default::default()
                },
            );
        }
        for (id, (birth, last, snapshot_rc)) in lifetimes {
            let retirement = if let Identity::Pack(pack) = &id {
                let (row, _) = view.read_shared_pack(pack).await?.ok_or(Error::Invalid)?;
                if !row.inodes.is_empty() || row.retirement.is_none() {
                    return Err(Error::Invalid);
                }
                row.retirement
            } else {
                None
            };
            let death = last
                .checked_add(1)
                .filter(|&d| d <= root.generation)
                .ok_or(Error::Invalid)?;
            index.counts.insert(
                id,
                Count {
                    birth,
                    death: Some(death),
                    snapshot_rc,
                    retirement,
                    ..Default::default()
                },
            );
        }
        ns.reset_checkpoint(root, etag, &index).await?;
        Ok(())
    }

    pub async fn collect_garbage(&self, options: GcOptions) -> Result<GcReport> {
        if options.delete {
            let preflight = self
                .transaction_once(|v| async move {
                    v.collect_garbage_inner(GcOptions {
                        delete: false,
                        ..options
                    })
                    .await
                })
                .await?;
            for group in preflight
                .current_packs
                .iter()
                .collect::<Vec<_>>()
                .chunks(128)
            {
                self.transaction(|view| async move {
                    for (id, (stamp, refs)) in group {
                        let old = view.read_shared_pack(id).await?;
                        if old.is_none() && refs.len() == 1 && refs.contains(&stamp.owner) {
                            continue;
                        }
                        let pack = crate::format::gc::SharedPack {
                            birth: stamp.birth,
                            sealed: false,
                            retirement: None,
                            inodes: refs.iter().copied().collect(),
                        };
                        view.write_shared_pack(id, &pack, old.as_ref().map(|(_, e)| e.as_str()))
                            .await?;
                    }
                    Ok(())
                })
                .await?;
            }
            self.retain_snapshot_pack_deaths(&preflight.snapshot_only_packs)
                .await?;
        }
        let mut report = self
            .transaction_once(|v| async move { v.collect_garbage_inner(options).await })
            .await?;
        if options.delete
            && let Some(namespace) = self.store.namespace_store()
        {
            self.rebuild_gc_indexes(&report, options.max_objects)
                .await?;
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
