//! Online retirement collection. Preparatory uploads are never sweep candidates.
use super::*;
use crate::format::gc::{self, PackStamp, SharedPack};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug)]
pub struct OnlineGcOptions {
    pub delete: bool,
    pub retention: Duration,
    pub max_objects: usize,
}
impl Default for OnlineGcOptions {
    fn default() -> Self {
        Self {
            delete: false,
            retention: Duration::from_secs(86400),
            max_objects: 100_000,
        }
    }
}
#[derive(Default, Debug)]
pub struct OnlineGcReport {
    pub history_records: usize,
    pub retained_roots: usize,
    pub expired_roots: usize,
    pub snapshot_protected_packs: usize,
    pub candidate_metadata: usize,
    pub candidate_packs: usize,
    pub deleted_objects: usize,
    pub unlinked_inodes_pruned: usize,
    pub resumed_deletions: usize,
}
fn now() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| Error::Other(e.into()))?
        .as_secs())
}

impl Volume {
    /// Offline sweep drops historical lifetimes. Re-seed conservative deaths
    /// for packs kept only by snapshots, so a later online snapshot deletion
    /// can reclaim them too. Each bounded group publishes table + death by CAS.
    pub(super) async fn retain_snapshot_pack_deaths(
        &self,
        packs: &BTreeSet<[u8; 16]>,
    ) -> Result<()> {
        let packs: Vec<_> = packs.iter().copied().collect();
        for group in packs.chunks(256) {
            self.transaction(|view| async move {
                for id in group {
                    let retirement = crypto::random_uuid()?;
                    let previous = view.read_shared_pack(id).await?;
                    let etag = previous.as_ref().map(|(_, e)| e.as_str());
                    view.write_shared_pack(
                        id,
                        &SharedPack {
                            birth: 0,
                            sealed: false,
                            retirement: Some(retirement),
                            inodes: vec![],
                        },
                        etag,
                    )
                    .await?;
                    view.store.retire_pack(*id, 0, retirement)?;
                }
                Ok(())
            })
            .await?;
        }
        Ok(())
    }
    pub(super) fn shared_pack_name(&self, id: &[u8; 16]) -> String {
        format!(
            "{}shared-packs/{}",
            self.prefix,
            uuid::Uuid::from_bytes(*id).simple()
        )
    }
    pub(super) async fn read_shared_pack(
        &self,
        id: &[u8; 16],
    ) -> Result<Option<(SharedPack, String)>> {
        let key = self.shared_pack_name(id);
        let Some(object) = self.store.get(&key, gc::MAX_RECORD + 1024).await? else {
            return Ok(None);
        };
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let pack = SharedPack::decode(&namespace.open_gc(&key, &object.bytes)?)?;
        if pack.inodes.len() > gc::MAX_ITEMS
            || pack.inodes.windows(2).any(|p| p[0] >= p[1])
            || (pack.sealed && !pack.inodes.is_empty())
            || (pack.inodes.is_empty() != pack.retirement.is_some())
            || pack.retirement == Some([0; 16])
            || pack.inodes.contains(&[0; 16])
        {
            return Err(Error::Invalid);
        }
        Ok(Some((pack, object.etag)))
    }
    async fn write_shared_pack(
        &self,
        id: &[u8; 16],
        pack: &SharedPack,
        etag: Option<&str>,
    ) -> Result<()> {
        let name = self.shared_pack_name(id);
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let bytes = namespace.seal_gc(&name, &pack.encode()?)?;
        match self.store.put(&name, bytes, etag).await? {
            PutResult::Applied(_) => Ok(()),
            PutResult::Conflict => Err(Error::Conflict),
        }
    }
    async fn inode_packs(&self, loaded: &Loaded) -> Result<BTreeMap<[u8; 16], PackStamp>> {
        let mut loaded = loaded.clone();
        self.hydrate_file(&mut loaded).await?;
        let mut packs = BTreeMap::new();
        for p in pieces(&loaded.body) {
            if p.lifetime.owner == [0; 16] {
                return Err(Error::Invalid);
            }
            if packs
                .insert(p.object, p.lifetime.clone())
                .is_some_and(|old| old != p.lifetime)
            {
                return Err(Error::Invalid);
            }
        }
        Ok(packs)
    }
    /// One read/write per changed *pack*, not per extent. The read set includes
    /// absent sharing records, so first-clone vs last-owner-drop conflicts too.
    pub(super) async fn reconcile_pack_refs(
        &self,
        before: Option<&Loaded>,
        after: &Loaded,
    ) -> Result<()> {
        let old = match before {
            Some(l) => self.inode_packs(l).await?,
            None => BTreeMap::new(),
        };
        let new = self.inode_packs(after).await?;
        self.reconcile_pack_maps(after.body.id, &old, &new).await
    }
    async fn reconcile_pack_maps(
        &self,
        inode: [u8; 16],
        old: &BTreeMap<[u8; 16], PackStamp>,
        new: &BTreeMap<[u8; 16], PackStamp>,
    ) -> Result<()> {
        for (id, stamp) in new.iter().filter(|(id, _)| !old.contains_key(*id)) {
            let previous = self.read_shared_pack(id).await?;
            let (mut pack, etag) = match previous {
                Some((pack, etag)) => (pack, Some(etag)),
                None if stamp.owner == inode => continue, // unshared live pack: no table entry
                None => {
                    // A snapshot restore may revive a pack whose original owner
                    // no longer exists; do not invent a ghost reference.
                    let owner_live = match self.load(stamp.owner).await {
                        Ok(owner) => self.inode_packs(&owner).await?.contains_key(id),
                        Err(Error::Missing) => false,
                        Err(e) => return Err(e),
                    };
                    (
                        SharedPack {
                            birth: stamp.birth,
                            sealed: false,
                            retirement: None,
                            inodes: if owner_live {
                                vec![stamp.owner]
                            } else {
                                vec![]
                            },
                        },
                        None,
                    )
                }
            };
            if pack.sealed {
                return Err(Error::Conflict);
            }
            pack.retirement = None;
            if !pack.inodes.contains(&inode) {
                pack.inodes.push(inode);
                pack.inodes.sort();
            }
            if pack.inodes.len() > gc::MAX_ITEMS {
                return Err(Error::TooLarge);
            }
            self.write_shared_pack(id, &pack, etag.as_deref()).await?;
        }
        for (id, stamp) in old.iter().filter(|(id, _)| !new.contains_key(*id)) {
            let previous = self.read_shared_pack(id).await?;
            let (mut pack, etag) = match previous {
                Some((pack, etag)) => (pack, Some(etag)),
                None if stamp.owner == inode => (
                    SharedPack {
                        birth: stamp.birth,
                        sealed: false,
                        retirement: None,
                        inodes: vec![inode],
                    },
                    None,
                ),
                None => return Err(Error::Invalid),
            };
            if pack.sealed || !pack.inodes.contains(&inode) {
                return Err(Error::Invalid);
            }
            pack.inodes.retain(|id| *id != inode);
            if pack.inodes.is_empty() {
                let retirement = crypto::random_uuid()?;
                pack.retirement = Some(retirement);
                self.store.retire_pack(*id, pack.birth, retirement)?;
            }
            // Keep singleton and empty records: ownership cannot fall back to
            // the original inode after a clone has outlived that original owner.
            self.write_shared_pack(id, &pack, etag.as_deref()).await?;
        }
        Ok(())
    }
    async fn prune_unlinked_online(&self, event: &gc::Unlinked) -> Result<bool> {
        self.transaction(|view| async move {
            let mut loaded = match view.load(event.inode).await {
                Ok(l) => l,
                Err(Error::Missing) => return Ok(false),
                Err(e) => return Err(e),
            };
            if loaded.body.nlink != 0 || loaded.etag != event.revision {
                return Ok(false);
            }
            view.hydrate_file(&mut loaded).await?;
            let packs = view.inode_packs(&loaded).await?;
            view.reconcile_pack_maps(event.inode, &packs, &BTreeMap::new())
                .await?;
            for name in view.index_page_names(&loaded)? {
                view.store.delete(&name).await?;
            }
            view.store
                .delete_checked(&view.inode_name(&event.inode)?, &loaded.etag)
                .await?;
            Ok(true)
        })
        .await
    }
    async fn seal_dead_packs(&self, ids: &BTreeSet<[u8; 16]>) -> Result<bool> {
        let ids: Vec<_> = ids.iter().copied().collect();
        let mut all_dead = true;
        for group in ids.chunks(256) {
            all_dead &= self
                .transaction(|view| async move {
                    let mut all = true;
                    for id in group {
                        let Some((mut pack, etag)) = view.read_shared_pack(id).await? else {
                            return Err(Error::Invalid);
                        };
                        if !pack.inodes.is_empty() {
                            all = false;
                            continue;
                        }
                        if !pack.sealed {
                            pack.sealed = true;
                            view.write_shared_pack(id, &pack, Some(&etag)).await?;
                        }
                    }
                    Ok(all)
                })
                .await?;
        }
        Ok(all_dead)
    }

    /// Collect only committed retirements. Failed/unpublished uploads require an
    /// exclusive offline orphan sweep; an age threshold cannot make those safe.
    pub async fn collect_garbage_online(&self, options: OnlineGcOptions) -> Result<OnlineGcReport> {
        if options.max_objects == 0 || options.retention.subsec_nanos() != 0 {
            return Err(Error::Invalid);
        }
        if self.store.is_transaction_view() || self.local_namespace_enabled() {
            return Err(Error::Invalid);
        }
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let resumed = if options.delete {
            namespace.gc_resume(options.max_objects).await?
        } else {
            0
        };
        let mut pruned_total = 0;
        // On a conflict all plans remain non-destructive until a matching root
        // CAS installs their persistent deletion manifest and generation fence.
        for _ in 0..16 {
            namespace.renew_reader_fence().await?;
            let transaction = namespace.begin().await?;
            let view = self.view(transaction.clone());
            let (root, _) = namespace.gc_root().await?;
            if transaction.capture_generation() != Some(root.generation)
                || transaction.capture_tree() != root.tree
            {
                continue;
            }
            if root.gc.pending.is_some() {
                if !options.delete {
                    return Err(Error::Other(
                        "GC has an unfinished deletion manifest; rerun with --delete".into(),
                    ));
                }
                namespace.gc_resume(options.max_objects).await?;
                continue;
            }
            let history = namespace.gc_history(&root, options.max_objects).await?;
            let now = now()?;
            let floor = root
                .gc
                .clients
                .iter()
                .filter(|c| c.expires.saturating_add(gc::CLOCK_MARGIN) >= now)
                .map(|c| c.generation)
                .min()
                .unwrap_or(root.generation);
            let catalog = view.read_snapshot_catalog().await?;
            let mut catalog_versions = BTreeSet::from([catalog.etag]);
            let snapshots = catalog.catalog.snapshots;
            let mut protected_snapshots: BTreeMap<_, _> =
                snapshots.iter().cloned().map(|s| (s.id, s)).collect();
            let mut report = OnlineGcReport {
                history_records: history.len(),
                resumed_deletions: resumed,
                unlinked_inodes_pruned: pruned_total,
                ..Default::default()
            };
            let mut retained = Vec::new();
            let mut live = BTreeSet::new();
            let mut visited = BTreeMap::new();
            if let Some(tree) = &root.tree {
                namespace
                    .gc_mark_tree(tree, &mut live, &mut visited, options.max_objects)
                    .await?;
            }
            for snapshot in &snapshots {
                namespace
                    .gc_mark_tree(&snapshot.tree, &mut live, &mut visited, options.max_objects)
                    .await?;
            }
            // A reader of a deleted snapshot pins its opening catalog, not the
            // historical snapshot generation. Mark those catalogs before
            // considering any expired pack intervals.
            for (_, record) in &history {
                let expired = record
                    .retired_at
                    .saturating_add(options.retention.as_secs())
                    <= now
                    && record.generation < floor;
                if !expired && let Some(tree) = &record.tree {
                    let old = self
                        .view(namespace.frozen_with_pin(tree.clone(), transaction.reader_pin()));
                    let revision = old.store.head_etag(&old.snapshot_catalog_name()).await?;
                    if !catalog_versions.insert(revision) {
                        continue;
                    }
                    for snapshot in old.read_snapshot_catalog().await?.catalog.snapshots {
                        if let Some(existing) = protected_snapshots.get(&snapshot.id) {
                            if existing.tree != snapshot.tree
                                || existing.generation != snapshot.generation
                                || existing.root != snapshot.root
                            {
                                return Err(Error::Invalid);
                            }
                            continue;
                        }
                        namespace
                            .gc_mark_tree(
                                &snapshot.tree,
                                &mut live,
                                &mut visited,
                                options.max_objects,
                            )
                            .await?;
                        if protected_snapshots.len() >= options.max_objects {
                            return Err(Error::TooLarge);
                        }
                        protected_snapshots.insert(snapshot.id, snapshot);
                    }
                }
            }
            let protected_generations: BTreeSet<_> =
                protected_snapshots.values().map(|s| s.generation).collect();
            let mut retired = BTreeSet::new();
            let mut old_pages = BTreeMap::new();
            let mut packs = BTreeSet::new();
            let mut prune = Vec::new();
            for (_, record) in &history {
                let mut keep = record.clone();
                keep.previous = None;
                let expired = record
                    .retired_at
                    .saturating_add(options.retention.as_secs())
                    <= now
                    && record.generation < floor;
                if !expired {
                    if let Some(tree) = &record.tree {
                        namespace
                            .gc_mark_tree(tree, &mut live, &mut visited, options.max_objects)
                            .await?;
                        report.retained_roots += 1;
                    }
                } else {
                    for tree in &record.retired_snapshots {
                        namespace
                            .gc_mark_tree(tree, &mut retired, &mut old_pages, options.max_objects)
                            .await?;
                    }
                    keep.retired_snapshots.clear();
                    if let Some(tree) = &record.tree {
                        namespace
                            .gc_mark_tree(tree, &mut retired, &mut old_pages, options.max_objects)
                            .await?;
                        report.expired_roots += 1;
                    }
                    keep.tree = None;
                    keep.deaths.clear();
                    for death in &record.deaths {
                        let shared = view
                            .read_shared_pack(&death.pack)
                            .await?
                            .ok_or(Error::Invalid)?
                            .0;
                        if shared.retirement != Some(death.retirement) {
                            continue;
                        }
                        let snapshot = death.birth <= record.generation
                            && protected_generations
                                .range(death.birth..=record.generation)
                                .next()
                                .is_some();
                        if snapshot {
                            report.snapshot_protected_packs += 1;
                            keep.deaths.push(death.clone());
                        } else {
                            // The table is checked again by a CAS before sealing.
                            if shared.inodes.is_empty() {
                                packs.insert(death.pack);
                            }
                            // Revived packs acquire a new death record later.
                        }
                    }
                    prune.extend(record.unlinked.iter().cloned());
                    keep.unlinked.clear();
                }
                if keep.tree.is_some()
                    || !keep.deaths.is_empty()
                    || !keep.unlinked.is_empty()
                    || !keep.retired_snapshots.is_empty()
                {
                    retained.push(keep);
                }
            }
            let mut keys: BTreeSet<_> = retired.difference(&live).cloned().collect();
            report.candidate_metadata = keys.len();
            report.candidate_packs = packs.len();
            if !options.delete {
                return Ok(report);
            }
            if retained.len() == history.len()
                && report.expired_roots == 0
                && packs.is_empty()
                && prune.is_empty()
            {
                return Ok(report);
            }
            // Inode pruning and pack sealing are ordinary OCC transactions. A
            // competing relink/clone wins or loses at the same root CAS.
            drop(view);
            drop(transaction);
            let mut changed = false;
            for event in &prune {
                if self.prune_unlinked_online(event).await? {
                    pruned_total += 1;
                    changed = true;
                }
            }
            if !self.seal_dead_packs(&packs).await? {
                changed = true;
            }
            let (fresh, fresh_etag) = namespace.gc_root().await?;
            if changed
                || fresh.generation != root.generation
                || fresh.tree != root.tree
                || fresh.gc.history != root.gc.history
                || fresh.gc.pending != root.gc.pending
                || fresh.gc.floor != root.gc.floor
            {
                continue;
            }
            keys.extend(packs.iter().map(|id| self.data_name(id)));
            keys.extend(history.iter().map(|(r, _)| namespace.gc_key("history", r)));
            if keys.len() > options.max_objects {
                return Err(Error::TooLarge);
            }
            // A second collector must not advance the floor behind an active
            // client. Only generations strictly older than every pin expire.
            let new_floor = root.gc.floor.max(
                history
                    .iter()
                    .filter(|(_, r)| {
                        r.retired_at.saturating_add(options.retention.as_secs()) <= now
                            && r.generation < floor
                    })
                    .map(|(_, r)| r.generation.saturating_add(1))
                    .max()
                    .unwrap_or(root.gc.floor),
            );
            if namespace
                .gc_install(&fresh, &fresh_etag, &retained, &keys, new_floor)
                .await?
            {
                report.deleted_objects = namespace.gc_resume(options.max_objects).await?;
                return Ok(report);
            }
        }
        Err(Error::Other(
            "online GC planning conflicted repeatedly; no unrecorded deletion was issued".into(),
        ))
    }
}
