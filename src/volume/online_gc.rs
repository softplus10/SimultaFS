//! Online retirement collection. Preparatory uploads are never sweep candidates.
use super::*;
use crate::format::gc::{self, PackStamp, SharedPack};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
type PackBaseline = ([u8; 16], Option<String>, BTreeMap<[u8; 16], PackStamp>);

#[derive(Clone, Copy, Debug)]
pub(super) struct OnlineGcOptions {
    pub delete: bool,
    pub retention: Duration,
    pub max_objects: usize,
}
#[cfg(test)]
impl Default for OnlineGcOptions {
    fn default() -> Self {
        Self {
            delete: false,
            retention: Duration::from_secs(GcPolicy::DEFAULT.retention_seconds),
            max_objects: GcPolicy::DEFAULT.max_objects as usize,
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
pub(super) fn now() -> Result<u64> {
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
    pub(super) async fn write_shared_pack(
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
        Ok(self.file_gc_summary(loaded, false).await?.0)
    }
    pub(super) async fn create_release_job(
        &self,
        inode: [u8; 16],
        packs: Vec<([u8; 16], PackStamp)>,
        keys: Vec<String>,
    ) -> Result<Option<crate::format::namespace::Reference>> {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let mut next = None;
        let pages = packs.len().div_ceil(128).max(keys.len().div_ceil(128));
        for i in (0..pages).rev() {
            let job = gc::ReleaseJob {
                inode,
                next,
                packs: packs.iter().skip(i * 128).take(128).cloned().collect(),
                keys: keys.iter().skip(i * 128).take(128).cloned().collect(),
            };
            next = Some(namespace.put_gc("releases", job.encode()?).await?);
        }
        Ok(next)
    }
    async fn process_release_job(
        &self,
        head: &crate::format::namespace::Reference,
        budget: &mut usize,
    ) -> Result<(bool, BTreeSet<String>)> {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let progress = format!(
            "{}gc/releases/{}",
            self.prefix,
            uuid::Uuid::from_bytes(head.id).simple()
        );
        let mut baseline: Option<PackBaseline> = None;
        let mut conflicts = 0;
        loop {
            let saved = self.store.get(&progress, 4096).await?;
            let cursor: Option<crate::format::namespace::Reference> = match &saved {
                Some(o) => crate::format::codec::unframe(
                    b"SMTFSGCP",
                    1,
                    4096,
                    &namespace.open_gc(&progress, &o.bytes)?,
                )?,
                None => Some(head.clone()),
            };
            let Some(cursor) = cursor else {
                let mut keys = BTreeSet::new();
                let mut next = Some(head.clone());
                while let Some(r) = next {
                    if !keys.insert(namespace.gc_key("releases", &r)) || keys.len() > 100_000 {
                        return Err(Error::Invalid);
                    }
                    next = gc::ReleaseJob::decode(&namespace.get_gc("releases", &r).await?)?.next;
                }
                return Ok((true, keys));
            };
            if *budget == 0 {
                return Ok((false, BTreeSet::new()));
            }
            let page = gc::ReleaseJob::decode(&namespace.get_gc("releases", &cursor).await?)?;
            if baseline.as_ref().is_none_or(|(id, _, _)| *id != page.inode) {
                let current = match self.load(page.inode).await {
                    Ok(l) => Some(l),
                    Err(Error::Missing) => None,
                    Err(e) => return Err(e),
                };
                let live = match &current {
                    Some(l) => self.inode_packs(l).await?,
                    None => BTreeMap::new(),
                };
                baseline = Some((page.inode, current.map(|l| l.etag), live));
            }
            let (_, expected_inode, live) = baseline.as_ref().unwrap();
            let old: BTreeMap<_, _> = page
                .packs
                .iter()
                .filter(|(id, _)| !live.contains_key(id))
                .cloned()
                .collect();
            let next_bytes = namespace.seal_gc(
                &progress,
                &crate::format::codec::frame(b"SMTFSGCP", 1, 4096, &page.next)?,
            )?;
            let result = self
                .transaction(|view| {
                    let old = &old;
                    let page = &page;
                    let saved = &saved;
                    let progress = &progress;
                    let next_bytes = &next_bytes;
                    let expected_inode = expected_inode.as_deref();
                    async move {
                        let name = view.inode_name(&page.inode)?;
                        let actual = match view.store.head_etag(&name).await {
                            Ok(e) => Some(e),
                            Err(e)
                                if e.downcast_ref::<std::io::Error>()
                                    .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
                            {
                                None
                            }
                            Err(_) => match view.load(page.inode).await {
                                Ok(l) => Some(l.etag),
                                Err(Error::Missing) => None,
                                Err(e) => return Err(e),
                            },
                        };
                        if actual.as_deref() != expected_inode {
                            return Err(Error::Conflict);
                        }
                        let current = view.store.get(progress, 4096).await?;
                        if current.as_ref().map(|o| &o.etag) != saved.as_ref().map(|o| &o.etag) {
                            return Err(Error::Conflict);
                        }
                        view.reconcile_pack_maps(page.inode, old, &BTreeMap::new(), None)
                            .await?;
                        for key in &page.keys {
                            if !key.starts_with(&view.prefix)
                                || key[view.prefix.len()..].contains('/')
                            {
                                return Err(Error::Invalid);
                            }
                            view.store.delete(key).await?;
                        }
                        match view
                            .store
                            .put(
                                progress,
                                next_bytes.clone(),
                                current.as_ref().map(|o| o.etag.as_str()),
                            )
                            .await?
                        {
                            PutResult::Applied(_) => Ok(()),
                            PutResult::Conflict => Err(Error::Conflict),
                        }
                    }
                })
                .await;
            match result {
                Ok(()) => *budget -= 1,
                Err(Error::Conflict) => {
                    conflicts += 1;
                    if conflicts >= 4 {
                        return Ok((false, BTreeSet::new()));
                    }
                    baseline = None;
                    tokio::task::yield_now().await;
                }
                Err(e) => return Err(e),
            }
        }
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
        let removed: Vec<_> = old
            .iter()
            .filter(|(id, _)| !new.contains_key(*id))
            .map(|(id, s)| (*id, s.clone()))
            .collect();
        let release = if removed.len() > 128 {
            self.create_release_job(after.body.id, removed, vec![])
                .await?
        } else {
            None
        };
        self.reconcile_pack_maps(after.body.id, &old, &new, release.as_ref())
            .await
    }
    pub(super) async fn reconcile_pack_maps(
        &self,
        inode: [u8; 16],
        old: &BTreeMap<[u8; 16], PackStamp>,
        new: &BTreeMap<[u8; 16], PackStamp>,
        release: Option<&crate::format::namespace::Reference>,
    ) -> Result<()> {
        for (id, stamp) in new.iter().filter(|(id, _)| !old.contains_key(*id)) {
            if stamp.owner == inode {
                let key = self.shared_pack_name(id);
                // A newly published owned UUID cannot be cloned before the inode
                // CAS exposes it. Every previous last release leaves a tombstone;
                // an old source also holds a reader pin. Only an absent owned
                // row can omit its negative read; the inode ETag still conflicts
                // with other owner publications. Existing rows use normal OCC.
                if let Some(probe) = self.store.index_reader(std::slice::from_ref(&key))
                    && probe.get(&key, gc::MAX_RECORD + 1024).await?.is_none()
                {
                    continue;
                }
            }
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
        if let Some(job) = release {
            self.store.retire_pack_refs(job.clone())?;
            return Ok(());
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
            if !pack.inodes.contains(&inode) {
                continue;
            }
            if pack.sealed {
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
        let loaded = match self.load(event.inode).await {
            Ok(l) => l,
            Err(Error::Missing) => return Ok(false),
            Err(e) => return Err(e),
        };
        if loaded.body.nlink != 0 || loaded.etag != event.revision {
            return Ok(false);
        }
        let (packs, keys) = self.file_gc_summary(&loaded, true).await?;
        let deferred = packs.len() + keys.len() > 128;
        let job = if deferred {
            self.create_release_job(
                event.inode,
                packs.iter().map(|(id, s)| (*id, s.clone())).collect(),
                keys.clone(),
            )
            .await?
        } else {
            None
        };
        self.transaction(|view| {
            let packs = &packs;
            let keys = &keys;
            let job = &job;
            async move {
                let current = match view.load(event.inode).await {
                    Ok(l) => l,
                    Err(Error::Missing) => return Ok(false),
                    Err(e) => return Err(e),
                };
                if current.etag != event.revision || current.body.nlink != 0 {
                    return Ok(false);
                }
                if let Some(job) = job {
                    view.store.retire_pack_refs(job.clone())?;
                } else {
                    view.reconcile_pack_maps(event.inode, packs, &BTreeMap::new(), None)
                        .await?;
                    for key in keys {
                        view.store.delete(key).await?;
                    }
                }
                view.store
                    .delete_checked(&view.inode_name(&event.inode)?, &current.etag)
                    .await?;
                Ok(true)
            }
        })
        .await
    }
    async fn seal_dead_packs(
        &self,
        ids: &BTreeMap<[u8; 16], [u8; 16]>,
    ) -> Result<BTreeSet<[u8; 16]>> {
        let ids: Vec<_> = ids.iter().collect();
        let mut sealed = BTreeSet::new();
        for group in ids.chunks(128) {
            let result = self
                .transaction(|view| async move {
                    let mut batch = Vec::new();
                    for (id, retirement) in group {
                        let Some((mut pack, etag)) = view.read_shared_pack(id).await? else {
                            continue;
                        };
                        // A captured death cannot claim a revived or later lifetime.
                        if !pack.inodes.is_empty() || pack.retirement.as_ref() != Some(*retirement)
                        {
                            continue;
                        }
                        if !pack.sealed {
                            pack.sealed = true;
                            view.write_shared_pack(id, &pack, Some(&etag)).await?;
                        }
                        batch.push(**id);
                    }
                    Ok(batch)
                })
                .await?;
            sealed.extend(result);
        }
        Ok(sealed)
    }
    /// Collect only committed retirements. Failed/unpublished uploads require an
    /// exclusive offline orphan sweep; an age threshold cannot make those safe.
    pub async fn collect_garbage_online(&self, delete: bool) -> Result<OnlineGcReport> {
        let policy = self.gc_policy();
        self.collect_garbage_online_with_options(OnlineGcOptions {
            delete,
            retention: Duration::from_secs(policy.retention_seconds),
            max_objects: policy.max_objects as usize,
        })
        .await
    }
    pub(super) async fn collect_garbage_online_with_options(
        &self,
        options: OnlineGcOptions,
    ) -> Result<OnlineGcReport> {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let _activity = namespace.gc_activity().await?;
        let result = self.collect_online_inner(options).await;
        if let Err(e) = namespace.release_gc_worker().await {
            log::debug!("GC worker cleanup deferred: {e}");
        }
        if let Some(namespace) = self.store.namespace_store() {
            // Release even on an error; an independent mount's live pins prevent release.
            if let Err(e) = namespace.release_idle_reader_fence().await {
                log::debug!("GC reader cleanup deferred: {e}");
            }
        }
        result
    }
    async fn collect_online_inner(&self, options: OnlineGcOptions) -> Result<OnlineGcReport> {
        if options.max_objects == 0 || options.retention.subsec_nanos() != 0 {
            return Err(Error::Invalid);
        }
        if self.store.is_transaction_view() || self.local_namespace_enabled() {
            return Err(Error::Invalid);
        }
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let mut resumed = if options.delete {
            namespace.gc_resume(options.max_objects).await?
        } else {
            0
        };
        let mut pruned_total = 0;
        let mut deleted_total = 0;
        // On a conflict all plans remain non-destructive until a matching root
        // CAS installs their persistent deletion manifest and generation fence.
        for _ in 0..16 {
            let transaction = namespace.begin().await?;
            let root = if options.delete {
                namespace.gc_begin().await?
            } else {
                namespace.gc_root().await?.0
            };
            let view = self.view(namespace.frozen_with_pin(
                root.tree.clone().ok_or(Error::Invalid)?,
                transaction.reader_pin(),
            ));
            if root.gc.pending.is_some() {
                if !options.delete {
                    return Err(Error::Other(
                        "GC has an unfinished deletion manifest; rerun with --delete".into(),
                    ));
                }
                resumed += namespace.gc_resume(options.max_objects).await?;
                continue;
            }
            let history = namespace.gc_history(&root, options.max_objects).await?;
            let now = now()?;
            let pins = namespace.gc_pins(&root, options.max_objects).await?;
            let expired_pins = pins.expired;
            let mut pinned_trees = BTreeMap::new();
            for (_, record) in &history {
                if let Some(tree) = &record.tree
                    && let Some(pinned) = pins.trees.get(&record.generation)
                {
                    if pinned.as_ref() != Some(tree) {
                        return Err(Error::Invalid);
                    }
                    pinned_trees.insert(record.generation, tree.clone());
                }
            }
            // Expire a generation prefix, never timestamp-selected holes. Clock
            // skew cannot leave an older death behind a collected later lifetime.
            let mut expired_before = 0;
            for (_, record) in history.iter().rev() {
                if record
                    .retired_at
                    .saturating_add(options.retention.as_secs())
                    > now
                {
                    break;
                }
                expired_before = record.generation.saturating_add(1);
            }
            let catalog = view.read_snapshot_catalog().await?;
            let mut catalog_versions = BTreeSet::from([catalog.etag]);
            let snapshots = catalog.catalog.snapshots;
            let mut protected_snapshots: BTreeMap<_, _> =
                snapshots.iter().cloned().map(|s| (s.id, s)).collect();
            let mut report = OnlineGcReport {
                history_records: history.len(),
                resumed_deletions: resumed,
                deleted_objects: deleted_total,
                unlinked_inodes_pruned: pruned_total,
                ..Default::default()
            };
            let mut retained = Vec::new();
            let mut live = BTreeSet::new();
            let mut visited = BTreeMap::new();
            if let Some(tree) = &root.tree {
                namespace
                    .gc_mark_tree(tree, &mut live, &mut visited, options.max_objects, None)
                    .await?;
            }
            for snapshot in &snapshots {
                namespace
                    .gc_mark_tree(
                        &snapshot.tree,
                        &mut live,
                        &mut visited,
                        options.max_objects,
                        None,
                    )
                    .await?;
            }
            let mut pinned_packs = BTreeSet::new();
            let mut pinned_inodes = BTreeMap::new();
            let mut inode_revisions = BTreeSet::new();
            // A snapshot view pins the catalog through which it was opened.
            // Historical roots retained by time still protect their catalogs.
            let mut catalogs = Vec::new();
            for (&generation, tree) in &pinned_trees {
                namespace
                    .gc_mark_tree(tree, &mut live, &mut visited, options.max_objects, None)
                    .await?;
                let old =
                    self.view(namespace.frozen_with_pin(tree.clone(), transaction.reader_pin()));
                let route_prefix = format!("{}~inode:", self.prefix);
                for entry in namespace
                    .tree_inventory(tree, &route_prefix, options.max_objects)
                    .await?
                {
                    let route = entry.key.strip_prefix(&self.prefix).ok_or(Error::Invalid)?;
                    crate::crypto::naming::route_hmac(route).ok_or(Error::Invalid)?;
                    let (id, _) = route
                        .strip_prefix("~inode:")
                        .and_then(|route| route.split_once(':'))
                        .ok_or(Error::Invalid)?;
                    let id = *uuid::Uuid::parse_str(id)
                        .map_err(|_| Error::Invalid)?
                        .as_bytes();
                    pinned_inodes.entry(id).or_insert(generation);
                    if !inode_revisions.insert((id, entry.etag)) {
                        continue;
                    }
                    let loaded = old.load(id).await?;
                    pinned_packs.extend(old.file_gc_summary(&loaded, false).await?.0.into_keys());
                    if inode_revisions.len() > options.max_objects
                        || pinned_packs.len() > options.max_objects
                    {
                        return Err(Error::TooLarge);
                    }
                }
                catalogs.push(tree);
            }
            for (_, record) in &history {
                if record.generation >= expired_before
                    && let Some(tree) = &record.tree
                {
                    catalogs.push(tree);
                }
            }
            for tree in catalogs {
                let old =
                    self.view(namespace.frozen_with_pin(tree.clone(), transaction.reader_pin()));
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
                            None,
                        )
                        .await?;
                    if protected_snapshots.len() >= options.max_objects {
                        return Err(Error::TooLarge);
                    }
                    protected_snapshots.insert(snapshot.id, snapshot);
                }
            }
            let protected_snapshot_trees: BTreeSet<_> = protected_snapshots
                .values()
                .map(|snapshot| snapshot.tree.id)
                .collect();
            let protected_generations: BTreeSet<_> =
                protected_snapshots.values().map(|s| s.generation).collect();
            let mut job_budget = 64;
            let mut job_keys = BTreeSet::new();
            let mut retired = BTreeSet::new();
            let mut old_pages = BTreeMap::new();
            let mut packs = BTreeMap::new();
            let mut prune = Vec::new();
            for (_, record) in &history {
                let mut keep = record.clone();
                keep.previous = None;
                if options.delete {
                    keep.releases.clear();
                    for job in &record.releases {
                        let (done, keys) = self.process_release_job(job, &mut job_budget).await?;
                        job_keys.extend(keys);
                        if !done {
                            keep.releases.push(job.clone());
                        }
                    }
                }
                let expired = record.generation < expired_before;
                if !expired {
                    if let Some(tree) = &record.tree {
                        namespace
                            .gc_mark_tree(tree, &mut live, &mut visited, options.max_objects, None)
                            .await?;
                        report.retained_roots += 1;
                    }
                } else {
                    keep.retired_snapshots.clear();
                    for tree in &record.retired_snapshots {
                        if protected_snapshot_trees.contains(&tree.id) {
                            keep.retired_snapshots.push(tree.clone());
                            continue;
                        }
                        namespace
                            .gc_mark_tree(
                                tree,
                                &mut retired,
                                &mut old_pages,
                                options.max_objects,
                                Some(&visited),
                            )
                            .await?;
                    }
                    if pinned_trees.contains_key(&record.generation) {
                        report.retained_roots += usize::from(record.tree.is_some());
                    } else if let Some(tree) = &record.tree {
                        namespace
                            .gc_mark_tree(
                                tree,
                                &mut retired,
                                &mut old_pages,
                                options.max_objects,
                                Some(&visited),
                            )
                            .await?;
                        report.expired_roots += 1;
                    }
                    if !pinned_trees.contains_key(&record.generation) {
                        keep.tree = None;
                    }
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
                        if snapshot || pinned_packs.contains(&death.pack) {
                            report.snapshot_protected_packs += usize::from(snapshot);
                            keep.deaths.push(death.clone());
                        } else {
                            // The table is checked again by a CAS before sealing.
                            if shared.inodes.is_empty() {
                                packs.insert(death.pack, death.retirement);
                            }
                            // Revived packs acquire a new death record later.
                        }
                    }
                    keep.unlinked.retain(|event| {
                        if pinned_inodes
                            .get(&event.inode)
                            .is_some_and(|g| *g <= record.generation)
                        {
                            true
                        } else {
                            prune.push(event.clone());
                            false
                        }
                    });
                }
                if keep.tree.is_some()
                    || !keep.deaths.is_empty()
                    || !keep.unlinked.is_empty()
                    || !keep.retired_snapshots.is_empty()
                    || !keep.releases.is_empty()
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
                && expired_pins.is_empty()
                && packs.is_empty()
                && prune.is_empty()
                && keys.is_empty()
                && job_keys.is_empty()
                && job_budget == 64
                && root.gc.archives.len() < 8
            {
                namespace.gc_finish_idle(&root).await?;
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
            let sealed = self.seal_dead_packs(&packs).await?;
            let (fresh, fresh_etag) = namespace.gc_root().await?;
            if fresh.gc.scanning != root.gc.scanning || fresh.gc.archives != root.gc.archives {
                continue;
            }
            keys.extend(sealed.iter().map(|id| self.data_name(id)));
            keys.extend(job_keys);
            keys.extend(history.iter().map(|(r, _)| namespace.gc_key("history", r)));
            if let Some(scan) = &root.gc.scanning {
                keys.insert(namespace.gc_key("scans", scan));
            }
            if keys.len().saturating_add(expired_pins.len()) > options.max_objects {
                return Err(Error::TooLarge);
            }
            if namespace
                .gc_install(&root, &fresh_etag, &retained, &keys, &expired_pins)
                .await?
            {
                deleted_total += namespace.gc_resume(options.max_objects).await?;
                report.deleted_objects = deleted_total;
                if changed || job_budget < 64 {
                    // Our own bounded inode cleanup adds deaths to the new active
                    // history. Process those in the next captured segment, without
                    // restarting due to unrelated foreground writers.
                    continue;
                }
                return Ok(report);
            }
        }
        if deleted_total > 0 || pruned_total > 0 {
            return Ok(OnlineGcReport {
                deleted_objects: deleted_total,
                unlinked_inodes_pruned: pruned_total,
                resumed_deletions: resumed,
                ..Default::default()
            });
        }
        Err(Error::Other(
            "online GC planning conflicted repeatedly; no unrecorded deletion was issued".into(),
        ))
    }
}
