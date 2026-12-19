//! Compact committed RC deltas and reclaim eligible retirements.
use super::*;
use crate::format::namespace::{Reference, Root};

use crate::format::gc::{self, PackStamp, SharedPack};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
type PackBaseline = ([u8; 16], Option<String>, BTreeMap<[u8; 16], PackStamp>);

enum GcStep {
    Done,
    Retry,
    Installed { follow_up: bool },
}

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
    pub status: GcStatus,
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
    /// The exclusive census installs snapshot-only deaths in the RC tree.
    /// Preserve existing zero rows so an interrupted sweep does not invalidate
    /// their retirement tokens before the checkpoint is replaced.
    pub(super) async fn retain_snapshot_pack_deaths(
        &self,
        packs: &BTreeSet<[u8; 16]>,
    ) -> Result<()> {
        let packs: Vec<_> = packs.iter().copied().collect();
        for group in packs.chunks(256) {
            self.transaction(|view| async move {
                for id in group {
                    let previous = view.read_shared_pack(id).await?;
                    if previous
                        .as_ref()
                        .is_some_and(|(row, _)| row.inodes.is_empty())
                    {
                        continue;
                    }
                    let etag = previous.as_ref().map(|(_, e)| e.as_str());
                    view.write_shared_pack(
                        id,
                        &SharedPack {
                            birth: 0,
                            sealed: false,
                            retirement: Some(crypto::random_uuid()?),
                            inodes: vec![],
                        },
                        etag,
                    )
                    .await?;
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
    pub(super) async fn pack_baseline(&self, id: [u8; 16]) -> Result<PackBaseline> {
        match self.load(id).await {
            Ok(owner) => {
                let packs = self.inode_packs(&owner).await?;
                Ok((id, Some(owner.etag), packs))
            }
            Err(Error::Missing) => Ok((id, None, BTreeMap::new())),
            Err(e) => Err(e),
        }
    }
    /// Without a sharing row only the original owner can prove a live edge.
    /// Reading that owner in the publishing transaction fences a racing release.
    /// Reuse its extent summary across all packs from the same owner.
    pub(super) async fn pack_owner_live(
        &self,
        id: &[u8; 16],
        stamp: &PackStamp,
        baseline: &mut Option<PackBaseline>,
    ) -> Result<bool> {
        if baseline
            .as_ref()
            .is_none_or(|(owner, _, _)| *owner != stamp.owner)
        {
            *baseline = Some(self.pack_baseline(stamp.owner).await?);
        }
        Ok(baseline.as_ref().unwrap().2.get(id) == Some(stamp))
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
        origin: u64,
        budget: &mut usize,
        scan: &Reference,
    ) -> Result<(bool, BTreeSet<String>)> {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let progress = format!(
            "{}gc/releases/{}/{}",
            self.prefix,
            head.epoch,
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
                    if !keys.insert(namespace.gc_key("releases", &r))
                        || keys.len() > crate::format::gc::MAX_RELEASE_PAGES
                    {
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
                baseline = Some(self.pack_baseline(page.inode).await?);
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
                        // Completion also removes the cursor, so a delayed
                        // first page must not mistake cleanup for a new job.
                        if !view.store.require_gc_scan(scan) {
                            return Err(Error::Conflict);
                        }
                        view.store.set_release_origin(origin)?;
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
        let mut owner = None;
        for (id, stamp) in new.iter().filter(|(id, _)| !old.contains_key(*id)) {
            if stamp.owner == inode {
                let key = self.shared_pack_name(id);
                // Only the allocator may claim a birth. The transaction must
                // validate the new upload at its publishing root CAS.
                if let Some(probe) = self.store.index_reader(std::slice::from_ref(&key))
                    && probe.get(&key, gc::MAX_RECORD + 1024).await?.is_none()
                {
                    self.store.rc_pack(*id, 1, true)?;
                    continue;
                }
            }
            let previous = self.read_shared_pack(id).await?;
            let (mut pack, etag) = match previous {
                Some((pack, etag)) => (pack, Some(etag)),
                None if stamp.owner == inode => {
                    self.store.rc_pack(*id, 1, true)?;
                    continue;
                }
                None => {
                    if !self.pack_owner_live(id, stamp, &mut owner).await? {
                        return Err(Error::Conflict);
                    }
                    (
                        SharedPack {
                            birth: stamp.birth,
                            sealed: false,
                            retirement: None,
                            inodes: vec![stamp.owner],
                        },
                        None,
                    )
                }
            };
            if pack.sealed || pack.inodes.is_empty() {
                return Err(Error::Conflict);
            }
            if pack.inodes.contains(&inode) {
                continue;
            }
            pack.inodes.push(inode);
            pack.inodes.sort();
            if pack.inodes.len() > gc::MAX_ITEMS {
                return Err(Error::TooLarge);
            }
            self.write_shared_pack(id, &pack, etag.as_deref()).await?;
            self.store.rc_pack(*id, 1, false)?;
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
            self.store.rc_pack(*id, -1, false)?;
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
    async fn prune_unlinked_online(
        &self,
        captured: &Volume,
        event: &gc::Unlinked,
        scan: &Reference,
    ) -> Result<bool> {
        // A mount's cached pre-unlink inode cannot decide whether to discard
        // a durable retirement. Read the exact checkpoint and revalidate by CAS.
        let loaded = match captured.load(event.inode).await {
            Ok(l) => l,
            Err(Error::Missing) => return Ok(false),
            Err(e) => return Err(e),
        };
        if loaded.body.nlink != 0 || loaded.etag != event.revision {
            return Ok(false);
        }
        let (packs, keys) = captured.file_gc_summary(&loaded, true).await?;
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
                if !view.store.require_gc_scan(scan) {
                    return Err(Error::Conflict);
                }
                let current = match view.load(event.inode).await {
                    Ok(l) => l,
                    // A peer may already have committed this exact prune and
                    // crashed before installing its checkpoint.
                    Err(Error::Missing) => return Ok(true),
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
        scan: &Reference,
    ) -> Result<BTreeSet<[u8; 16]>> {
        let ids: Vec<_> = ids.iter().collect();
        let mut sealed = BTreeSet::new();
        for group in ids.chunks(128) {
            let result = self
                .transaction(|view| async move {
                    if !view.store.require_gc_scan(scan) {
                        return Err(Error::Conflict);
                    }
                    let mut batch = Vec::new();
                    for (id, retirement) in group {
                        let Some((mut pack, etag)) = view.read_shared_pack(id).await? else {
                            continue;
                        };
                        // Only the exact zero row selected by this plan can be sealed.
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
    /// Collect committed retirements. The independent reservation sweep
    /// handles uploads that never reached a content root.
    pub async fn collect_garbage_online(&self, delete: bool) -> Result<OnlineGcReport> {
        self.collect_garbage_online_batch(delete, GcBatch::default())
            .await
    }

    #[cfg(test)]
    pub(super) async fn collect_garbage_online_with_options(
        &self,
        options: OnlineGcOptions,
    ) -> Result<OnlineGcReport> {
        self.run_online_batch(options, GcBatch::default()).await
    }

    pub(super) async fn run_online_batch(
        &self,
        options: OnlineGcOptions,
        mut batch: GcBatch,
    ) -> Result<OnlineGcReport> {
        let start = std::time::Instant::now();
        if batch.generations == 0
            || batch.history_bytes == 0
            || batch.deletions == 0
            || batch.release_pages == 0
            || batch.duration.is_zero()
        {
            return Err(Error::Invalid);
        }
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        if options.max_objects == 0
            || options.retention.subsec_nanos() != 0
            || self.store.is_transaction_view()
            || self.local_namespace_enabled()
        {
            return Err(Error::Invalid);
        }
        let mut report = OnlineGcReport::default();
        for _ in 0..16 {
            let root = if options.delete {
                namespace.gc_begin().await?
            } else {
                namespace.gc_root().await?.0
            };
            if namespace.gc_register().await?.0.pending.is_some() {
                if !options.delete {
                    return Err(Error::Other(
                        "GC has an unfinished deletion manifest; rerun with --delete".into(),
                    ));
                }
                let (done, more) = namespace
                    .gc_resume_batch(options.max_objects, batch.deletions)
                    .await?;
                report.resumed_deletions += done;
                batch.deletions -= done;
                if more && done == 0 {
                    report.status = GcStatus::Deferred;
                    return Ok(report);
                }
                if more || batch.deletions == 0 || start.elapsed() >= batch.duration {
                    report.status = GcStatus::MoreWork;
                    return Ok(report);
                }
                continue;
            }
            // gc_begin can return an uncaptured R while a queue is pending.
            // A peer may have acknowledged it before our G read.
            if options.delete && root.gc.scanning.is_none() {
                continue;
            }
            let step = self
                .plan_collection(options, &root, &mut report, &mut batch)
                .await;
            match step {
                Ok(GcStep::Done) => return Ok(report),
                Ok(GcStep::Retry) => continue,
                Ok(GcStep::Installed { follow_up }) => {
                    // The queue and fold are durable. A slow planning round
                    // can yield here without starting any physical deletes.
                    if start.elapsed() >= batch.duration {
                        report.status = GcStatus::MoreWork;
                        return Ok(report);
                    }
                    let (done, more) = namespace
                        .gc_resume_batch(options.max_objects, batch.deletions)
                        .await?;
                    report.deleted_objects += done;
                    batch.deletions -= done;
                    batch.generations -= report.expired_roots;
                    if more && done == 0 {
                        report.status = GcStatus::Deferred;
                        return Ok(report);
                    }
                    if more
                        || report.status == GcStatus::MoreWork
                        || (follow_up
                            && (batch.generations == 0
                                || batch.deletions == 0
                                || batch.release_pages == 0
                                || start.elapsed() >= batch.duration))
                    {
                        report.status = GcStatus::MoreWork;
                        return Ok(report);
                    }
                    if !follow_up {
                        return Ok(report);
                    }
                }
                Err(e) => {
                    // A peer may have reclaimed history while we read it.
                    // Never suppress a failure for the current checkpoint.
                    if !options.delete
                        || namespace.gc_root().await?.0.gc.scanning == root.gc.scanning
                    {
                        return Err(e);
                    }
                }
            }
        }
        report.status = if report.deleted_objects > 0
            || report.unlinked_inodes_pruned > 0
            || report.resumed_deletions > 0
        {
            GcStatus::MoreWork
        } else {
            GcStatus::Deferred
        };
        Ok(report)
    }

    async fn plan_collection(
        &self,
        options: OnlineGcOptions,
        root: &Root,
        report: &mut OnlineGcReport,
        batch: &mut GcBatch,
    ) -> Result<GcStep> {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let view = self.view(namespace.frozen(root.tree.clone().ok_or(Error::Invalid)?));
        use gc::Identity;
        let window = namespace
            .gc_window(
                root,
                options.max_objects,
                now()?,
                options.retention.as_secs(),
                batch.generations,
                batch.history_bytes,
            )
            .await?;
        let prefix = &window.prefix;
        *report = OnlineGcReport {
            status: if window.more {
                GcStatus::MoreWork
            } else {
                GcStatus::Complete
            },
            history_records: window.total,
            retained_roots: window.total - prefix.len(),
            expired_roots: prefix.len(),
            resumed_deletions: report.resumed_deletions,
            deleted_objects: report.deleted_objects,
            unlinked_inodes_pruned: report.unlinked_inodes_pruned,
            ..Default::default()
        };
        if prefix.is_empty() {
            if options.delete
                && namespace
                    .gc_finish_indexed(root, &window.additions, options.max_objects)
                    .await?
            {
                report.status = GcStatus::MoreWork;
            }
            return Ok(GcStep::Done);
        }
        let mut index = namespace
            .gc_fold_prefix(
                &window.boundary,
                prefix,
                window.boundary.generation,
                options.max_objects,
                false,
            )
            .await?;
        let catalog = view.read_snapshot_catalog().await?;
        // Count snapshot IDs, including duplicate source generations. Retired
        // snapshots still protect their bytes until the drop itself expires.
        let mut pins: Vec<_> = catalog
            .catalog
            .snapshots
            .iter()
            .map(|s| s.generation)
            .chain(window.pins)
            .collect();
        let mut drops: Vec<_> = prefix
            .iter()
            .flat_map(|(_, h)| h.retired_snapshots.iter().copied())
            .collect();
        pins.sort_unstable();
        drops.sort_unstable();
        let mut keys = BTreeSet::new();
        let mut packs = BTreeMap::new();
        let mut remove = Vec::new();
        for (id, c) in &mut index.counts {
            if c.refs != 0 {
                continue;
            }
            let death = c.death.ok_or(Error::Invalid)?;
            let count = |sources: &[u64]| {
                (sources.partition_point(|&g| g < death)
                    - sources.partition_point(|&g| g < c.birth)) as u64
            };
            // A zero row handed to the queue is removed in this same G CAS.
            // Thus a previously pinned row only sees newly consumed drops.
            if c.snapshot_rc == 0 {
                c.snapshot_rc = count(&pins);
            } else {
                c.snapshot_rc = c
                    .snapshot_rc
                    .checked_sub(count(&drops))
                    .ok_or(Error::Invalid)?;
            }
            if c.snapshot_rc > 0 {
                if matches!(id, Identity::Pack(_)) {
                    report.snapshot_protected_packs += 1;
                }
                continue;
            }
            match id {
                Identity::Pack(pack) => {
                    packs.insert(*pack, c.retirement.ok_or(Error::Invalid)?);
                }
                Identity::Metadata(key) => {
                    keys.insert(key.clone());
                    report.candidate_metadata += 1;
                }
                Identity::Inode(_) => {}
            }
            remove.push(id.clone());
        }
        for id in remove {
            index.counts.remove(&id);
        }
        report.candidate_packs = packs.len();
        if !options.delete {
            return Ok(GcStep::Done);
        }
        let scan = root.gc.scanning.as_ref().ok_or(Error::Invalid)?;
        let initial = batch.release_pages;
        let mut prune = Vec::new();
        for (r, h) in prefix.iter().rev() {
            keys.insert(namespace.gc_key("history", r));
            prune.extend_from_slice(&h.unlinked);
            for head in &h.releases {
                let (done, retired) = self
                    .process_release_job(head, h.generation + 1, &mut batch.release_pages, scan)
                    .await?;
                if !done {
                    // Cursor commits survive retries. The delta containing the
                    // job stays reachable until the final page is processed.
                    namespace
                        .gc_finish_indexed(root, &window.additions, options.max_objects)
                        .await?;
                    report.status = if batch.release_pages == 0 {
                        GcStatus::MoreWork
                    } else {
                        GcStatus::Deferred
                    };
                    return Ok(GcStep::Done);
                }
                keys.extend(retired);
            }
        }
        let mut follow_up = batch.release_pages < initial;
        for event in &prune {
            if self.prune_unlinked_online(&view, event, scan).await? {
                report.unlinked_inodes_pruned += 1;
                follow_up = true;
            }
        }
        let sealed = self.seal_dead_packs(&packs, scan).await?;
        if sealed.len() != packs.len() {
            return Err(Error::Conflict);
        }
        keys.extend(sealed.iter().map(|id| self.data_name(id)));
        keys.insert(namespace.gc_key("scans", scan));
        if keys.len() > options.max_objects {
            return Err(Error::TooLarge);
        }
        index.delta_additions = window.additions;
        index
            .delta_additions
            .retain(|entry| entry.generation >= window.boundary.generation);
        if namespace.gc_install(root, &index, &keys).await? {
            Ok(GcStep::Installed { follow_up })
        } else {
            Ok(GcStep::Retry)
        }
    }
}
