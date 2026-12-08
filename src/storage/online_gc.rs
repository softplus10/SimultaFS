//! Reader leases and immutable history. All fences live in the namespace CAS.
use super::*;
use crate::format::gc::{self, Client, History, PackDeath, Unlinked};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Default)]
pub(super) struct LeaseState {
    id: Option<[u8; 16]>,
    floor: u64,
    deadline: Option<Instant>,
    failed: bool,
    heartbeat: bool,
    active: BTreeMap<u64, usize>,
    pending_floor: Option<u64>,
    gc_active: bool,
}
pub(crate) struct GcActivity {
    state: Arc<Mutex<LeaseState>>,
    _run: tokio::sync::OwnedMutexGuard<()>,
}
impl Drop for GcActivity {
    fn drop(&mut self) {
        self.state.lock().unwrap().gc_active = false;
    }
}
struct Renewal(Arc<Mutex<LeaseState>>);
impl Drop for Renewal {
    fn drop(&mut self) {
        self.0.lock().unwrap().pending_floor = None;
    }
}
/// Pins an entire committed generation, including its snapshot catalog. A file
/// session keeps its original pin even when it refreshes its inode baseline.
pub struct ReaderPin {
    state: Arc<Mutex<LeaseState>>,
    generation: u64,
    // Keep renewal alive even when the original administrative Volume is gone.
    // Inner's known-root cache explicitly strips pins, so this is acyclic.
    owner: NamespaceStore,
}
impl ReaderPin {
    pub fn check(&self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if self.generation < state.floor {
            return Err(stale());
        }
        check(&mut state)
    }
}
impl Drop for ReaderPin {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        if let Some(count) = state.active.get_mut(&self.generation) {
            *count -= 1;
            if *count == 0 {
                state.active.remove(&self.generation);
            }
        }
        let idle = state.active.is_empty();
        drop(state);
        // Normal mount reads still have their Volume owner and issue no extra
        // RPC. The last detached view can release its otherwise abandoned lease.
        if idle
            && Arc::strong_count(&self.owner.inner) == 1
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let owner = self.owner.clone();
            runtime.spawn(async move {
                if let Err(e) = owner.release_idle_reader_fence().await {
                    log::debug!("reader lease cleanup deferred to expiry: {e}");
                }
            });
        }
    }
}
fn stale() -> ConnectionError {
    std::io::Error::from_raw_os_error(libc::ESTALE).into()
}
fn check(state: &mut LeaseState) -> Result<()> {
    if state.deadline.is_some_and(|d| Instant::now() >= d) {
        state.failed = true;
    }
    if state.failed { Err(stale()) } else { Ok(()) }
}
pub(crate) fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

impl NamespaceStore {
    pub(crate) async fn gc_activity(&self) -> Result<GcActivity> {
        let run = self.inner.gc_run.clone().lock_owned().await;
        self.check_lease()?;
        self.inner.lease.lock().unwrap().gc_active = true;
        Ok(GcActivity {
            state: self.inner.lease.clone(),
            _run: run,
        })
    }
    pub(crate) async fn release_gc_worker(&self) -> Result<()> {
        let id = self.inner.lease.lock().unwrap().id;
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            if root.gc.worker.as_ref().map(|w| w.id) != id || id.is_none() {
                return Ok(());
            }
            let old = root.clone();
            root.gc.worker = None;
            if self
                .replace_register(
                    &Snapshot {
                        root: old,
                        etag,
                        pin: None,
                    },
                    &root,
                )
                .await?
            {
                return Ok(());
            }
        }
        Err("GC worker release CAS budget exhausted".into())
    }
    #[cfg(test)]
    pub(crate) fn expire_reader_for_test(&self) {
        self.inner.lease.lock().unwrap().deadline = Some(Instant::now() - Duration::from_secs(1));
    }
    pub(crate) fn check_lease(&self) -> Result<()> {
        check(&mut self.inner.lease.lock().unwrap())
    }
    pub(super) fn validate_client(&self, root: &Root) -> Result<()> {
        let mut state = self.inner.lease.lock().unwrap();
        check(&mut state)?;
        if state.deadline.is_some() && !root.gc.clients.iter().any(|c| Some(c.id) == state.id) {
            state.failed = true;
            return Err(stale());
        }
        Ok(())
    }
    pub(super) async fn protect(&self, mut snapshot: Snapshot) -> Result<Snapshot> {
        // A heartbeat must not serialize ordinary readers behind its network
        // I/O. Only roots older than an in-flight floor advance need to wait.
        {
            let mut state = self.inner.lease.lock().unwrap();
            check(&mut state)?;
            let minimum = state.floor.max(state.pending_floor.unwrap_or(0));
            if state.deadline.is_some() && snapshot.root.generation >= minimum {
                if !snapshot
                    .root
                    .gc
                    .clients
                    .iter()
                    .any(|c| Some(c.id) == state.id)
                {
                    state.failed = true;
                    return Err(stale());
                }
                *state.active.entry(snapshot.root.generation).or_default() += 1;
                snapshot.pin = Some(Arc::new(ReaderPin {
                    state: self.inner.lease.clone(),
                    generation: snapshot.root.generation,
                    owner: self.clone(),
                }));
                return Ok(snapshot);
            }
        }
        let _refresh = self.inner.lease_refresh.lock().await;
        self.check_lease()?;
        // Cache entries are not pins. A previously cached root may already have
        // passed the client's confirmed low watermark, so fetch a fresh one.
        if snapshot.root.generation < self.inner.lease.lock().unwrap().floor {
            snapshot = self.snapshot("reader_fence").await?;
        }
        self.validate_client(&snapshot.root)?;
        let generation = snapshot.root.generation;
        {
            let mut state = self.inner.lease.lock().unwrap();
            *state.active.entry(generation).or_default() += 1;
        }
        let pin = Arc::new(ReaderPin {
            state: self.inner.lease.clone(),
            generation,
            owner: self.clone(),
        });
        self.renew_locked(false).await?;
        // Registration itself changes the root ETag. Reuse its confirmed
        // register when it still describes this exact content generation,
        // avoiding a guaranteed first-write CAS collision.
        if let Some((known, _)) = self.inner.known_root.lock().unwrap().as_ref()
            && known.root.generation == snapshot.root.generation
            && known.root.tree == snapshot.root.tree
            && known.root.gc.control > snapshot.root.gc.control
        {
            snapshot = known.clone();
        }
        snapshot.pin = Some(pin);
        let start = {
            let mut state = self.inner.lease.lock().unwrap();
            let start = !state.heartbeat;
            state.heartbeat = true;
            start
        };
        if start {
            let weak = Arc::downgrade(&self.inner);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    let Some(inner) = weak.upgrade() else { break };
                    let owner = NamespaceStore { inner };
                    if let Err(e) = owner.renew_existing_reader().await {
                        log::warn!("online GC reader fence renewal failed: {e}");
                        // Retry transient errors while the original local lease
                        // remains valid. Expired clients can never renew in place.
                        if owner.check_lease().is_err() {
                            break;
                        }
                    }
                }
            });
        }
        Ok(snapshot)
    }
    pub(crate) async fn renew_existing_reader(&self) -> Result<bool> {
        let _refresh = self.inner.lease_refresh.lock().await;
        if self.inner.lease.lock().unwrap().deadline.is_none() {
            return Ok(false);
        }
        self.renew_locked(true).await?;
        Ok(true)
    }
    async fn renew_locked(&self, force: bool) -> Result<()> {
        let started = Instant::now();
        let known = self.generation_lower_bound();
        let (id, registered, mut floor, worker_active) = {
            let mut state = self.inner.lease.lock().unwrap();
            check(&mut state)?;
            if !force && state.deadline.is_some() {
                return Ok(());
            }
            let id = match state.id {
                Some(id) => id,
                None => {
                    let id = crypto::random_uuid()?;
                    state.id = Some(id);
                    id
                }
            };
            let floor = state
                .active
                .keys()
                .next()
                .copied()
                .unwrap_or(known)
                .max(state.floor);
            state.pending_floor = Some(floor);
            (id, state.deadline.is_some(), floor, state.gc_active)
        };
        let _renewal = Renewal(self.inner.lease.clone());
        for _ in 0..ATTEMPTS {
            let mut snapshot = self.snapshot("reader_fence").await?;
            {
                let mut state = self.inner.lease.lock().unwrap();
                if state.active.is_empty() {
                    floor = snapshot.root.generation.max(state.floor);
                    state.pending_floor = Some(floor);
                }
            }
            if registered {
                self.validate_client(&snapshot.root)?;
            }
            if floor < snapshot.root.gc.floor {
                return Err(stale());
            }
            let expires = now()?
                .checked_add(gc::LEASE_SECONDS)
                .ok_or("lease clock overflow")?;
            let clients = &mut snapshot.root.gc.clients;
            if let Some(client) = clients.iter_mut().find(|c| c.id == id) {
                client.generation = floor;
                client.expires = expires;
            } else {
                if registered {
                    return Err(stale());
                }
                let clock = now()?;
                clients.retain(|c| c.expires.saturating_add(gc::CLOCK_MARGIN) >= clock);
                // Losing an expired registration is a permanent client fence.
                if clients.len() >= gc::MAX_CLIENTS {
                    return Err("online GC client registry full".into());
                }
                clients.push(Client {
                    id,
                    generation: floor,
                    expires,
                });
            }
            if let Some(worker) = &mut snapshot.root.gc.worker
                && worker.id == id
                && worker_active
            {
                worker.expires = expires;
            }
            if self.replace_register(&snapshot, &snapshot.root).await? {
                let mut state = self.inner.lease.lock().unwrap();
                // The deadline starts before network I/O, never on response.
                // With <=30 s clock skew, readers stop >=30 s before GC can
                // expire their registration, including delayed responses.
                let deadline =
                    started + Duration::from_secs(gc::LEASE_SECONDS - 2 * gc::CLOCK_MARGIN);
                if Instant::now() >= deadline
                    || state.failed
                    || (registered && state.deadline.is_some_and(|old| Instant::now() >= old))
                {
                    state.failed = true;
                    return Err(stale());
                }
                state.deadline = Some(deadline);
                state.floor = floor;
                return Ok(());
            }
        }
        Err("reader fence CAS retry budget exhausted".into())
    }
    pub(crate) async fn renew_reader_fence(&self) -> Result<()> {
        let _refresh = self.inner.lease_refresh.lock().await;
        self.renew_locked(true).await
    }
    /// Clean administrative readers need not leave a crash lease behind. Pins
    /// retained in a returned Loaded/view prevent release of their registration.
    pub(crate) async fn release_idle_reader_fence(&self) -> Result<bool> {
        let _refresh = self.inner.lease_refresh.lock().await;
        let id = {
            let mut state = self.inner.lease.lock().unwrap();
            if !state.active.is_empty() {
                return Ok(false);
            }
            let Some(id) = state.id else { return Ok(false) };
            state.pending_floor = Some(u64::MAX); // block new fast-path pins until CAS completes
            id
        };
        let _release = Renewal(self.inner.lease.clone());
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            let old = root.clone();
            root.gc.clients.retain(|c| c.id != id);
            if root.gc.worker.as_ref().is_some_and(|w| w.id == id) {
                root.gc.worker = None;
            }
            if old.gc.clients.len() == root.gc.clients.len()
                || self
                    .replace_register(
                        &Snapshot {
                            root: old,
                            etag,
                            pin: None,
                        },
                        &root,
                    )
                    .await?
            {
                let mut state = self.inner.lease.lock().unwrap();
                state.id = None;
                state.deadline = None;
                state.floor = root.generation;
                return Ok(true);
            }
        }
        Err("reader release CAS budget exhausted".into())
    }
    pub(crate) fn generation_lower_bound(&self) -> u64 {
        self.inner
            .known_root
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |(s, _)| s.root.generation)
    }
    pub(super) async fn replace_register(&self, snapshot: &Snapshot, root: &Root) -> Result<bool> {
        let mut root = root.clone();
        root.gc.control = snapshot
            .root
            .gc
            .control
            .checked_add(1)
            .ok_or("root control revision overflow")?;
        root.gc.validate(root.generation)?;
        let bytes = wire::seal(
            &self.inner.key,
            &self.inner.fs,
            &self.root_key(),
            &self.inner.suite,
            &root.encode()?,
            true,
        )?;
        let at = Instant::now();
        match self
            .inner
            .base
            .put(&self.root_key(), bytes, Some(&snapshot.etag))
            .await?
        {
            PutResult::Applied(etag) => {
                self.remember_root(
                    Snapshot {
                        root: root.clone(),
                        etag,
                        pin: None,
                    },
                    at,
                );
                Ok(true)
            }
            PutResult::Conflict => Ok(false),
        }
    }
    pub(crate) fn gc_key(&self, kind: &str, reference: &Reference) -> String {
        format!(
            "{}namespace/{kind}/{}",
            self.inner.prefix,
            uuid::Uuid::from_bytes(reference.id).simple()
        )
    }
    pub(crate) fn seal_gc(&self, name: &str, plain: &[u8]) -> Result<Vec<u8>> {
        // GC records can exceed a metadata page. Use a separately framed AEAD
        // envelope under the same namespace key and name-bound AAD.
        let mut region = crate::crypto::encryption::region(self.inner.suite.clone())?;
        let associated = wire::aad(&self.inner.fs, name, &region)?;
        crate::crypto::encryption::seal(&mut region, &self.inner.key, &associated, plain)?;
        Ok(crate::format::codec::frame(
            b"SMTFSGCE",
            1,
            gc::MAX_RECORD + 1024,
            &wire::Envelope { region },
        )?)
    }
    pub(crate) fn open_gc(&self, name: &str, bytes: &[u8]) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        let envelope: wire::Envelope =
            crate::format::codec::unframe(b"SMTFSGCE", 1, gc::MAX_RECORD + 1024, bytes)?;
        Ok(crate::crypto::encryption::open(
            &envelope.region,
            &self.inner.key,
            &wire::aad(&self.inner.fs, name, &envelope.region)?,
        )?)
    }
    pub(crate) async fn put_gc(&self, kind: &str, plain: Vec<u8>) -> Result<Reference> {
        let reference = Reference {
            id: crypto::random_uuid()?,
            len: plain.len() as u32,
        };
        let name = self.gc_key(kind, &reference);
        let bytes = self.seal_gc(&name, &plain)?;
        match self.inner.base.put_immutable(&name, bytes).await? {
            PutResult::Applied(_) => Ok(reference),
            PutResult::Conflict => Err("immutable GC record collision".into()),
        }
    }
    pub(crate) async fn get_gc(
        &self,
        kind: &str,
        reference: &Reference,
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        reference.validate(gc::MAX_RECORD)?;
        let name = self.gc_key(kind, reference);
        let object = self
            .inner
            .base
            .get_immutable(&name, gc::MAX_RECORD + 1024)
            .await?
            .ok_or("online GC history/manifest missing")?;
        let plain = self.open_gc(&name, &object.bytes)?;
        if plain.len() != reference.len as usize {
            return Err("GC reference length mismatch".into());
        }
        Ok(plain)
    }
    pub(super) async fn append_history(
        &self,
        root: &Root,
        transaction: &Transaction,
    ) -> Result<Reference> {
        let (deaths, unlinked, retired_snapshots, releases) = {
            let stage = transaction.stage.lock().unwrap();
            (
                stage
                    .deaths
                    .iter()
                    .map(|(pack, (birth, retirement))| PackDeath {
                        pack: *pack,
                        birth: *birth,
                        retirement: *retirement,
                    })
                    .collect(),
                stage
                    .unlinked
                    .iter()
                    .map(|(inode, revision)| Unlinked {
                        inode: *inode,
                        revision: revision.clone(),
                    })
                    .collect(),
                stage.retired_snapshots.clone(),
                stage.releases.clone(),
            )
        };
        self.put_gc(
            "history",
            History {
                generation: root.generation,
                retired_at: now()?,
                tree: root.tree.clone(),
                previous: root.gc.history.clone(),
                deaths,
                unlinked,
                retired_snapshots,
                releases,
            }
            .encode()?,
        )
        .await
    }
    pub(crate) async fn gc_root(&self) -> Result<(Root, String)> {
        let snapshot = self.snapshot("online_gc").await?;
        Ok((snapshot.root, snapshot.etag))
    }
    /// Rotate the active append chain by one short control CAS. Writers append
    /// to the new chain while the persistent captured tree/archives are scanned.
    /// Another collector can resume this exact checkpoint after process failure.
    pub(crate) async fn gc_begin(&self) -> Result<Root> {
        self.renew_reader_fence().await?;
        let id = self
            .inner
            .lease
            .lock()
            .unwrap()
            .id
            .ok_or("GC worker not registered")?;
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            if root.gc.worker.as_ref().is_some_and(|w| {
                w.id != id && w.expires.saturating_add(gc::CLOCK_MARGIN) >= now().unwrap_or(0)
            }) {
                return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock).into());
            }
            let old = root.clone();
            root.gc.worker = Some(gc::Worker {
                id,
                expires: now()?.saturating_add(gc::LEASE_SECONDS),
            });
            if let Some(reference) = &root.gc.scanning {
                let mut captured = Root::decode(&self.get_gc("scans", reference).await?)?;
                captured.gc.scanning = Some(reference.clone());
                captured.gc.worker = root.gc.worker.clone();
                if self
                    .replace_register(
                        &Snapshot {
                            root: old,
                            etag,
                            pin: None,
                        },
                        &root,
                    )
                    .await?
                {
                    return Ok(captured);
                }
                continue;
            }
            if root.gc.pending.is_some() {
                return Err("finish pending GC manifest before capturing a scan".into());
            }
            if let Some(head) = root.gc.history.take() {
                root.gc.archives.push(head);
            }
            let reference = self.put_gc("scans", root.encode()?).await?;
            root.gc.scanning = Some(reference);
            if self
                .replace_register(
                    &Snapshot {
                        root: old,
                        etag,
                        pin: None,
                    },
                    &root,
                )
                .await?
            {
                return Ok(root);
            }
        }
        Err("GC capture CAS budget exhausted".into())
    }
    pub(crate) async fn gc_finish_idle(&self, captured: &Root) -> Result<()> {
        let Some(reference) = &captured.gc.scanning else {
            return Ok(());
        };
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            if root.gc.scanning.as_ref() != Some(reference)
                || root.gc.worker.as_ref().map(|w| w.id)
                    != captured.gc.worker.as_ref().map(|w| w.id)
            {
                return Ok(());
            }
            let old = root.clone();
            root.gc.scanning = None;
            root.gc.last_collection = now()?;
            if self
                .replace_register(
                    &Snapshot {
                        root: old,
                        etag,
                        pin: None,
                    },
                    &root,
                )
                .await?
            {
                self.inner
                    .base
                    .delete(&self.gc_key("scans", reference))
                    .await?;
                return Ok(());
            }
        }
        Err("GC checkpoint close contention".into())
    }
    pub(crate) async fn gc_history(
        &self,
        root: &Root,
        limit: usize,
    ) -> Result<Vec<(Reference, History)>> {
        let mut records = Vec::new();
        let mut seen = BTreeSet::new();
        for head in root.gc.history.iter().chain(&root.gc.archives) {
            let mut next = Some(head.clone());
            let mut upper = root.generation;
            while let Some(reference) = next {
                if records.len() >= limit || !seen.insert(reference.id) {
                    return Err("GC history limit/cycle".into());
                }
                let record = History::decode(&self.get_gc("history", &reference).await?)?;
                if record.generation >= upper {
                    return Err("GC history generation order".into());
                }
                upper = record.generation;
                next = record.previous.clone();
                records.push((reference, record));
            }
        }
        records.sort_by_key(|(_, h)| std::cmp::Reverse(h.generation));
        if records
            .windows(2)
            .any(|r| r[0].1.generation == r[1].1.generation)
        {
            return Err("GC duplicate generation".into());
        }
        Ok(records)
    }
    pub(crate) async fn gc_mark_tree(
        &self,
        tree: &Reference,
        marked: &mut BTreeSet<String>,
        visited: &mut BTreeMap<[u8; 16], u32>,
        limit: usize,
        protected: Option<&BTreeMap<[u8; 16], u32>>,
    ) -> Result<()> {
        let mut local = BTreeSet::new();
        let mut todo = vec![(tree.clone(), vec![])];
        while let Some((r, path)) = todo.pop() {
            if !local.insert(r.id) {
                return Err("GC repeated metadata page".into());
            }
            if let Some(len) = protected.and_then(|p| p.get(&r.id)) {
                if *len != r.len {
                    return Err("GC protected page length mismatch".into());
                }
                self.page(&r, &path).await?;
                continue;
            }
            if let Some(len) = visited.get(&r.id) {
                if *len != r.len {
                    return Err("GC shared metadata page length".into());
                }
                self.page(&r, &path).await?;
                continue;
            }
            if marked.len() >= limit || visited.len() >= limit {
                return Err("GC metadata mark limit".into());
            }
            let page = self.page(&r, &path).await?;
            visited.insert(r.id, r.len);
            marked.insert(self.page_key(&r));
            match page.as_ref() {
                Page::Branch(children) => {
                    todo.extend(children.iter().map(|c| (c.page.clone(), c.context())))
                }
                Page::Leaf(entries) => {
                    for e in entries {
                        if e.inline.is_empty() {
                            if marked.len() >= limit {
                                return Err("GC metadata mark limit".into());
                            }
                            marked.insert(self.value_key(&e.key, &e.value));
                        }
                    }
                }
            }
        }
        Ok(())
    }
    pub(crate) async fn gc_install(
        &self,
        root: &Root,
        _etag: &str,
        records: &[History],
        keys: &BTreeSet<String>,
        floor: u64,
    ) -> Result<bool> {
        self.check_lease()?;
        if root.gc.scanning.is_none() {
            return Err("GC plan requires a durable scan checkpoint".into());
        }
        let (latest, _) = self.gc_root().await?;
        if latest.gc.scanning != root.gc.scanning || latest.gc.archives != root.gc.archives {
            return Ok(false);
        }
        let mut previous = None;
        for record in records.iter().rev() {
            let mut record = record.clone();
            record.previous = previous;
            previous = Some(self.put_gc("history", record.encode()?).await?);
        }
        let mut pending = None;
        let keys: Vec<_> = keys.iter().cloned().collect();
        for batch in keys.chunks(256).rev() {
            pending = Some(
                self.put_gc(
                    "deletions",
                    gc::Deletions {
                        next: pending,
                        keys: batch.to_vec(),
                    }
                    .encode()?,
                )
                .await?,
            );
        }
        // Uploading a large compacted history can span many heartbeats. Those
        // change only control metadata: preserve their latest registrations and
        // rebase the *same* plan, without reuploading it. Content/history changes
        // require a new mark pass. A new older pin also invalidates the plan.
        for _ in 0..ATTEMPTS {
            let (fresh, etag) = self.gc_root().await?;
            let clock = now()?;
            if fresh.gc.worker.as_ref().map(|w| w.id) != root.gc.worker.as_ref().map(|w| w.id)
                || fresh.gc.scanning != root.gc.scanning
                || fresh.gc.archives != root.gc.archives
                || fresh.gc.pending.is_some()
                || fresh.gc.floor != root.gc.floor
                || fresh.gc.clients.iter().any(|c| {
                    c.expires.saturating_add(gc::CLOCK_MARGIN) >= clock && c.generation < floor
                })
            {
                return Ok(false);
            }
            let mut updated = fresh.clone();
            updated.gc.archives = previous.clone().into_iter().collect();
            updated.gc.scanning = None;
            updated.gc.last_collection = clock;
            updated.gc.pending = pending.clone();
            updated.gc.floor = floor;
            self.check_lease()?;
            updated
                .gc
                .clients
                .retain(|c| c.expires.saturating_add(gc::CLOCK_MARGIN) >= clock);
            if self
                .replace_register(
                    &Snapshot {
                        root: fresh,
                        etag,
                        pin: None,
                    },
                    &updated,
                )
                .await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
    pub(crate) async fn gc_resume(&self, limit: usize) -> Result<usize> {
        let (root, _) = self.gc_root().await?;
        let Some(head) = root.gc.pending else {
            return Ok(0);
        };
        let mut next = Some(head.clone());
        let mut manifests = Vec::new();
        let mut seen = BTreeSet::new();
        let mut keys = BTreeSet::new();
        while let Some(reference) = next {
            if manifests.len() >= limit || !seen.insert(reference.id) {
                return Err("GC manifest limit/cycle".into());
            }
            let record = gc::Deletions::decode(&self.get_gc("deletions", &reference).await?)?;
            for key in record.keys {
                if !self.safe_gc_key(&key) || !keys.insert(key) || keys.len() > limit {
                    return Err("GC invalid deletion manifest".into());
                }
            }
            next = record.next;
            manifests.push(self.gc_key("deletions", &reference));
        }
        // The durable fence and manifest are installed before the first DELETE.
        // Unique immutable names cannot be republished after this fence.
        let mut jobs = tokio::task::JoinSet::new();
        for key in &keys {
            let base = self.inner.base.clone();
            let key = key.clone();
            jobs.spawn(async move { base.delete(&key).await });
            if jobs.len() >= 4 {
                jobs.join_next().await.unwrap()??;
            }
        }
        while let Some(result) = jobs.join_next().await {
            result??;
        }
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            if root.gc.pending.as_ref() != Some(&head) {
                self.gc_forget_seals(&keys).await;
                return Ok(keys.len());
            }
            let old = root.clone();
            root.gc.pending = None;
            if self
                .replace_register(
                    &Snapshot {
                        root: old,
                        etag,
                        pin: None,
                    },
                    &root,
                )
                .await?
            {
                self.gc_forget_seals(&keys).await;
                // Failure here can leak an unreferenced manifest, never data.
                for key in manifests {
                    self.inner.base.delete(&key).await?;
                }
                return Ok(keys.len());
            }
        }
        Err("GC completion CAS budget exhausted; manifest retained".into())
    }
    /// Once the deletion manifest is retired, its sealed empty logical records
    /// can also disappear. UUID names are never reused, and all pre-retirement
    /// source views were fenced before physical deletion. A cleanup failure
    /// retains a small safe fence for the exclusive orphan sweep.
    async fn gc_forget_seals(&self, keys: &BTreeSet<String>) {
        let packs: Vec<_> = keys
            .iter()
            .filter_map(|key| key.strip_prefix(&format!("{}packs/", self.inner.prefix)))
            .map(|id| format!("{}shared-packs/{id}", self.inner.prefix))
            .collect();
        let progress: Vec<_> = keys
            .iter()
            .filter_map(|key| {
                key.strip_prefix(&format!("{}namespace/releases/", self.inner.prefix))
            })
            .map(|id| format!("{}gc/releases/{id}", self.inner.prefix))
            .collect();
        let result: Result<()> = async {
            for group in progress.chunks(128) {
                for _ in 0..ATTEMPTS {
                    let tx = self.begin().await?;
                    for key in group {
                        if let Some(object) = tx.get(key, 4096).await? {
                            let cursor: Option<Reference> = crate::format::codec::unframe(
                                b"SMTFSGCP",
                                1,
                                4096,
                                &self.open_gc(key, &object.bytes)?,
                            )?;
                            if cursor.is_none() {
                                tx.delete_checked(key, &object.etag).await?;
                            }
                        }
                    }
                    if self.commit(&tx).await? {
                        break;
                    }
                }
            }
            for group in packs.chunks(256) {
                let mut done = false;
                for _ in 0..ATTEMPTS {
                    let tx = self.begin().await?;
                    for key in group {
                        let Some(object) = tx.get(key, gc::MAX_RECORD + 1024).await? else {
                            continue;
                        };
                        let pack = gc::SharedPack::decode(&self.open_gc(key, &object.bytes)?)?;
                        if pack.sealed && pack.inodes.is_empty() {
                            tx.delete_checked(key, &object.etag).await?;
                        }
                    }
                    if self.commit(&tx).await? {
                        done = true;
                        break;
                    }
                }
                if !done {
                    return Err("GC seal cleanup CAS budget exhausted".into());
                }
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            log::warn!("data collection completed; sealed metadata retained: {e}");
        }
    }
    fn safe_gc_key(&self, key: &str) -> bool {
        let Some(key) = key.strip_prefix(&self.inner.prefix) else {
            return false;
        };
        let uuid = |s: &str| {
            s.len() == 32
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if let Some(rest) = key.strip_prefix("namespace/objects/") {
            return rest.rsplit_once('.').is_some_and(|(name, id)| {
                uuid(id)
                    && name.len() <= 1024
                    && name
                        .split('/')
                        .all(|c| !c.is_empty() && c != "." && c != "..")
            });
        }
        [
            "namespace/pages/",
            "namespace/history/",
            "namespace/scans/",
            "namespace/releases/",
            "packs/",
        ]
        .iter()
        .any(|prefix| key.strip_prefix(prefix).is_some_and(uuid))
    }
    /// Exclusive offline maintenance intentionally releases all history/pins.
    pub(crate) async fn discard_history_offline(&self) -> Result<()> {
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            let old = root.clone();
            // Preserve current snapshot-only lifetimes without retaining metadata
            // trees that the exclusive sweep is about to remove.
            let mut retained = Vec::new();
            if let Some(tree) = &root.tree {
                let frozen = self.frozen(tree.clone());
                for (_, mut record) in self.gc_history(&root, usize::MAX).await? {
                    let mut deaths = Vec::new();
                    for death in record.deaths {
                        let key = format!(
                            "{}shared-packs/{}",
                            self.inner.prefix,
                            uuid::Uuid::from_bytes(death.pack).simple()
                        );
                        if let Some(object) = frozen.get(&key, gc::MAX_RECORD + 1024).await? {
                            let pack = gc::SharedPack::decode(&self.open_gc(&key, &object.bytes)?)?;
                            if pack.inodes.is_empty() && pack.retirement == Some(death.retirement) {
                                deaths.push(death);
                            }
                        }
                    }
                    record.tree = None;
                    record.unlinked.clear();
                    record.retired_snapshots.clear();
                    record.releases.clear();
                    record.deaths = deaths;
                    if !record.deaths.is_empty() {
                        retained.push(record);
                    }
                }
            }
            let mut history = None;
            for mut record in retained.into_iter().rev() {
                record.previous = history;
                history = Some(self.put_gc("history", record.encode()?).await?);
            }
            root.gc = gc::State {
                history,
                floor: root.generation,
                ..Default::default()
            };
            if self
                .replace_register(
                    &Snapshot {
                        root: old,
                        etag,
                        pin: None,
                    },
                    &root,
                )
                .await?
            {
                // This process is the offline owner; other registrations are
                // fenced and must remount before they can publish again.
                let mut state = self.inner.lease.lock().unwrap();
                state.id = None;
                state.deadline = None;
                state.active.clear();
                state.floor = root.generation;
                return Ok(());
            }
        }
        Err("offline GC root reset conflicted".into())
    }
}
