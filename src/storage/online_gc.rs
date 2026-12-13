//! Per-client reader leases and immutable history. The root CAS fences pin admission and GC.
use super::*;
use crate::format::gc::{self, Client, History, PackDeath, Unlinked};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Default)]
pub(super) struct LeaseState {
    id: Option<[u8; 16]>,
    incarnation: u64,
    deadline: Option<Instant>,
    wall_deadline: Option<u64>,
    etag: Option<String>,
    failed: bool,
    heartbeat: bool,
    active: BTreeMap<u64, (Option<Reference>, usize)>,
    published: BTreeSet<u64>,
    updating: bool,
    admitting: Option<u64>,
    gc_active: bool,
}
pub(crate) struct GcPins {
    pub trees: BTreeMap<u64, Option<Reference>>,
    pub expired: BTreeSet<[u8; 16]>,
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
        self.0.lock().unwrap().updating = false;
    }
}
struct Admission {
    state: Arc<Mutex<LeaseState>>,
    generation: u64,
    confirmed: bool,
}
impl Drop for Admission {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        state.admitting = None;
        if !self.confirmed {
            state.published.remove(&self.generation);
        }
    }
}
/// Pins an entire committed generation, including its snapshot catalog. A file
/// session keeps its original pin even when it refreshes its inode baseline.
pub struct ReaderPin {
    state: Arc<Mutex<LeaseState>>,
    generation: u64,
    incarnation: u64,
    // Keep renewal alive even when the original administrative Volume is gone.
    // Inner's known-root cache explicitly strips pins, so this is acyclic.
    owner: NamespaceStore,
}
impl ReaderPin {
    pub fn check(&self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.incarnation != self.incarnation {
            return Err(stale());
        }
        check(&mut state)
    }
}
impl Drop for ReaderPin {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        if state.incarnation != self.incarnation {
            return;
        }
        if let Some((_, count)) = state.active.get_mut(&self.generation) {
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
    if state.deadline.is_some_and(|d| Instant::now() >= d)
        || state
            .wall_deadline
            .is_some_and(|d| now().map_or(true, |clock| clock >= d))
    {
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
    pub(super) fn pin_key(&self, id: [u8; 16]) -> String {
        format!(
            "{}namespace/pins/{}",
            self.inner.prefix,
            uuid::Uuid::from_bytes(id).simple()
        )
    }
    async fn read_pin(&self, id: [u8; 16]) -> Result<Option<gc::Pin>> {
        let key = self.pin_key(id);
        let Some(object) = self.inner.base.get(&key, gc::MAX_RECORD + 1024).await? else {
            return Ok(None);
        };
        let pin = gc::Pin::decode(&self.open_gc(&key, &object.bytes)?)?;
        if pin.roots.windows(2).any(|roots| roots[0].0 >= roots[1].0)
            || pin.worker_expires > pin.expires
        {
            return Err("invalid GC pin".into());
        }
        for (_, tree) in &pin.roots {
            if let Some(tree) = tree {
                tree.validate(wire::MAX_PAGE)?;
            }
        }
        Ok(Some(pin))
    }
    fn add_pin(&self, state: &mut LeaseState, root: &Root) -> Arc<ReaderPin> {
        let generation = root.generation;
        state
            .active
            .entry(generation)
            .or_insert_with(|| (root.tree.clone(), 0))
            .1 += 1;
        Arc::new(ReaderPin {
            state: self.inner.lease.clone(),
            generation,
            incarnation: state.incarnation,
            owner: self.clone(),
        })
    }
    pub(super) async fn protect(&self, mut snapshot: Snapshot) -> Result<Snapshot> {
        {
            let mut state = self.inner.lease.lock().unwrap();
            check(&mut state)?;
            let generation = snapshot.root.generation;
            if state.admitting != Some(generation)
                && (state.active.contains_key(&generation)
                    || (!state.updating && state.published.contains(&generation)))
            {
                snapshot.pin = Some(self.add_pin(&mut state, &snapshot.root));
                return Ok(snapshot);
            }
        }

        let _refresh = self.inner.lease_refresh.lock().await;
        for _ in 0..ATTEMPTS {
            {
                let mut state = self.inner.lease.lock().unwrap();
                check(&mut state)?;
                if state.published.contains(&snapshot.root.generation) {
                    snapshot.pin = Some(self.add_pin(&mut state, &snapshot.root));
                    return Ok(snapshot);
                }
            }
            // The following root read confirms admission after publishing the pin.
            // The collector only traces older pins matching its captured history,
            // so a provisional entry from a stale root cache cannot retain it.
            let mut admission = Admission {
                state: self.inner.lease.clone(),
                generation: snapshot.root.generation,
                confirmed: false,
            };
            let pin = {
                let mut state = self.inner.lease.lock().unwrap();
                state.admitting = Some(snapshot.root.generation);
                self.add_pin(&mut state, &snapshot.root)
            };
            self.renew_locked().await?;
            let current = self.snapshot("reader_admission").await?;
            self.validate_client(&current.root)?;
            if snapshot.root.generation >= current.root.gc.floor {
                if snapshot.root.generation == current.root.generation {
                    snapshot = current;
                }
                admission.confirmed = true;
                snapshot.pin = Some(pin);
                return Ok(snapshot);
            }
            drop(pin);
            snapshot = current;
        }
        Err("reader admission retry budget exhausted".into())
    }
    fn start_reader_heartbeat(&self) {
        let mut state = self.inner.lease.lock().unwrap();
        if state.heartbeat {
            return;
        }
        state.heartbeat = true;
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(30)).await;
                let Some(inner) = weak.upgrade() else { break };
                let owner = NamespaceStore { inner };
                if let Err(e) = owner.renew_existing_reader().await {
                    log::warn!("online GC pin renewal failed: {e}");
                    if owner.check_lease().is_err() {
                        break;
                    }
                }
            }
        });
    }
    pub(crate) async fn renew_existing_reader(&self) -> Result<bool> {
        let _refresh = self.inner.lease_refresh.lock().await;
        if self.inner.lease.lock().unwrap().deadline.is_none() {
            return Ok(false);
        }
        self.renew_locked().await?;
        Ok(true)
    }
    // The refresh mutex serializes changes to the published root set. New
    // readers cannot revive a root being removed by an in-flight heartbeat.
    async fn renew_locked(&self) -> Result<()> {
        let started = Instant::now();
        let clock = now()?;
        let expires = clock
            .checked_add(gc::LEASE_SECONDS)
            .ok_or("lease clock overflow")?;
        let (id, expected, registered, record) = {
            let mut state = self.inner.lease.lock().unwrap();
            check(&mut state)?;
            let id = match state.id {
                Some(id) => id,
                None => crypto::random_uuid()?,
            };
            let record = gc::Pin {
                expires,
                worker_expires: if state.gc_active { expires } else { 0 },
                roots: state
                    .active
                    .iter()
                    .map(|(g, (tree, _))| (*g, tree.clone()))
                    .collect(),
            };
            if record.roots.len() > gc::MAX_ITEMS {
                return Err("online GC pinned root limit".into());
            }
            state.updating = true;
            (id, state.etag.clone(), state.deadline.is_some(), record)
        };
        let _renewal = Renewal(self.inner.lease.clone());
        let key = self.pin_key(id);
        let bytes = self.seal_gc(&key, &record.encode()?)?;
        let etag = match self
            .inner
            .base
            .put(&key, bytes, expected.as_deref())
            .await?
        {
            PutResult::Applied(etag) => etag,
            PutResult::Conflict => {
                self.inner.lease.lock().unwrap().failed = true;
                return Err(stale());
            }
        };
        // Record the ETag before further I/O so a transport/cancellation during
        // admission cannot make a later heartbeat use the obsolete ETag.
        {
            let mut state = self.inner.lease.lock().unwrap();
            state.id = Some(id);
            state.etag = Some(etag);
            state.published.clear();
        }
        if !registered {
            self.register_pin(id).await?;
        }
        let lease = gc::LEASE_SECONDS - 2 * gc::CLOCK_MARGIN;
        let mut state = self.inner.lease.lock().unwrap();
        check(&mut state)?;
        if started.elapsed() >= Duration::from_secs(lease) || now()? >= clock + lease {
            state.failed = true;
            return Err(stale());
        }
        state.deadline = Some(started + Duration::from_secs(lease));
        state.wall_deadline = Some(clock + lease);
        state.published.extend(record.roots.iter().map(|(g, _)| *g));
        drop(state);
        self.start_reader_heartbeat();
        Ok(())
    }
    async fn register_pin(&self, id: [u8; 16]) -> Result<()> {
        for _ in 0..ATTEMPTS {
            let snapshot = self.snapshot("reader_register").await?;
            let mut root = snapshot.root.clone();
            if root.gc.clients.iter().any(|c| c.id == id) {
                return Ok(());
            }
            let mut expired = BTreeSet::new();
            if root.gc.clients.len() >= gc::MAX_CLIENTS {
                expired = self.gc_pins(&root, usize::MAX).await?.expired;
                root.gc
                    .clients
                    .retain(|client| !expired.contains(&client.id));
                if root.gc.clients.len() >= gc::MAX_CLIENTS {
                    return Err("online GC client registry full".into());
                }
            }
            root.gc.clients.push(Client { id });
            if self.replace_register(&snapshot, &root).await? {
                for id in expired {
                    if let Err(e) = self.inner.base.delete(&self.pin_key(id)).await {
                        log::debug!("expired pin cleanup deferred to offline GC: {e}");
                    }
                }
                return Ok(());
            }
        }
        Err("reader registration CAS retry budget exhausted".into())
    }
    pub(crate) async fn renew_reader_fence(&self) -> Result<()> {
        let _refresh = self.inner.lease_refresh.lock().await;
        self.renew_locked().await
    }
    pub(crate) async fn release_idle_reader_fence(&self) -> Result<bool> {
        let _refresh = self.inner.lease_refresh.lock().await;
        let id = {
            let mut state = self.inner.lease.lock().unwrap();
            if !state.active.is_empty() {
                return Ok(false);
            }
            let Some(id) = state.id else { return Ok(false) };
            state.updating = true;
            id
        };
        let _release = Renewal(self.inner.lease.clone());
        for _ in 0..ATTEMPTS {
            let snapshot = self.snapshot("reader_release").await?;
            let mut root = snapshot.root.clone();
            root.gc.clients.retain(|c| c.id != id);
            if root.gc.worker.as_ref().is_some_and(|w| w.id == id) {
                root.gc.worker = None;
            }
            if snapshot.root.gc.clients.len() == root.gc.clients.len()
                || self.replace_register(&snapshot, &root).await?
            {
                {
                    let mut state = self.inner.lease.lock().unwrap();
                    state.id = None;
                    state.etag = None;
                    state.deadline = None;
                    state.wall_deadline = None;
                    state.published.clear();
                }
                self.inner.base.delete(&self.pin_key(id)).await?;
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
    pub(crate) async fn gc_pins(&self, root: &Root, limit: usize) -> Result<GcPins> {
        let clock = now()?;
        let mut trees = BTreeMap::new();
        let mut expired = BTreeSet::new();
        for client in &root.gc.clients {
            if let Some(pin) = self.read_pin(client.id).await?
                && pin.expires.saturating_add(gc::CLOCK_MARGIN) >= clock
            {
                for (generation, tree) in pin.roots {
                    if generation >= root.generation {
                        continue;
                    }
                    if trees
                        .insert(generation, tree.clone())
                        .is_some_and(|old| old != tree)
                    {
                        return Err("conflicting GC pinned trees".into());
                    }
                    if trees.len() > limit {
                        return Err("GC pinned tree limit".into());
                    }
                }
            } else {
                expired.insert(client.id);
            }
        }
        Ok(GcPins { trees, expired })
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
            if let Some(worker) = &root.gc.worker
                && worker.id != id
            {
                let expires = self
                    .read_pin(worker.id)
                    .await?
                    .map_or(worker.expires, |pin| worker.expires.max(pin.worker_expires));
                if expires.saturating_add(gc::CLOCK_MARGIN) >= now()? {
                    return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock).into());
                }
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
            // A newly admitted reader may use the captured generation or
            // later. Older views must already have published their pin.
            root.gc.floor = root.generation;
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
        expired_pins: &BTreeSet<[u8; 16]>,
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
        let keys: Vec<_> = keys
            .iter()
            .cloned()
            .chain(expired_pins.iter().map(|id| self.pin_key(*id)))
            .collect();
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
        // Keep new client registrations and commits while publishing the
        // captured plan. The admission floor already fences older views.
        for _ in 0..ATTEMPTS {
            let (fresh, etag) = self.gc_root().await?;
            let clock = now()?;
            if fresh.gc.worker.as_ref().map(|w| w.id) != root.gc.worker.as_ref().map(|w| w.id)
                || fresh.gc.scanning != root.gc.scanning
                || fresh.gc.archives != root.gc.archives
                || fresh.gc.pending.is_some()
                || fresh.gc.floor != root.gc.floor
            {
                return Ok(false);
            }
            let mut updated = fresh.clone();
            updated.gc.archives = previous.clone().into_iter().collect();
            updated.gc.scanning = None;
            updated.gc.last_collection = clock;
            updated.gc.pending = pending.clone();
            self.check_lease()?;
            updated.gc.clients.retain(|c| !expired_pins.contains(&c.id));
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
            "namespace/pins/",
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
                state.incarnation = state.incarnation.wrapping_add(1);
                state.etag = None;
                state.wall_deadline = None;
                state.published.clear();
                return Ok(());
            }
        }
        Err("offline GC root reset conflicted".into())
    }
}
