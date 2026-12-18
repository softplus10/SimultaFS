//! Immutable ciphertext revisions and a single encrypted namespace CAS register.
//! Only the root register publishes metadata; object/page uploads are preparatory.
#[cfg(test)]
static TEST_KEYS: std::sync::LazyLock<Mutex<BTreeMap<String, String>>> =
    std::sync::LazyLock::new(Default::default);
#[cfg(test)]
fn note_test_key(key: &str, label: String) {
    TEST_KEYS.lock().unwrap().insert(key.to_owned(), label);
}
/// Resolve opaque addresses only for mock transport fault injection and metrics.
#[cfg(test)]
pub(crate) fn test_key(key: &str) -> String {
    TEST_KEYS
        .lock()
        .unwrap()
        .get(key)
        .cloned()
        .unwrap_or_else(|| key.to_owned())
}
use super::{
    BoxFuture, ObjectStore,
    metadata_cache::MetadataCache,
    s3::{ConnectionError, ListedObject, ObjectPage, PutResult, StoredObject},
};
use crate::{
    crypto::{self, SecretKey},
    format::{
        header::Algorithm,
        namespace::{self as wire, Child, Entry, Page, Reference, Root},
    },
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

fn stale_view() -> std::io::Error {
    std::io::Error::from_raw_os_error(libc::ESTALE)
}

const ATTEMPTS: usize = 64;

fn flock_lease(leases: &[wire::FlockLease], session: [u8; 16]) -> Option<u64> {
    leases
        .binary_search_by_key(&session, |lease| lease.session)
        .ok()
        .map(|index| leases[index].expires)
}
const MAX_READS: usize = 4096;
pub(crate) const MAX_WRITES: usize = 1024;
const MAX_INVENTORY: usize = crate::format::gc::DEFAULT_MAX_OBJECTS as usize;
const MAX_STAGED: usize = 32 * 1024 * 1024;
type Result<T> = std::result::Result<T, ConnectionError>;
type PageCacheKey = (u64, [u8; 16], u32, Vec<u8>);
#[derive(Default)]
struct PageCache {
    entries: VecDeque<(PageCacheKey, Arc<Page>)>,
    bytes: usize,
}
impl PageCache {
    fn get(&mut self, key: &PageCacheKey) -> Option<Arc<Page>> {
        let index = self.entries.iter().position(|(k, _)| k == key)?;
        let entry = self.entries.remove(index)?;
        let page = entry.1.clone();
        self.entries.push_back(entry);
        Some(page)
    }
    fn insert(&mut self, key: PageCacheKey, page: Arc<Page>) {
        if let Some(index) = self.entries.iter().position(|(k, _)| k == &key) {
            let old = self.entries.remove(index).unwrap();
            self.bytes -= old.0.2 as usize;
        }
        // Keep the previous worst-case encoded-byte budget, but allow small
        // metadata pages to survive large scans instead of evicting at 128 items.
        while self.entries.len() >= 4096 || self.bytes + key.2 as usize > 8 * 1024 * 1024 {
            let Some(old) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= old.0.2 as usize;
        }
        self.bytes += key.2 as usize;
        self.entries.push_back((key, page));
    }
}
#[path = "object_name.rs"]
mod object_name;
pub(crate) use object_name::{Kind, pack_epoch};
type Prepared = crate::btree::Prepared<tree::Metadata>;
#[path = "delta_index.rs"]
mod delta_index;
#[path = "online_gc.rs"]
mod online_gc;
#[path = "rc.rs"]
mod rc;
#[path = "rc_rebuild.rs"]
mod rc_rebuild;
#[path = "rc_tree.rs"]
mod rc_tree;
pub(crate) use online_gc::{Census, GcContention};
pub(crate) use rc_rebuild::Rebuild;
#[path = "reservation.rs"]
mod reservation;
pub(crate) use rc::Checkpoint;
pub(crate) use reservation::UploadEpochExpired;
#[path = "orphan_gc.rs"]
mod orphan_gc;
pub use orphan_gc::OrphanGcReport;
#[path = "metadata_tree.rs"]
mod tree;
type Changes = BTreeMap<String, Option<Entry>>;
type PageUploads = tokio::task::JoinSet<Result<()>>;
/// Identifies a failed immutable revision before any root publication. Batched
/// independent files may fail this member without retrying it or losing others.
#[derive(Debug)]
pub(crate) struct RevisionUploadFailure {
    pub key: String,
    source: ConnectionError,
}
impl std::fmt::Display for RevisionUploadFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.source.fmt(f)
    }
}
impl std::error::Error for RevisionUploadFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}
#[derive(Default)]
struct Counters {
    commits: AtomicU64,
    cas_conflicts: AtomicU64,
    read_conflicts: AtomicU64,
    rebases: AtomicU64,
}
#[derive(Clone, Copy, Debug, Default)]
pub struct Metrics {
    pub commits: u64,
    pub cas_conflicts: u64,
    pub read_conflicts: u64,
    pub rebases: u64,
}
struct Inner {
    base: Arc<dyn ObjectStore>,
    prefix: String,
    fs: [u8; 16],
    names: object_name::ObjectNameKey,
    key: SecretKey,
    suite: Algorithm,
    metrics: Counters,
    pages: Mutex<PageCache>,
    page_loads: Mutex<BTreeMap<PageCacheKey, Weak<tokio::sync::Mutex<()>>>>,
    values: Mutex<MetadataCache>,
    known_root: Mutex<Option<(Snapshot, std::time::Instant)>>,
    read_cache_ms: AtomicU64,
    read_refresh: tokio::sync::Mutex<()>,
    reservations: reservation::Reservations,
}
#[derive(Clone)]
pub struct NamespaceStore {
    target_objects: u64,
    inner: Arc<Inner>,
}
#[derive(Clone)]
struct Snapshot {
    root: Root,
    etag: String,
}
#[derive(Clone)]
struct Value {
    object: StoredObject,
    reference: Reference,
    /// A prepared ID: external ciphertext is durable; embedded ciphertext is
    /// published only with its leaf and needs no independent object.
    uploaded: bool,
    journaled: bool,
}
#[derive(Clone, Default)]
struct Staging {
    reads: BTreeMap<String, Option<Reference>>,
    flock_reads: BTreeMap<[u8; 16], Option<u64>>,
    flock_create: Option<(wire::FlockLease, u64)>,
    writes: BTreeMap<String, Option<Arc<Value>>>,
    bytes: usize,
    full_scan: bool,
    gc_scan: Option<Reference>,
    release_origin: Option<u64>,
    delete_budget: usize,
    data_deletes: BTreeMap<String, Option<String>>,
    closed: bool,
    // Only consumed by successful publication replies. If a CAS is retried,
    // replace this with the precise tree associated with the next receipt.
    publication_tree: Option<Reference>,
    rc_packs: BTreeMap<[u8; 16], (i64, bool)>,
    rc_inodes: BTreeMap<[u8; 16], u32>,
    deaths: BTreeMap<[u8; 16], (u64, [u8; 16])>,
    unlinked: BTreeMap<[u8; 16], String>,
    retired_snapshots: Vec<u64>,
    releases: Vec<Reference>,
}
pub(crate) struct Savepoint(Staging);
#[derive(Debug)]
pub(crate) struct TransactionLimit(&'static str);
impl std::fmt::Display for TransactionLimit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}
impl std::error::Error for TransactionLimit {}
pub struct Transaction {
    owner: NamespaceStore,
    snapshot: Snapshot,
    id: [u8; 16],
    stage: Mutex<Staging>,
    workspace: bool,
}
impl Transaction {
    pub(crate) fn create_flock_lease(&self, lease: wire::FlockLease, clock: u64) {
        self.stage.lock().unwrap().flock_create = Some((lease, clock));
    }
    pub(crate) fn is_workspace(&self) -> bool {
        self.workspace
    }
    pub(crate) fn generation(&self) -> u64 {
        self.snapshot.root.generation
    }
    pub(crate) fn savepoint(&self) -> Savepoint {
        Savepoint(self.stage.lock().unwrap().clone())
    }
    pub(crate) fn restore(&self, point: Savepoint) {
        *self.stage.lock().unwrap() = point.0;
    }
    pub(crate) fn changes_since(&self, point: &Savepoint) -> Vec<String> {
        let stage = self.stage.lock().unwrap();
        stage
            .writes
            .keys()
            .chain(point.0.writes.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter(|key| {
                let token = |s: &Staging| {
                    s.writes
                        .get(*key)
                        .map(|v| v.as_ref().map(|v| v.reference.id))
                };
                token(&stage) != token(&point.0)
            })
            .map(|key| format!("{}{}", self.owner.inner.prefix, key))
            .collect()
    }
    pub(crate) fn has_changes(&self) -> bool {
        let stage = self.stage.lock().unwrap();
        !stage.writes.is_empty() || !stage.data_deletes.is_empty()
    }

    /// Jitter preparations after contention, without delaying a failed lookup.
    pub(crate) async fn backoff(&self, cost: std::time::Duration) {
        let window = (cost.as_millis() as u64).saturating_mul(2).clamp(20, 500);
        let entropy = u64::from_le_bytes(self.id[..8].try_into().unwrap());
        tokio::time::sleep(std::time::Duration::from_millis(3 + entropy % window)).await;
    }
}
impl NamespaceStore {
    pub(crate) async fn update_flock_leases<T>(
        &self,
        mut change: impl FnMut(&mut Vec<wire::FlockLease>, u64) -> (T, bool),
    ) -> Result<T> {
        for _ in 0..ATTEMPTS {
            let snapshot = self.snapshot("flock_control").await?;
            let mut root = snapshot.root.clone();
            let (result, changed) = change(&mut root.flock_leases, online_gc::now()?);
            if !changed || self.replace_register(&snapshot, &root).await? {
                return Ok(result);
            }
        }
        Err("flock control CAS retry budget exhausted".into())
    }
    pub fn new(
        base: Arc<dyn ObjectStore>,
        prefix: String,
        fs: [u8; 16],
        key: SecretKey,
        suite: Algorithm,
    ) -> Self {
        Self {
            target_objects: crate::format::header::GcPolicy::DEFAULT.target_objects,
            inner: Arc::new(Inner {
                base,
                prefix,
                fs,
                names: object_name::ObjectNameKey::new(&key, &fs),
                key,
                suite,
                metrics: Counters::default(),
                pages: Mutex::default(),
                page_loads: Mutex::default(),
                values: Mutex::new(MetadataCache::with_entries(4096)),
                known_root: Mutex::default(),
                read_cache_ms: AtomicU64::new(0),
                read_refresh: tokio::sync::Mutex::default(),
                reservations: Default::default(),
            }),
        }
    }
    pub(crate) fn with_epoch_target(mut self, target: u64) -> Self {
        self.target_objects = target;
        self
    }
    /// Start offline integrity scans with cold immutable caches.
    pub fn with_empty_caches(&self) -> Self {
        Self::new(
            self.inner.base.clone(),
            self.inner.prefix.clone(),
            self.inner.fs,
            SecretKey::from_bytes(self.inner.key.0),
            self.inner.suite.clone(),
        )
        .with_epoch_target(self.target_objects)
    }
    #[cfg(test)]
    pub(crate) fn evict_value_cache(&self) {
        *self.inner.values.lock().unwrap() = MetadataCache::with_entries(4096);
    }
    #[cfg(test)]
    pub(crate) async fn physical_name(&self, key: &str) -> Result<String> {
        let relative = self.relative(key)?;
        let root = self.snapshot("maintenance").await?;
        let reference = self
            .lookup(&root.root, relative)
            .await?
            .ok_or("logical metadata missing")?;
        if self
            .lookup_entry(&root.root, relative)
            .await?
            .unwrap()
            .inline
            .is_empty()
        {
            return Ok(self.value_key(relative, &reference));
        }
        let mut reference = root.root.tree.unwrap();
        let mut context = Vec::new();
        loop {
            let page = self.page(&reference, &context).await?;
            match page.as_ref() {
                Page::Leaf(_) => return Ok(self.page_key(&reference)),
                Page::Branch(children) => {
                    let i = children
                        .partition_point(|c| c.first.as_str() <= relative)
                        .saturating_sub(1);
                    context = children[i].context();
                    reference = children[i].page.clone();
                }
            }
        }
    }
    pub fn frozen(&self, tree: Reference) -> Arc<dyn ObjectStore> {
        Arc::new(Frozen {
            owner: self.clone(),
            snapshot: Snapshot {
                root: Root {
                    generation: 0,
                    tree: Some(tree),
                    recent: vec![],
                    gc: Default::default(),
                    flock_leases: Vec::new(),
                },
                etag: String::new(),
            },
        })
    }
    pub fn metrics(&self) -> Metrics {
        let m = &self.inner.metrics;
        Metrics {
            commits: m.commits.load(Ordering::Relaxed),
            cas_conflicts: m.cas_conflicts.load(Ordering::Relaxed),
            read_conflicts: m.read_conflicts.load(Ordering::Relaxed),
            rebases: m.rebases.load(Ordering::Relaxed),
        }
    }
    fn root_key(&self) -> String {
        format!("{}namespace/root", self.inner.prefix)
    }
    pub(crate) fn page_key(&self, r: &Reference) -> String {
        self.address(Kind::Page, r.epoch, r.id)
    }
    fn value_key(&self, key: &str, r: &Reference) -> String {
        let name = self.address(
            if key.starts_with("packs/") {
                Kind::Journal
            } else {
                Kind::Value
            },
            r.epoch,
            r.attempt.unwrap_or(r.id),
        );
        #[cfg(test)]
        note_test_key(
            &name,
            format!(
                "/namespace/objects/{}.",
                crate::crypto::naming::route_hmac(key).unwrap_or(key)
            ),
        );
        name
    }
    fn journal_pack(&self, key: &str) -> bool {
        key.strip_prefix(&self.inner.prefix)
            .and_then(|s| s.strip_prefix("packs/"))
            .is_some_and(|s| {
                s.len() == 32 && s.starts_with("00000000") && self.pack_id(key).is_some()
            })
    }
    fn relative<'a>(&self, key: &'a str) -> Result<&'a str> {
        let relative = key
            .strip_prefix(&self.inner.prefix)
            .ok_or("key outside namespace volume")?;
        if relative.is_empty() || relative.len() > 1024 || relative.starts_with("namespace/") {
            return Err("invalid logical metadata key".into());
        }
        Ok(relative)
    }
    fn direct(&self, key: &str) -> bool {
        key == format!("{}header", self.inner.prefix)
            || (key.starts_with(&format!("{}packs/", self.inner.prefix)) && !self.journal_pack(key))
    }
    pub async fn initialize(&self) -> Result<()> {
        let root = Root {
            generation: 0,
            tree: None,
            recent: vec![],
            gc: crate::format::gc::State {
                epoch_started: online_gc::now()?,
                ..Default::default()
            },
            flock_leases: Vec::new(),
        };
        let bytes = wire::seal(
            &self.inner.key,
            &self.inner.fs,
            &self.root_key(),
            &self.inner.suite,
            &root.encode()?,
            true,
        )?;
        if !self
            .replace_gc(crate::format::gc::GcRoot::default(), None)
            .await?
        {
            return Err("GC root already initialized".into());
        }
        match self.inner.base.put(&self.root_key(), bytes, None).await? {
            PutResult::Applied(_) => Ok(()),
            PutResult::Conflict => Err("namespace already initialized".into()),
        }
    }
    async fn snapshot(&self, site: &'static str) -> Result<Snapshot> {
        let _trace = crate::request_trace::root_read(site);
        let checked_at = std::time::Instant::now();
        let name = self.root_key();
        let object = self
            .inner
            .base
            .get(&name, wire::MAX_PAGE + 256)
            .await?
            .ok_or("namespace root missing")?;
        let plain = wire::open(&self.inner.key, &self.inner.fs, &name, &object.bytes, true)?;
        let snapshot = Snapshot {
            root: Root::decode(&plain)?,
            etag: object.etag,
        };
        self.remember_root(snapshot.clone(), checked_at);
        Ok(snapshot)
    }
    /// The tree published by the latest root.
    pub async fn committed_tree(&self) -> Result<Option<Reference>> {
        Ok(self.snapshot("maintenance").await?.root.tree)
    }
    pub async fn begin(&self) -> Result<Arc<Transaction>> {
        let snapshot = self.snapshot("begin").await?;
        Ok(Arc::new(Transaction {
            owner: self.clone(),
            snapshot,
            id: crypto::random_uuid()?,
            stage: Mutex::default(),
            workspace: false,
        }))
    }
    fn remember_root(&self, snapshot: Snapshot, checked_at: std::time::Instant) {
        let mut known = self.inner.known_root.lock().unwrap();
        if known.as_ref().is_none_or(|(old, at)| {
            (old.root.generation, old.root.gc.control)
                < (snapshot.root.generation, snapshot.root.gc.control)
                || ((old.root.generation, old.root.gc.control)
                    == (snapshot.root.generation, snapshot.root.gc.control)
                    && *at <= checked_at)
        }) {
            *known = Some((snapshot, checked_at));
        }
    }
    /// Opt-in bounded staleness for ordinary metadata reads. Writes/guards and
    /// offline administration bypass this policy. Cache hits never renew age.
    pub fn set_read_cache_ttl(&self, ttl: std::time::Duration) -> Result<()> {
        if ttl > std::time::Duration::from_secs(300) {
            return Err("metadata cache TTL must be 0..300 seconds".into());
        }
        self.inner
            .read_cache_ms
            .store(ttl.as_millis().try_into()?, Ordering::Relaxed);
        Ok(())
    }
    pub(crate) fn read_cache_ttl(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.inner.read_cache_ms.load(Ordering::Relaxed))
    }
    fn cached_read_root(&self) -> Option<Snapshot> {
        let millis = self.inner.read_cache_ms.load(Ordering::Relaxed);
        if millis == 0 {
            return None;
        }
        self.inner
            .known_root
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(_, at)| at.elapsed() < std::time::Duration::from_millis(millis))
            .map(|(snapshot, _)| snapshot.clone())
    }
    async fn read_snapshot(&self, site: &'static str) -> Result<Snapshot> {
        if let Some(snapshot) = self.cached_read_root() {
            return Ok(snapshot);
        }
        if self.inner.read_cache_ms.load(Ordering::Relaxed) == 0 {
            return self.snapshot(site).await;
        }
        // Gather concurrent expiry readers behind one refresh, without blocking
        // fresh write validation or returning an expired cache on refresh errors.
        let _refresh = self.inner.read_refresh.lock().await;
        if let Some(snapshot) = self.cached_read_root() {
            return Ok(snapshot);
        }
        self.snapshot(site).await
    }
    pub(crate) async fn metadata_read_view(&self) -> Result<Arc<dyn ObjectStore>> {
        Ok(Arc::new(Frozen {
            owner: self.clone(),
            snapshot: self.read_snapshot("read_view").await?,
        }))
    }
    /// Only for writes whose success is validated by CAS. Failed preconditions
    /// must guard the entire root, then retry fresh if that guard changes.
    pub(crate) async fn begin_optimistic(&self) -> Result<Arc<Transaction>> {
        let known = self.inner.known_root.lock().unwrap().clone();
        match known {
            Some((snapshot, _)) => Ok(Arc::new(Transaction {
                owner: self.clone(),
                snapshot,
                id: crypto::random_uuid()?,
                stage: Mutex::default(),
                workspace: false,
            })),
            None => self.begin().await,
        }
    }
    /// Fresh immutable read view; no per-inode read-set bound and no write escape.
    pub(crate) async fn read_view(&self) -> Result<Arc<dyn ObjectStore>> {
        Ok(Arc::new(Frozen {
            owner: self.clone(),
            snapshot: self.snapshot("read_view").await?,
        }))
    }
    fn cache_key(&self, key: &str, r: &Reference) -> String {
        if r.len > 0 && r.len as usize <= wire::MAX_INLINE {
            format!("inline/{}/{}/{}", r.epoch, r.etag(), key)
        } else {
            self.value_key(key, r)
        }
    }
    fn cache_inline(&self, page: &Page) {
        if let Page::Leaf(entries) = page {
            let mut cache = self.inner.values.lock().unwrap();
            for entry in entries {
                if !entry.inline.is_empty() {
                    let key = self.cache_key(&entry.key, &entry.value);
                    if cache.get(&key, entry.inline.len()).is_none() {
                        cache.insert(&key, &entry.inline, &entry.value.etag());
                    }
                }
            }
        }
    }
    async fn page(&self, r: &Reference, path: &[u8]) -> Result<Arc<Page>> {
        let cache_key = (r.epoch, r.id, r.len, Vec::new());
        let cached = self.inner.pages.lock().unwrap().get(&cache_key);
        if let Some(page) = cached {
            page.validate_context(path)?;
            return Ok(page);
        }
        let load = {
            let mut loads = self.inner.page_loads.lock().unwrap();
            if loads.len() >= 4096 {
                loads.retain(|_, value| value.strong_count() > 0);
            }
            match loads.get(&cache_key).and_then(Weak::upgrade) {
                Some(load) => load,
                None => {
                    let load = Arc::new(tokio::sync::Mutex::new(()));
                    loads.insert(cache_key.clone(), Arc::downgrade(&load));
                    load
                }
            }
        };
        let _load = load.lock().await;
        let cached = self.inner.pages.lock().unwrap().get(&cache_key);
        if let Some(page) = cached {
            page.validate_context(path)?;
            return Ok(page);
        }
        let key = self.page_key(r);
        let object = self
            .inner
            .base
            .get_immutable(&key, wire::MAX_PAGE + 256)
            .await?
            .ok_or_else(stale_view)?;

        let bytes = wire::open(&self.inner.key, &self.inner.fs, &key, &object.bytes, false)?;
        if bytes.len() != r.len as usize {
            return Err("namespace page length mismatch".into());
        }
        let page = Arc::new(Page::decode(&bytes, path)?);
        self.cache_inline(&page);
        let mut cache = self.inner.pages.lock().unwrap();
        cache.insert(cache_key, page.clone());
        Ok(page)
    }
    async fn object(
        &self,
        root: &Root,
        key: &str,
        r: &Reference,
        limit: usize,
    ) -> Result<Option<StoredObject>> {
        if r.len as usize > limit {
            return Err("S3 object exceeds read limit".into());
        }
        // The authenticated root selects an immutable revision. Unlike
        // namespace/root, this ciphertext needs no conditional GET on reuse.
        let name = self.cache_key(key, r);
        if let Some(object) = self.inner.values.lock().unwrap().get(&name, limit) {
            if object.bytes.len() != r.len as usize {
                return Err("namespace object length mismatch".into());
            }
            return Ok(Some((*object).clone()));
        }
        // Embedded ciphertext is authoritative even after both caches evict it.
        // It has no external revision object. Resolve it from this exact tree.
        if r.len > 0 && r.len as usize <= wire::MAX_INLINE {
            let entry = self.lookup_entry(root, key).await?.ok_or_else(stale_view)?;
            if entry.value != *r {
                return Err("namespace revision mismatch".into());
            }
            if !entry.inline.is_empty() {
                let etag = r.etag();
                self.inner
                    .values
                    .lock()
                    .unwrap()
                    .insert(&name, &entry.inline, &etag);
                return Ok(Some(StoredObject {
                    bytes: entry.inline,
                    etag,
                }));
            }
        }
        let object = self
            .inner
            .base
            .get_immutable(&name, limit)
            .await?
            .ok_or_else(stale_view)?;
        if object.bytes.len() != r.len as usize {
            return Err("namespace object length mismatch".into());
        }
        let etag = r.etag();
        self.inner
            .values
            .lock()
            .unwrap()
            .insert(&name, &object.bytes, &etag);
        Ok(Some(StoredObject {
            bytes: object.bytes,
            etag,
        }))
    }
    async fn visit_entries(
        &self,
        root: &Root,
        prefix: &str,
        limit: usize,
        visit: &mut (dyn FnMut(ListedObject) -> Result<()> + Send),
    ) -> Result<usize> {
        let scan_limit = limit.max(MAX_INVENTORY);
        let mut entries = 0;
        let mut todo: Vec<_> = root.tree.clone().into_iter().map(|r| (r, vec![])).collect();
        let mut visited = BTreeSet::new();
        let mut scanned = 0usize;
        while let Some((reference, path)) = todo.pop() {
            if !visited.insert((reference.epoch, reference.id)) || visited.len() > scan_limit {
                return Err("namespace inventory page limit or repeated page".into());
            }
            match self.page(&reference, &path).await?.as_ref() {
                Page::Leaf(values) => {
                    for entry in values {
                        scanned += 1;
                        if scanned > scan_limit {
                            return Err("namespace inventory object scan limit exceeded".into());
                        }
                        if !format!("{}{}", self.inner.prefix, entry.key).starts_with(prefix) {
                            continue;
                        }
                        if entries >= limit {
                            return Err("namespace inventory object limit exceeded".into());
                        }
                        entries += 1;
                        visit(ListedObject {
                            key: format!("{}{}", self.inner.prefix, entry.key),
                            etag: entry.value.etag(),
                            size: u64::from(entry.value.len),
                        })?;
                    }
                }
                Page::Branch(children) => {
                    for c in children {
                        let p = c.context();
                        todo.push((c.page.clone(), p));
                    }
                }
            }
        }
        Ok(entries)
    }
    /// Logical metadata of one immutable tree; reuse a separately listed pack inventory.
    pub(crate) async fn tree_inventory(
        &self,
        tree: &Reference,
        prefix: &str,
        limit: usize,
        visit: &mut (dyn FnMut(ListedObject) -> Result<()> + Send),
    ) -> Result<()> {
        let root = Root {
            generation: 0,
            tree: Some(tree.clone()),
            recent: vec![],
            gc: Default::default(),
            flock_leases: Vec::new(),
        };
        self.visit_entries(&root, prefix, limit, visit).await?;
        Ok(())
    }
    async fn inventory(
        &self,
        snapshot: &Snapshot,
        prefix: &str,
        limit: usize,
    ) -> Result<ObjectPage> {
        let mut objects = Vec::new();
        self.visit_inventory(snapshot, prefix, limit, &mut |o| {
            objects.push(o);
            Ok(())
        })
        .await?;
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(ObjectPage {
            objects,
            next: None,
        })
    }
    async fn visit_inventory(
        &self,
        snapshot: &Snapshot,
        prefix: &str,
        limit: usize,
        visit: &mut (dyn FnMut(ListedObject) -> Result<()> + Send),
    ) -> Result<()> {
        let mut count = self
            .visit_entries(&snapshot.root, prefix, limit, visit)
            .await?;
        // Delimiter-aware providers never enumerate the retired namespace subtree.
        // Keep foreign-object accounting by descending every other physical directory.
        let excluded = format!("{}namespace/", self.inner.prefix);
        let mut directories = vec![prefix.to_owned()];
        let mut seen = BTreeSet::from([prefix.to_owned()]);
        while let Some(directory) = directories.pop() {
            if directory.starts_with(&excluded) {
                continue;
            }
            let mut token = None;
            loop {
                let listing = self
                    .inner
                    .base
                    .list_directory(&directory, token.as_deref())
                    .await?;
                for child in listing.prefixes {
                    if child.starts_with(&excluded) {
                        continue;
                    }
                    if !child.starts_with(&directory)
                        || child == directory
                        || seen.len() >= limit.max(MAX_INVENTORY)
                        || !seen.insert(child.clone())
                    {
                        return Err(
                            "namespace physical inventory directory limit or repeated prefix"
                                .into(),
                        );
                    }
                    directories.push(child);
                }
                for object in listing.page.objects {
                    if object.key.starts_with(&excluded) {
                        continue;
                    }
                    if !object.key.starts_with(&directory) {
                        return Err("namespace physical inventory key outside prefix".into());
                    }
                    if count >= limit {
                        return Err("namespace inventory object limit exceeded".into());
                    }
                    count += 1;
                    visit(object)?;
                }
                match listing.page.next {
                    Some(next) if Some(&next) != token.as_ref() => token = Some(next),
                    Some(_) => {
                        return Err(
                            "namespace physical inventory pagination did not advance".into()
                        );
                    }
                    None => break,
                }
            }
        }
        Ok(())
    }
    async fn validate_reads(
        &self,
        snapshot: &Snapshot,
        transaction: &Transaction,
        reads: &BTreeMap<String, Option<Reference>>,
        full_scan: bool,
    ) -> Result<bool> {
        if transaction
            .stage
            .lock()
            .unwrap()
            .gc_scan
            .as_ref()
            .is_some_and(|scan| snapshot.root.gc.scanning.as_ref() != Some(scan))
        {
            return Ok(false);
        }
        if transaction.snapshot.root.generation < snapshot.root.gc.floor {
            return Ok(false);
        }
        if transaction
            .stage
            .lock()
            .unwrap()
            .flock_reads
            .iter()
            .any(|(session, expected)| {
                flock_lease(&snapshot.root.flock_leases, *session) != *expected
            })
        {
            return Ok(false);
        }
        let mut valid = !full_scan
            || (snapshot.root.generation == transaction.snapshot.root.generation
                && snapshot.root.tree == transaction.snapshot.root.tree);
        if valid && !full_scan {
            for (key, expected) in reads {
                if self.lookup(&snapshot.root, key).await? != *expected {
                    valid = false;
                    break;
                }
            }
        }
        if !valid {
            self.inner
                .metrics
                .read_conflicts
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(valid)
    }
    /// Publish staged metadata atomically. False means the read set changed and
    /// the complete high-level operation must rerun against a fresh snapshot.
    pub async fn commit(&self, transaction: &Transaction) -> Result<bool> {
        if transaction.workspace {
            return Err("local workspace must be published through its durable journal".into());
        }
        if !Arc::ptr_eq(&self.inner, &transaction.owner.inner) {
            return Err("transaction belongs to another namespace".into());
        }
        let (reads, writes, full_scan, data_deletes, flock_create) = {
            let mut s = transaction.stage.lock().unwrap();
            if s.closed {
                return Err("namespace transaction already closed".into());
            }
            s.closed = true;
            (
                s.reads.clone(),
                s.writes
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            v.as_ref().map(|v| {
                                (
                                    v.reference.clone(),
                                    v.journaled,
                                    (!v.uploaded
                                        && (v.object.bytes.is_empty()
                                            || v.object.bytes.len() > wire::MAX_INLINE))
                                        .then(|| v.object.bytes.clone()),
                                    if v.object.bytes.len() <= wire::MAX_INLINE {
                                        v.object.bytes.clone()
                                    } else {
                                        Vec::new()
                                    },
                                )
                            }),
                        )
                    })
                    .collect::<BTreeMap<_, _>>(),
                s.full_scan,
                s.data_deletes.clone(),
                s.flock_create,
            )
        };
        if writes.is_empty() && data_deletes.is_empty() {
            // Offline read-only scans also need a stable root through completion.
            if full_scan {
                return self
                    .validate_reads(
                        &self.snapshot("maintenance").await?,
                        transaction,
                        &reads,
                        true,
                    )
                    .await;
            }
            return Ok(true);
        }
        // The first CAS validates the transaction root without a preparatory GET.
        // Only a failed CAS needs a fresh root and read-set validation.
        let publication = self.publication_guard(transaction)?;
        let mut snapshot = transaction.snapshot.clone();
        let preparation_started = std::time::Instant::now();
        let mut changes = Changes::new();
        let mut uploads = tokio::task::JoinSet::new();
        for (key, value) in writes {
            match value {
                Some((reference, _, None, inline)) => {
                    // Prepared or embedded: no separate revision PUT is needed.
                    changes.insert(
                        key.clone(),
                        Some(Entry {
                            key,
                            value: reference,
                            inline,
                        }),
                    );
                }
                Some((mut reference, journaled, Some(bytes), inline)) => {
                    if journaled {
                        reference.epoch = snapshot.root.gc.current_epoch;
                        reference.attempt = Some(crypto::random_uuid()?);
                    }
                    let name = self.value_key(&key, &reference);
                    let owner = self.clone();
                    let etag = reference.etag();
                    let logical_key = format!("{}{}", owner.inner.prefix, key);
                    uploads.spawn(async move {
                        owner.reserve_upload(&name, &bytes).await?;
                        let uploaded = owner
                            .inner
                            .base
                            .put_immutable(&name, bytes.clone())
                            .await
                            .map_err(|source| {
                            Box::new(RevisionUploadFailure {
                                key: logical_key.clone(),
                                source,
                            }) as ConnectionError
                        })?;
                        match uploaded {
                            PutResult::Applied(_) => {
                                owner
                                    .inner
                                    .values
                                    .lock()
                                    .unwrap()
                                    .insert(&name, &bytes, &etag);
                                Ok::<(), ConnectionError>(())
                            }
                            PutResult::Conflict => Err(Box::new(RevisionUploadFailure {
                                key: logical_key,
                                source: "immutable namespace value collision".into(),
                            })
                                as ConnectionError),
                        }
                    });
                    changes.insert(
                        key.clone(),
                        Some(Entry {
                            key,
                            value: reference,
                            inline,
                        }),
                    );
                    if uploads.len() >= 4 {
                        uploads.join_next().await.unwrap()??;
                    }
                }
                None => {
                    changes.insert(key, None);
                }
            }
        }
        // Revisions and COW pages have preallocated immutable references, so
        // their uploads can overlap. Drain their shared queue before root CAS.
        let mut prepared = Prepared::new();
        // A successful create-only history PUT gives each attempt a unique
        // receipt even if two writers draw the same transaction UUID.
        let mut attempted_receipt = (0, [0; 16]);
        let mut attempted_generation = snapshot.root.generation;
        for attempt in 0..ATTEMPTS {
            if attempt > 0 {
                snapshot = self.snapshot("maintenance").await?;
                if snapshot.root.recent.contains(&attempted_receipt) {
                    self.inner.metrics.commits.fetch_add(1, Ordering::Relaxed);
                    publication.published(self);
                    self.finish_deletes(&data_deletes).await?;
                    return Ok(true);
                }

                if !self.inner.base.root_cas_conflicts_are_definitive()
                    && snapshot
                        .root
                        .generation
                        .saturating_sub(attempted_generation)
                        > snapshot.root.recent.len() as u64
                {
                    return Err("namespace commit outcome exceeds retained history; do not replay automatically".into());
                }
                if !self
                    .validate_reads(&snapshot, transaction, &reads, full_scan)
                    .await?
                {
                    return Ok(false);
                }
                // A single collision is common even with two clients. Only
                // repeated contention justifies waiting; refresh after the wait
                // so it cannot force a CAS against a root made stale meanwhile.
                if attempt > 1 {
                    transaction.backoff(preparation_started.elapsed()).await;
                    snapshot = self.snapshot("maintenance").await?;
                    if snapshot.root.recent.contains(&attempted_receipt) {
                        self.inner.metrics.commits.fetch_add(1, Ordering::Relaxed);
                        publication.published(self);
                        self.finish_deletes(&data_deletes).await?;
                        return Ok(true);
                    }

                    if !self.inner.base.root_cas_conflicts_are_definitive()
                        && snapshot
                            .root
                            .generation
                            .saturating_sub(attempted_generation)
                            > snapshot.root.recent.len() as u64
                    {
                        return Err("namespace commit outcome exceeds retained history; do not replay automatically".into());
                    }
                    if !self
                        .validate_reads(&snapshot, transaction, &reads, full_scan)
                        .await?
                    {
                        return Ok(false);
                    }
                }
                self.inner.metrics.rebases.fetch_add(1, Ordering::Relaxed);
            }
            // Check after resolving any previous uncertain outcome. Reusing a
            // prepared tree after an epoch-closing CAS is unsafe.
            if publication.oldest_grant <= snapshot.root.gc.closed_epoch {
                return Err(UploadEpochExpired {
                    closed_epoch: snapshot.root.gc.closed_epoch,
                }
                .into());
            }
            if transaction.snapshot.root.gc.current_epoch <= snapshot.root.gc.closed_epoch
                || publication.newest_grant > snapshot.root.gc.current_epoch
            {
                return Ok(false);
            }
            let nodes = match self
                .apply(
                    snapshot.root.tree.clone(),
                    Vec::new(),
                    changes.clone(),
                    &mut prepared,
                    &mut uploads,
                )
                .await
            {
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|e| e.raw_os_error() == Some(libc::ESTALE))
                        && transaction.snapshot.root.generation
                            < self.snapshot("maintenance").await?.root.gc.floor =>
                {
                    return Ok(false);
                }
                result => result?,
            };
            // The delta depends only on the old root and frozen staging.
            // Poll it alongside the COW flush so both may use one log,
            // and await both results before starting the root CAS.
            let (tree, history) = tokio::try_join!(
                self.finish_tree(nodes, &mut uploads),
                self.append_history(&snapshot.root, transaction),
            )?;
            attempted_receipt = (history.epoch, history.id);
            let mut recent = vec![attempted_receipt];
            recent.extend(
                snapshot
                    .root
                    .recent
                    .iter()
                    .copied()
                    .take(wire::RECENT_COMMITS - 1),
            );
            let mut flock_leases = snapshot.root.flock_leases.clone();
            if let Some((lease, prune_through)) = flock_create {
                flock_leases.retain(|entry| entry.expires > prune_through);
                if flock_leases.len() >= wire::MAX_FLOCK_LEASES {
                    return Err(std::io::Error::from_raw_os_error(libc::ENOLCK).into());
                }
                let index = flock_leases.partition_point(|entry| entry.session < lease.session);
                flock_leases.insert(index, lease);
            }
            let root = Root {
                generation: snapshot
                    .root
                    .generation
                    .checked_add(1)
                    .ok_or("namespace generation overflow")?,
                tree,
                recent,
                flock_leases,
                gc: crate::format::gc::State {
                    history: Some(history),
                    ..snapshot.root.gc.clone()
                },
            };
            let bytes = wire::seal(
                &self.inner.key,
                &self.inner.fs,
                &self.root_key(),
                &self.inner.suite,
                &root.encode()?,
                true,
            )?;
            // An earlier attempt has now been ruled out by the retained receipt
            // check. Only this CAS can introduce a new ambiguous outcome.
            attempted_generation = snapshot.root.generation;
            transaction.stage.lock().unwrap().publication_tree = root.tree.clone();

            let checked_at = std::time::Instant::now();
            match self
                .inner
                .base
                .put(&self.root_key(), bytes, Some(&snapshot.etag))
                .await
            {
                Ok(PutResult::Applied(etag)) => {
                    self.remember_root(Snapshot { root, etag }, checked_at);
                    self.inner.metrics.commits.fetch_add(1, Ordering::Relaxed);
                    publication.published(self);
                    self.finish_deletes(&data_deletes).await?;
                    return Ok(true);
                }
                Ok(PutResult::Conflict) => {
                    self.inner
                        .metrics
                        .cas_conflicts
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(error) => {
                    if self
                        .snapshot("maintenance")
                        .await
                        .is_ok_and(|s| s.root.recent.contains(&attempted_receipt))
                    {
                        self.inner.metrics.commits.fetch_add(1, Ordering::Relaxed);
                        publication.published(self);
                        self.finish_deletes(&data_deletes).await?;
                        return Ok(true);
                    }
                    return Err(error);
                }
            }
        }
        Err("namespace CAS retry budget exhausted".into())
    }
    async fn finish_deletes(&self, deletes: &BTreeMap<String, Option<String>>) -> Result<()> {
        for (key, etag) in deletes {
            match etag {
                Some(etag) => self.inner.base.delete_checked(key, etag).await?,
                None => self.inner.base.delete(key).await?,
            }
        }
        Ok(())
    }
    async fn put_one(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected: Option<&str>,
    ) -> Result<PutResult> {
        if self.direct(key) {
            if key != format!("{}header", self.inner.prefix) {
                return self.put_pack(key, bytes, expected).await;
            }
            return self.inner.base.put(key, bytes, expected).await;
        }
        let transaction = self.begin().await?;
        let result = transaction.put(key, bytes, expected).await?;
        if matches!(result, PutResult::Conflict) {
            return Ok(result);
        }
        if self.commit(&transaction).await? {
            Ok(result)
        } else {
            Ok(PutResult::Conflict)
        }
    }
    pub async fn sweep_versions(
        &self,
        roots: &[Reference],
        expected: Option<&str>,
        mark_limit: usize,
    ) -> Result<usize> {
        if mark_limit == 0 {
            return Err("namespace sweep mark budget must be positive".into());
        }
        let snapshot = self.snapshot("maintenance").await?;
        if expected.is_some_and(|etag| etag != snapshot.etag) {
            return Err("namespace changed before offline sweep".into());
        }
        let mut marked = BTreeSet::from([self.root_key(), self.gc_register_key()]);
        let mut trees: Vec<_> = snapshot.root.tree.clone().into_iter().collect();
        trees.extend_from_slice(roots);
        let mut visited = BTreeMap::new();
        let mut seen_values = BTreeSet::new();
        for tree in trees {
            let mut local = BTreeSet::new();
            let mut todo = vec![(tree, vec![])];
            while let Some((r, path)) = todo.pop() {
                if !local.insert((r.epoch, r.id)) {
                    return Err("namespace sweep repeated page".into());
                }
                if let Some(len) = visited.get(&(r.epoch, r.id)) {
                    if *len != r.len {
                        return Err("namespace sweep shared page reference mismatch".into());
                    }
                    // A root can become a child (or vice versa) after root collapse.
                    // Revalidate the caller bounds against the immutable node.
                    self.page(&r, &path).await?;
                    continue;
                }
                if visited.len() >= mark_limit {
                    return Err("namespace sweep page limit exceeded".into());
                }
                let page = self.page(&r, &path).await?;
                visited.insert((r.epoch, r.id), r.len);
                marked.insert(self.page_key(&r));
                match page.as_ref() {
                    Page::Leaf(entries) => {
                        for e in entries {
                            let name = self.value_key(&e.key, &e.value);
                            seen_values.insert(name.clone());
                            if e.inline.is_empty() {
                                marked.insert(name);
                            }
                            if seen_values.len() > mark_limit {
                                return Err("namespace sweep object limit exceeded".into());
                            }
                        }
                    }
                    Page::Branch(children) => {
                        for c in children {
                            let p = c.context();
                            todo.push((c.page.clone(), p));
                        }
                    }
                }
            }
        }
        let (gc, _) = self.gc_register().await?;
        if snapshot.root.gc.scanning.is_some() || gc.pending.is_some() {
            return Err("finish pending GC before standalone namespace sweep".into());
        }
        let mut rotated = false;
        if snapshot.root.gc.history.is_some() {
            let history = self.gc_history(&snapshot.root, usize::MAX).await?;
            if history.iter().any(|(_, h)| {
                !h.releases.is_empty()
                    || !h.unlinked.is_empty()
                    || !h.packs.is_empty()
                    || !h.retired_snapshots.is_empty()
            }) {
                // Only a volume census understands jobs and the snapshot catalog.
                // Preserve the suffix and all objects needed for its replay.
                let (owned, controls) = self.gc_ownership(&snapshot.root, usize::MAX, None).await?;
                marked.extend(owned);
                marked.extend(controls);
            } else {
                let mut index = self.gc_fold(&snapshot.root, &history, usize::MAX).await?;
                index.counts.retain(|id, _| match id {
                    crate::format::gc::Identity::Metadata(k) => marked.contains(k),
                    _ => true,
                });
                self.reset_checkpoint(
                    snapshot.root.clone(),
                    snapshot.etag.clone(),
                    online_gc::Census::Memory(&index),
                )
                .await?;
                rotated = true;
            }
        }
        if !rotated {
            // Never inventory an open epoch for later physical deletion.
            let mut fenced = snapshot.root.clone();
            fenced.gc.close_all_epochs(online_gc::now()?)?;
            if !self.replace_register(&snapshot, &fenced).await? {
                return Err("namespace changed before offline epoch closure".into());
            }
        }
        let (gc, _) = self.gc_register().await?;
        marked.extend(
            // Verify every page, retaining only its key for the sweep.
            self.read_rc(&gc, usize::MAX, None, true, true).await?.pages,
        );
        // Finish the complete inventory on disk before deleting anything.
        // Offset-based continuation tokens are invalidated by removals mid-scan.
        let mut token = None;
        let mut candidates = super::sweep_spool::SweepSpool::new()?;
        loop {
            let page = self
                .inner
                .base
                .list_page(
                    &format!("{}namespace/", self.inner.prefix),
                    token.as_deref(),
                )
                .await?;
            for object in page.objects {
                if !marked.contains(&object.key) {
                    candidates.push(&object)?;
                }
            }
            match page.next {
                Some(next) if Some(&next) != token.as_ref() => token = Some(next),
                Some(_) => return Err("namespace sweep pagination did not advance".into()),
                None => break,
            }
        }
        let mut candidates = candidates.finish()?;
        let mut deleted = 0;
        let mut jobs = tokio::task::JoinSet::new();
        while let Some((key, etag)) = candidates.next()? {
            let owner = self.clone();
            let generation = snapshot.root.generation;
            let tree = snapshot.root.tree.clone();
            jobs.spawn(async move {
                let fresh = owner.snapshot("maintenance").await?;
                if fresh.root.generation != generation || fresh.root.tree != tree {
                    return Err::<(), ConnectionError>(
                        "namespace changed during offline sweep".into(),
                    );
                }
                owner.inner.base.delete_checked(&key, &etag).await
            });
            if jobs.len() >= 4 {
                jobs.join_next().await.unwrap()??;
                deleted += 1;
            }
        }
        while let Some(result) = jobs.join_next().await {
            result??;
            deleted += 1;
        }
        Ok(deleted)
    }
}
impl Transaction {
    /// Copy-on-write local namespace view. It can never be committed directly.
    pub(crate) fn fork_workspace(&self) -> Result<Arc<Self>> {
        let mut stage = self.stage.lock().unwrap().clone();
        stage.closed = false;
        stage.full_scan = false;
        stage.reads.clear();
        Ok(Arc::new(Self {
            owner: self.owner.clone(),
            snapshot: self.snapshot.clone(),
            id: crypto::random_uuid()?,
            stage: Mutex::new(stage),
            workspace: true,
        }))
    }
    pub(crate) fn export_since(&self, point: &Savepoint) -> Vec<PreparedWrite> {
        let stage = self.stage.lock().unwrap();
        stage
            .writes
            .keys()
            .chain(point.0.writes.keys())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(|key| {
                let old = point.0.writes.get(key).and_then(|v| v.as_ref());
                let current = stage.writes.get(key).and_then(|v| v.as_ref());
                if old.map(|v| v.reference.id) == current.map(|v| v.reference.id) {
                    return None;
                }
                let expected = point
                    .0
                    .writes
                    .get(key)
                    .map(|v| v.as_ref().map(|v| v.reference.etag()))
                    .unwrap_or_else(|| {
                        stage
                            .reads
                            .get(key)
                            .and_then(|v| v.as_ref().map(Reference::etag))
                    });
                let key = format!("{}{}", self.owner.inner.prefix, key);
                Some(match current {
                    Some(v) => PreparedWrite::Put {
                        key,
                        reference: v.reference.clone(),
                        bytes: v.object.bytes.clone(),
                        expected,
                    },
                    None => PreparedWrite::Delete { key, expected },
                })
            })
            .collect()
    }
    pub(crate) async fn replace_journaled(&self, writes: &[PreparedWrite]) -> Result<()> {
        for write in writes {
            let key = match write {
                PreparedWrite::Put { key, .. } | PreparedWrite::Delete { key, .. } => key,
            };
            let expected = self
                .current(self.owner.relative(key)?)
                .await?
                .map(|r| r.etag());
            match write {
                PreparedWrite::Put {
                    key,
                    reference,
                    bytes,
                    ..
                } => {
                    if matches!(
                        self.stage_value(key, bytes.clone(), expected.as_deref(), Some(reference))
                            .await?,
                        PutResult::Conflict
                    ) {
                        return Err("staged namespace replacement changed".into());
                    }
                    if let Some(Some(v)) = self
                        .stage
                        .lock()
                        .unwrap()
                        .writes
                        .get_mut(self.owner.relative(key)?)
                    {
                        Arc::make_mut(v).uploaded = false;
                        Arc::make_mut(v).journaled = true;
                    }
                }
                PreparedWrite::Delete { key, .. } => {
                    self.stage_delete(key, expected.as_deref()).await?
                }
            }
        }
        Ok(())
    }
    /// Local ciphertext has not been preuploaded. Preserve its logical revision
    /// IDs while letting the ordinary commit upload any external values.
    pub(crate) async fn stage_journaled(&self, writes: &[PreparedWrite]) -> Result<bool> {
        for write in writes {
            let key = match write {
                PreparedWrite::Put { key, .. } | PreparedWrite::Delete { key, .. } => key,
            };
            if self.owner.relative(key)?.starts_with("shared-packs/") {
                continue;
            }
            match write {
                PreparedWrite::Put {
                    key,
                    reference,
                    bytes,
                    expected,
                } => {
                    if matches!(
                        self.stage_value(key, bytes.clone(), expected.as_deref(), Some(reference))
                            .await?,
                        PutResult::Conflict
                    ) {
                        return Ok(false);
                    }
                    let relative = self.owner.relative(key)?;
                    if let Some(Some(value)) = self.stage.lock().unwrap().writes.get_mut(relative) {
                        Arc::make_mut(value).uploaded = false;
                        Arc::make_mut(value).journaled = true;
                    }
                }
                PreparedWrite::Delete { key, expected } => {
                    self.stage_delete(key, expected.as_deref()).await?
                }
            }
        }
        Ok(true)
    }
    async fn original(&self, key: &str) -> Result<Option<Reference>> {
        let value = self.owner.lookup(&self.snapshot.root, key).await?;
        if self.workspace {
            return Ok(value);
        }
        let mut stage = self.stage.lock().unwrap();
        if stage.full_scan {
            return Ok(value);
        }
        if !stage.reads.contains_key(key) && stage.reads.len() >= MAX_READS {
            return Err(Box::new(TransactionLimit(
                "namespace read-set limit exceeded",
            )));
        }
        stage
            .reads
            .entry(key.into())
            .or_insert_with(|| value.clone());
        Ok(value)
    }
    async fn current(&self, key: &str) -> Result<Option<Reference>> {
        {
            let s = self.stage.lock().unwrap();
            if let Some(v) = s.writes.get(key) {
                return Ok(v.as_ref().map(|v| v.reference.clone()));
            }
        }
        self.original(key).await
    }
    async fn stage_put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected: Option<&str>,
    ) -> Result<PutResult> {
        self.stage_value(key, bytes, expected, None).await
    }
    /// Stage a fresh revision or replay a prepared ID. Prepared external spills
    /// are durable; embedded values travel with the leaf. Checks are identical.
    async fn stage_value(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected: Option<&str>,
        uploaded: Option<&Reference>,
    ) -> Result<PutResult> {
        let key = self.owner.relative(key)?.to_owned();
        let original = self.original(&key).await?;
        let mut s = self.stage.lock().unwrap();
        if self.workspace {
            s.reads
                .entry(key.clone())
                .or_insert_with(|| original.clone());
        }
        if s.closed {
            return Err("namespace transaction already closed".into());
        }
        let current = s
            .writes
            .get(&key)
            .map(|v| v.as_ref().map(|v| v.reference.clone()))
            .unwrap_or(original);
        if current.as_ref().map(Reference::etag).as_deref() != expected {
            return Ok(PutResult::Conflict);
        }
        let old = s
            .writes
            .get(&key)
            .and_then(|v| v.as_ref())
            .map_or(0, |v| v.object.bytes.len());
        if bytes.len() > crate::format::inode::MAX_INODE_SIZE.max(crate::format::header::MAX_SIZE)
            || s.bytes - old + bytes.len()
                > if self.workspace {
                    64 * 1024 * 1024
                } else {
                    MAX_STAGED
                }
            || (!s.writes.contains_key(&key)
                && s.writes.len() >= if self.workspace { 65_536 } else { MAX_WRITES })
        {
            return Err(Box::new(TransactionLimit(
                "namespace staged-write limit exceeded",
            )));
        }
        let reference = match uploaded {
            Some(reference) if reference.len as usize == bytes.len() => reference.clone(),
            Some(_) => return Err("prepared namespace revision length mismatch".into()),
            None => Reference {
                attempt: None,
                epoch: self.snapshot.root.gc.current_epoch,
                id: crypto::random_uuid()?,
                len: bytes.len() as u32,
            },
        };
        let etag = reference.etag();
        s.bytes = s.bytes - old + bytes.len();
        s.writes.insert(
            key,
            Some(Arc::new(Value {
                object: StoredObject {
                    bytes,
                    etag: etag.clone(),
                },
                reference,
                uploaded: uploaded.is_some(),
                journaled: false,
            })),
        );
        Ok(PutResult::Applied(etag))
    }
    async fn stage_delete(&self, key: &str, expected: Option<&str>) -> Result<()> {
        if self.owner.direct(key) {
            let mut stage = self.stage.lock().unwrap();
            if stage.closed {
                return Err("namespace transaction already closed".into());
            }
            stage
                .data_deletes
                .insert(key.into(), expected.map(str::to_owned));
            return Ok(());
        }
        let key = self.owner.relative(key)?.to_owned();
        let original = self.original(&key).await?;
        let mut s = self.stage.lock().unwrap();
        if self.workspace {
            s.reads
                .entry(key.clone())
                .or_insert_with(|| original.clone());
        }
        if s.closed {
            return Err("namespace transaction already closed".into());
        }
        let absent_originally = original.is_none();
        let current = s
            .writes
            .get(&key)
            .map(|v| v.as_ref().map(|v| v.reference.clone()))
            .unwrap_or(original);
        if expected.is_some() && current.as_ref().map(Reference::etag).as_deref() != expected {
            return Err("namespace delete ETag changed".into());
        }
        // Inventory-guarded offline GC may prune more keys than an ordinary
        // writer, but remains bounded by the caller's verified inventory budget.
        let delete_limit = if s.full_scan && s.delete_budget > 0 {
            s.delete_budget
        } else {
            if self.workspace { 65_536 } else { MAX_WRITES }
        };
        if !absent_originally && !s.writes.contains_key(&key) && s.writes.len() >= delete_limit {
            return Err(Box::new(TransactionLimit(
                "namespace write-set limit exceeded",
            )));
        }
        let old = s
            .writes
            .get(&key)
            .and_then(|v| v.as_ref())
            .map_or(0, |v| v.object.bytes.len());
        s.bytes -= old;
        if absent_originally {
            s.writes.remove(&key);
        } else {
            s.writes.insert(key, None);
        }
        Ok(())
    }
}
async fn journal_range(
    store: &dyn ObjectStore,
    key: &str,
    offset: u64,
    len: usize,
) -> Result<Option<StoredObject>> {
    let Some(mut object) = store
        .get(
            key,
            crate::format::data_chunk::SMALL_PACK_WIRE_LIMIT as usize,
        )
        .await?
    else {
        return Ok(None);
    };
    let start = usize::try_from(offset)?;
    let end = start.checked_add(len).ok_or("record range overflow")?;
    object.bytes = object
        .bytes
        .get(start..end)
        .ok_or("record outside WAL pack")?
        .to_vec();
    Ok(Some(object))
}

impl ObjectStore for NamespaceStore {
    fn namespace_store(&self) -> Option<NamespaceStore> {
        Some(self.clone())
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        Box::pin(async move {
            if self.direct(key) {
                return self.inner.base.get(key, limit).await;
            }
            let key = self.relative(key)?;
            let snapshot = self.read_snapshot("get").await?;
            match self.lookup(&snapshot.root, key).await? {
                Some(r) => self.object(&snapshot.root, key, &r, limit).await,
                None => Ok(None),
            }
        })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        if self.journal_pack(key) {
            return self.get(key, limit);
        }
        self.inner.base.get_data(key, limit)
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        if self.journal_pack(key) {
            return Box::pin(journal_range(self, key, offset, len));
        }
        self.inner.base.get_data_range(key, offset, len)
    }
    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(self.put_one(key, bytes, expected))
    }
    fn put_data_file<'a>(
        &'a self,
        key: &'a str,
        file: std::fs::File,
        len: u64,
        hash: [u8; 32],
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(self.put_pack_file(key, file, len, hash))
    }
    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(self.put_pack(key, bytes, expected))
    }
    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if self.direct(key) {
                return self.inner.base.head_etag(key).await;
            }
            let snapshot = self.read_snapshot("head_etag").await?;
            self.lookup(&snapshot.root, self.relative(key)?)
                .await?
                .map(|r| r.etag())
                .ok_or_else(|| "namespace object missing".into())
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.direct(key) {
                return self.inner.base.delete(key).await;
            }
            for _ in 0..ATTEMPTS {
                let t = self.begin().await?;
                t.stage_delete(key, None).await?;
                if self.commit(&t).await? {
                    return Ok(());
                }
            }
            Err("namespace delete conflict".into())
        })
    }
    fn delete_checked<'a>(&'a self, key: &'a str, etag: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.direct(key) {
                return self.inner.base.delete_checked(key, etag).await;
            }
            let t = self.begin().await?;
            t.stage_delete(key, Some(etag)).await?;
            if self.commit(&t).await? {
                Ok(())
            } else {
                Err("namespace delete conflict".into())
            }
        })
    }
    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        Box::pin(async move {
            if token.is_some() {
                return Err("unexpected namespace listing token".into());
            }
            self.inventory(&self.snapshot("maintenance").await?, prefix, MAX_INVENTORY)
                .await
        })
    }
    fn list_page_limited<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        Box::pin(async move {
            if token.is_some() {
                return Err("unexpected namespace listing token".into());
            }
            self.inventory(&self.snapshot("maintenance").await?, prefix, limit)
                .await
        })
    }
}
impl ObjectStore for Transaction {
    fn rc_pack(&self, id: [u8; 16], delta: i64, fresh: bool) -> Result<()> {
        let mut stage = self.stage.lock().unwrap();
        if stage.closed || id == [0; 16] || !matches!(delta, -1 | 1) || (fresh && delta != 1) {
            return Err("invalid pack change".into());
        }
        let change = stage.rc_packs.entry(id).or_default();
        if fresh && change.1 {
            return Err("duplicate pack birth".into());
        }
        change.0 = change.0.checked_add(delta).ok_or("pack delta overflow")?;
        change.1 |= fresh;
        Ok(())
    }
    fn rc_inode(&self, id: [u8; 16], count: u32) -> Result<()> {
        let mut stage = self.stage.lock().unwrap();
        if stage.closed || id == [0; 16] {
            return Err("invalid inode count".into());
        }
        stage.rc_inodes.insert(id, count);
        Ok(())
    }
    fn flock_lease(&self, session: [u8; 16]) -> Result<Option<u64>> {
        let expires = flock_lease(&self.snapshot.root.flock_leases, session);
        self.stage
            .lock()
            .unwrap()
            .flock_reads
            .insert(session, expires);
        Ok(expires)
    }
    fn retire_pack_refs(&self, job: Reference) -> Result<()> {
        let mut stage = self.stage.lock().unwrap();
        if stage.closed || stage.releases.len() >= crate::format::gc::MAX_ITEMS {
            return Err("GC release job limit/closed transaction".into());
        }
        stage.releases.push(job);
        Ok(())
    }

    fn index_reader(&self, roots: &[String]) -> Option<Arc<dyn ObjectStore>> {
        let stage = self.stage.lock().unwrap();
        if let Some(tree) = &stage.publication_tree {
            return Some(self.owner.frozen(tree.clone()));
        }
        if roots.iter().any(|key| {
            self.owner
                .relative(key)
                .map_or(true, |k| stage.writes.contains_key(k))
        }) {
            return None;
        }
        Some(Arc::new(Frozen {
            owner: self.owner.clone(),
            snapshot: self.snapshot.clone(),
        }))
    }
    fn retire_snapshot_tree(&self, generation: u64) -> Result<()> {
        let mut stage = self.stage.lock().unwrap();
        if stage.closed || stage.retired_snapshots.len() >= crate::format::gc::MAX_ITEMS {
            return Err("snapshot retirement limit/closed transaction".into());
        }
        stage.retired_snapshots.push(generation);
        Ok(())
    }
    fn capture_generation(&self) -> Option<u64> {
        Some(self.snapshot.root.generation)
    }
    fn retire_pack(&self, pack: [u8; 16], birth: u64, retirement: [u8; 16]) -> Result<()> {
        let mut stage = self.stage.lock().unwrap();
        if stage.closed
            || (stage.deaths.len() >= crate::format::gc::MAX_ITEMS
                && !stage.deaths.contains_key(&pack))
        {
            return Err("GC pack death limit/closed transaction".into());
        }
        stage.deaths.insert(pack, (birth, retirement));
        Ok(())
    }
    fn retire_inode(&self, inode: [u8; 16], revision: String) -> Result<()> {
        let mut stage = self.stage.lock().unwrap();
        if stage.closed
            || (stage.unlinked.len() >= crate::format::gc::MAX_ITEMS
                && !stage.unlinked.contains_key(&inode))
        {
            return Err("GC inode retirement limit/closed transaction".into());
        }
        stage.unlinked.insert(inode, revision);
        Ok(())
    }
    fn namespace_store(&self) -> Option<NamespaceStore> {
        Some(self.owner.clone())
    }
    fn capture_tree(&self) -> Option<Reference> {
        self.snapshot.root.tree.clone()
    }
    fn set_release_origin(&self, generation: u64) -> Result<()> {
        let mut stage = self.stage.lock().unwrap();
        if stage.gc_scan.is_none()
            || generation > self.snapshot.root.generation
            || stage.release_origin.replace(generation).is_some()
        {
            return Err("invalid pack release generation".into());
        }
        Ok(())
    }
    fn require_gc_scan(&self, scan: &Reference) -> bool {
        if self.snapshot.root.gc.scanning.as_ref() != Some(scan) {
            return false;
        }
        self.stage.lock().unwrap().gc_scan = Some(scan.clone());
        true
    }
    fn require_unchanged_root(&self) {
        let mut stage = self.stage.lock().unwrap();
        stage.full_scan = true;
        stage.reads.clear();
    }
    fn root_etag(&self) -> Option<String> {
        Some(self.snapshot.etag.clone())
    }
    fn is_transaction_view(&self) -> bool {
        true
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        Box::pin(async move {
            if self.owner.direct(key) {
                return self.owner.inner.base.get(key, limit).await;
            }
            let relative = self.owner.relative(key)?;
            {
                let s = self.stage.lock().unwrap();
                if let Some(v) = s.writes.get(relative) {
                    return match v {
                        Some(v) if v.object.bytes.len() <= limit => Ok(Some(v.object.clone())),
                        Some(_) => Err("S3 object exceeds read limit".into()),
                        None => Ok(None),
                    };
                }
            }
            match self.original(relative).await? {
                Some(r) => {
                    self.owner
                        .object(&self.snapshot.root, relative, &r, limit)
                        .await
                }
                None => Ok(None),
            }
        })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        if self.owner.journal_pack(key) {
            return self.get(key, limit);
        }
        self.owner.inner.base.get_data(key, limit)
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        if self.owner.journal_pack(key) {
            return Box::pin(journal_range(self, key, offset, len));
        }
        self.owner.inner.base.get_data_range(key, offset, len)
    }
    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(async move {
            if self.owner.direct(key) {
                return Err("direct metadata publication inside namespace transaction".into());
            }
            self.stage_put(key, bytes, expected).await
        })
    }
    fn put_data_file<'a>(
        &'a self,
        key: &'a str,
        file: std::fs::File,
        len: u64,
        hash: [u8; 32],
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(self.owner.put_pack_file(key, file, len, hash))
    }
    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(self.owner.put_pack(key, bytes, expected))
    }
    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if self.owner.direct(key) {
                return self.owner.inner.base.head_etag(key).await;
            }
            self.current(self.owner.relative(key)?)
                .await?
                .map(|r| r.etag())
                .ok_or_else(|| "namespace object missing".into())
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.stage_delete(key, None))
    }
    fn delete_checked<'a>(&'a self, key: &'a str, etag: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.owner.direct(key) && self.owner.inner.base.head_etag(key).await? != etag {
                return Err("data ETag changed during offline sweep".into());
            }
            self.stage_delete(key, Some(etag)).await
        })
    }
    fn scan_inventory<'a>(
        &'a self,
        prefix: &'a str,
        limit: usize,
        visit: &'a mut (dyn FnMut(ListedObject) -> Result<()> + Send),
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.require_unchanged_root();
            let overlay = {
                let mut stage = self.stage.lock().unwrap();
                stage.delete_budget = stage.delete_budget.max(limit);
                stage
                    .writes
                    .iter()
                    .map(|(k, v)| {
                        (
                            format!("{}{}", self.owner.inner.prefix, k),
                            v.as_ref().map(|v| v.reference.clone()),
                        )
                    })
                    .collect::<BTreeMap<_, _>>()
            };
            let mut count = 0;
            self.owner
                .visit_inventory(&self.snapshot, prefix, limit, &mut |o| {
                    if !overlay.contains_key(&o.key) {
                        count += 1;
                        visit(o)?
                    }
                    Ok(())
                })
                .await?;
            for (key, value) in overlay {
                if key.starts_with(prefix)
                    && let Some(value) = value
                {
                    if count >= limit {
                        return Err("namespace inventory object limit exceeded".into());
                    }
                    count += 1;
                    visit(ListedObject {
                        key,
                        etag: value.etag(),
                        size: u64::from(value.len),
                    })?;
                }
            }
            Ok(())
        })
    }
    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        Box::pin(self.inventory_limited(prefix, token, MAX_INVENTORY))
    }
    fn list_page_limited<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        Box::pin(self.inventory_limited(prefix, token, limit))
    }
}

impl Transaction {
    async fn inventory_limited(
        &self,
        prefix: &str,
        token: Option<&str>,
        limit: usize,
    ) -> Result<ObjectPage> {
        if token.is_some() {
            return Err("unexpected namespace listing token".into());
        }
        let mut objects = Vec::new();
        self.scan_inventory(prefix, limit, &mut |o| {
            objects.push(o);
            Ok(())
        })
        .await?;
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(ObjectPage {
            objects,
            next: None,
        })
    }
}

/// A namespace write recorded outside any transaction. External spills finish
/// uploading before replay; embedded ciphertext stays local until the leaf PUT.
/// Replay repeats the transaction's own conflict and resource checks.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(crate) enum PreparedWrite {
    Put {
        key: String,
        reference: Reference,
        bytes: Vec<u8>,
        expected: Option<String>,
    },
    Delete {
        key: String,
        expected: Option<String>,
    },
}
#[derive(Default)]
struct PreuploadState {
    writes: Vec<PreparedWrite>,
    staged: BTreeMap<String, Option<StoredObject>>,
}
/// Prepares namespace writes outside the shared commit lane. Only external
/// spills upload immediately; compact values are embedded in the final COW leaf.
/// Nothing becomes visible until replay and root CAS. Abandoned external uploads
/// remain unreachable and are reclaimed by exclusive offline GC.
pub(crate) struct Preupload {
    owner: NamespaceStore,
    reader: Arc<dyn ObjectStore>,
    deferred: bool,
    state: Mutex<PreuploadState>,
    uploads: tokio::sync::Mutex<PageUploads>,
}
impl NamespaceStore {
    pub(crate) fn preupload(&self) -> Arc<Preupload> {
        Arc::new(Preupload {
            owner: self.clone(),
            reader: Arc::new(self.clone()),
            deferred: false,
            state: Mutex::default(),
            uploads: tokio::sync::Mutex::new(PageUploads::new()),
        })
    }
    pub(crate) fn preupload_deferred(&self, reader: Arc<dyn ObjectStore>) -> Arc<Preupload> {
        Arc::new(Preupload {
            owner: self.clone(),
            reader,
            deferred: true,
            state: Mutex::default(),
            uploads: tokio::sync::Mutex::new(PageUploads::new()),
        })
    }
}
impl Preupload {
    /// Wait for external spills; compact values require no standalone upload.
    pub(crate) async fn finish(&self) -> Result<Vec<PreparedWrite>> {
        let mut uploads = self.uploads.lock().await;
        while let Some(result) = uploads.join_next().await {
            result??;
        }
        Ok(std::mem::take(&mut self.state.lock().unwrap().writes))
    }
    fn record(&self, write: PreparedWrite, staged: Option<(String, Option<StoredObject>)>) {
        let mut state = self.state.lock().unwrap();
        state.writes.push(write);
        if let Some((key, value)) = staged {
            state.staged.insert(key, value);
        }
    }
}
impl Transaction {
    /// Stage writes prepared by [`Preupload`]. False means an expected ETag no
    /// longer matches; the staging made by this call is then incomplete and the
    /// caller must restore its savepoint. Deletions of retired objects stay best
    /// effort, as in an ordinary publication.
    pub(crate) async fn stage_prepared(&self, writes: &[PreparedWrite]) -> Result<bool> {
        for write in writes {
            match write {
                PreparedWrite::Put {
                    key,
                    reference,
                    bytes,
                    expected,
                } => {
                    if let PutResult::Conflict = self
                        .stage_value(key, bytes.clone(), expected.as_deref(), Some(reference))
                        .await?
                    {
                        return Ok(false);
                    }
                }
                PreparedWrite::Delete { key, expected } => {
                    if let Err(error) = self.stage_delete(key, expected.as_deref()).await {
                        log::warn!("retired object deletion failed for {key}: {error}");
                    }
                }
            }
        }
        Ok(true)
    }
}
impl ObjectStore for Preupload {
    fn namespace_store(&self) -> Option<NamespaceStore> {
        Some(self.owner.clone())
    }
    fn is_transaction_view(&self) -> bool {
        true
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        Box::pin(async move {
            if !self.owner.direct(key) {
                let relative = self.owner.relative(key)?;
                if let Some(value) = self.state.lock().unwrap().staged.get(relative) {
                    return match value {
                        Some(v) if v.bytes.len() <= limit => Ok(Some(v.clone())),
                        Some(_) => Err("S3 object exceeds read limit".into()),
                        None => Ok(None),
                    };
                }
            }
            self.reader.get(key, limit).await
        })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        if self.owner.journal_pack(key) {
            return self.get(key, limit);
        }
        self.owner.inner.base.get_data(key, limit)
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        if self.owner.journal_pack(key) {
            return Box::pin(journal_range(self, key, offset, len));
        }
        self.owner.inner.base.get_data_range(key, offset, len)
    }
    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(async move {
            if self.owner.direct(key) {
                return Err("direct metadata publication inside namespace transaction".into());
            }
            let relative = self.owner.relative(key)?.to_owned();
            if bytes.len()
                > crate::format::inode::MAX_INODE_SIZE.max(crate::format::header::MAX_SIZE)
            {
                return Err(
                    Box::new(TransactionLimit("namespace staged-write limit exceeded"))
                        as ConnectionError,
                );
            }
            let reference = Reference {
                attempt: None,
                epoch: self.owner.current_epoch(),
                id: crypto::random_uuid()?,
                len: bytes.len() as u32,
            };
            let etag = reference.etag();
            if !self.deferred && (bytes.is_empty() || bytes.len() > wire::MAX_INLINE) {
                let name = self.owner.value_key(&relative, &reference);
                let owner = self.owner.clone();
                let logical_key = key.to_owned();
                let upload = bytes.clone();
                let cached_etag = etag.clone();
                let mut uploads = self.uploads.lock().await;
                uploads.spawn(async move {
                    let epoch = owner.reserve_upload(&name, &upload).await?;
                    let uploaded = owner
                        .inner
                        .base
                        .put_immutable(&name, upload.clone())
                        .await
                        .map_err(|source| {
                            Box::new(RevisionUploadFailure {
                                key: logical_key.clone(),
                                source,
                            }) as ConnectionError
                        })?;
                    match uploaded {
                        PutResult::Applied(_) => {
                            owner.record_grant(name.clone(), epoch)?;
                            owner
                                .inner
                                .values
                                .lock()
                                .unwrap()
                                .insert(&name, &upload, &cached_etag);
                            Ok(())
                        }
                        PutResult::Conflict => Err(Box::new(RevisionUploadFailure {
                            key: logical_key,
                            source: "immutable namespace value collision".into(),
                        }) as ConnectionError),
                    }
                });
                if uploads.len() >= 4 {
                    uploads.join_next().await.unwrap()??;
                }
                drop(uploads);
            }
            self.record(
                PreparedWrite::Put {
                    key: key.to_owned(),
                    reference,
                    bytes: bytes.clone(),
                    expected: expected.map(str::to_owned),
                },
                Some((
                    relative,
                    Some(StoredObject {
                        bytes,
                        etag: etag.clone(),
                    }),
                )),
            );
            Ok(PutResult::Applied(etag))
        })
    }
    fn put_data_file<'a>(
        &'a self,
        key: &'a str,
        file: std::fs::File,
        len: u64,
        hash: [u8; 32],
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(self.owner.put_pack_file(key, file, len, hash))
    }
    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(self.owner.put_pack(key, bytes, expected))
    }
    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if !self.owner.direct(key) {
                let relative = self.owner.relative(key)?;
                if let Some(value) = self.state.lock().unwrap().staged.get(relative) {
                    return value
                        .as_ref()
                        .map(|v| v.etag.clone())
                        .ok_or_else(|| "namespace object missing".into());
                }
            }
            self.reader.head_etag(key).await
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.record_delete(key, None) })
    }
    fn delete_checked<'a>(&'a self, key: &'a str, etag: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.record_delete(key, Some(etag)) })
    }
    fn list_page<'a>(
        &'a self,
        _prefix: &'a str,
        _token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        Box::pin(async { Err("listing unavailable while preparing a publication".into()) })
    }
}
impl Preupload {
    fn record_delete(&self, key: &str, expected: Option<&str>) -> Result<()> {
        let staged = if self.owner.direct(key) {
            None
        } else {
            Some((self.owner.relative(key)?.to_owned(), None))
        };
        self.record(
            PreparedWrite::Delete {
                key: key.to_owned(),
                expected: expected.map(str::to_owned),
            },
            staged,
        );
        Ok(())
    }
}

/// An immutable namespace view: no read-set bound and no write escape, including packs.
struct Frozen {
    owner: NamespaceStore,
    snapshot: Snapshot,
}
impl ObjectStore for Frozen {
    fn namespace_store(&self) -> Option<NamespaceStore> {
        Some(self.owner.clone())
    }
    fn capture_tree(&self) -> Option<Reference> {
        self.snapshot.root.tree.clone()
    }
    fn capture_generation(&self) -> Option<u64> {
        Some(self.snapshot.root.generation)
    }
    fn is_transaction_view(&self) -> bool {
        true
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        Box::pin(async move {
            if self.owner.direct(key) {
                return self.owner.inner.base.get(key, limit).await;
            }
            let relative = self.owner.relative(key)?;
            match self.owner.lookup(&self.snapshot.root, relative).await? {
                Some(r) => {
                    self.owner
                        .object(&self.snapshot.root, relative, &r, limit)
                        .await
                }
                None => Ok(None),
            }
        })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        if self.owner.journal_pack(key) {
            return self.get(key, limit);
        }
        self.owner.inner.base.get_data(key, limit)
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        if self.owner.journal_pack(key) {
            return Box::pin(journal_range(self, key, offset, len));
        }
        self.owner.inner.base.get_data_range(key, offset, len)
    }
    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if self.owner.direct(key) {
                return self.owner.inner.base.head_etag(key).await;
            }
            self.owner
                .lookup(&self.snapshot.root, self.owner.relative(key)?)
                .await?
                .map(|r| r.etag())
                .ok_or_else(|| "snapshot object missing".into())
        })
    }
    fn put<'a>(
        &'a self,
        _key: &'a str,
        _bytes: Vec<u8>,
        _expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(async { Err("read-only snapshot".into()) })
    }
    fn delete<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err("read-only snapshot".into()) })
    }
    fn delete_checked<'a>(&'a self, _key: &'a str, _etag: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err("read-only snapshot".into()) })
    }
    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        self.list_page_limited(prefix, token, MAX_INVENTORY)
    }
    fn list_page_limited<'a>(
        &'a self,
        prefix: &'a str,
        token: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        Box::pin(async move {
            if token.is_some() {
                return Err("unexpected snapshot listing token".into());
            }
            self.owner.inventory(&self.snapshot, prefix, limit).await
        })
    }
}
