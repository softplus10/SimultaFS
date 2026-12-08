//! Immutable ciphertext revisions and a single encrypted namespace CAS register.
//! Only the root register publishes metadata; object/page uploads are preparatory.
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
use sha2::Digest;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
};

const ATTEMPTS: usize = 64;
const MAX_READS: usize = 4096;
const MAX_WRITES: usize = 1024;
const MAX_INVENTORY: usize = 100_000;
const MAX_STAGED: usize = 32 * 1024 * 1024;
type Result<T> = std::result::Result<T, ConnectionError>;
type PageCacheKey = ([u8; 16], u32, Vec<u8>);
#[derive(Default)]
struct PageCache {
    entries: VecDeque<(PageCacheKey, Page)>,
    bytes: usize,
}
impl PageCache {
    fn get(&mut self, key: &PageCacheKey) -> Option<Page> {
        let index = self.entries.iter().position(|(k, _)| k == key)?;
        let entry = self.entries.remove(index)?;
        let page = entry.1.clone();
        self.entries.push_back(entry);
        Some(page)
    }
    fn insert(&mut self, key: PageCacheKey, page: Page) {
        if let Some(index) = self.entries.iter().position(|(k, _)| k == &key) {
            let old = self.entries.remove(index).unwrap();
            self.bytes -= old.0.1 as usize;
        }
        // Keep the previous worst-case encoded-byte budget, but allow small
        // radix pages to survive large scans instead of evicting at 128 items.
        while self.entries.len() >= 4096 || self.bytes + key.1 as usize > 8 * 1024 * 1024 {
            let Some(old) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= old.0.1 as usize;
        }
        self.bytes += key.1 as usize;
        self.entries.push_back((key, page));
    }
}
type Prepared = BTreeMap<([u8; 16], u32, Vec<u8>, [u8; 32]), Option<Reference>>;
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
    key: SecretKey,
    suite: Algorithm,
    metrics: Counters,
    pages: Mutex<PageCache>,
    page_loads: Mutex<BTreeMap<PageCacheKey, Weak<tokio::sync::Mutex<()>>>>,
    values: Mutex<MetadataCache>,
    known_root: Mutex<Option<(Snapshot, std::time::Instant)>>,
    read_cache_ms: AtomicU64,
    read_refresh: tokio::sync::Mutex<()>,
}
#[derive(Clone)]
pub struct NamespaceStore {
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
    /// The immutable revision was uploaded before staging; commit only links it.
    uploaded: bool,
}
#[derive(Clone, Default)]
struct Staging {
    reads: BTreeMap<String, Option<Reference>>,
    writes: BTreeMap<String, Option<Value>>,
    bytes: usize,
    full_scan: bool,
    delete_budget: usize,
    data_deletes: BTreeMap<String, Option<String>>,
    closed: bool,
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
}
impl Transaction {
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
    pub fn new(
        base: Arc<dyn ObjectStore>,
        prefix: String,
        fs: [u8; 16],
        key: SecretKey,
        suite: Algorithm,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                base,
                prefix,
                fs,
                key,
                suite,
                metrics: Counters::default(),
                pages: Mutex::default(),
                page_loads: Mutex::default(),
                values: Mutex::new(MetadataCache::with_entries(4096)),
                known_root: Mutex::default(),
                read_cache_ms: AtomicU64::new(0),
                read_refresh: tokio::sync::Mutex::default(),
            }),
        }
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
    }
    #[cfg(test)]
    pub(crate) async fn physical_name(&self, key: &str) -> Result<String> {
        let relative = self.relative(key)?;
        let root = self.snapshot("maintenance").await?;
        let reference = self
            .lookup(&root.root, relative)
            .await?
            .ok_or("logical metadata missing")?;
        Ok(self.value_key(relative, &reference))
    }
    pub fn frozen(&self, tree: Reference) -> Arc<dyn ObjectStore> {
        Arc::new(Frozen {
            owner: self.clone(),
            snapshot: Snapshot {
                root: Root {
                    generation: 0,
                    tree: Some(tree),
                    recent: vec![],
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
    fn page_key(&self, r: &Reference) -> String {
        format!(
            "{}namespace/pages/{}",
            self.inner.prefix,
            uuid::Uuid::from_bytes(r.id).simple()
        )
    }
    fn value_key(&self, key: &str, r: &Reference) -> String {
        format!(
            "{}namespace/objects/{}.{}",
            self.inner.prefix,
            key,
            uuid::Uuid::from_bytes(r.id).simple()
        )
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
            || key.starts_with(&format!("{}packs/", self.inner.prefix))
    }
    pub async fn initialize(&self) -> Result<()> {
        let root = Root {
            generation: 0,
            tree: None,
            recent: vec![],
        };
        let bytes = wire::seal(
            &self.inner.key,
            &self.inner.fs,
            &self.root_key(),
            &self.inner.suite,
            &root.encode()?,
            true,
        )?;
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
    /// The tree published by the latest root; readers pin it with `frozen`.
    pub async fn committed_tree(&self) -> Result<Option<Reference>> {
        Ok(self.snapshot("maintenance").await?.root.tree)
    }
    pub async fn begin(&self) -> Result<Arc<Transaction>> {
        Ok(Arc::new(Transaction {
            owner: self.clone(),
            snapshot: self.snapshot("begin").await?,
            id: crypto::random_uuid()?,
            stage: Mutex::default(),
        }))
    }
    fn remember_root(&self, snapshot: Snapshot, checked_at: std::time::Instant) {
        let mut known = self.inner.known_root.lock().unwrap();
        if known.as_ref().is_none_or(|(old, at)| {
            old.root.generation < snapshot.root.generation
                || (old.root.generation == snapshot.root.generation && *at <= checked_at)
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
    fn cache_inline(&self, page: &Page) {
        if let Page::Leaf(entries) = page {
            let mut cache = self.inner.values.lock().unwrap();
            for entry in entries {
                if !entry.inline.is_empty() {
                    let key = self.value_key(&entry.key, &entry.value);
                    if cache.get(&key, entry.inline.len()).is_none() {
                        cache.insert(&key, &entry.inline, &entry.value.etag());
                    }
                }
            }
        }
    }
    async fn page(&self, r: &Reference, path: &[u8]) -> Result<Page> {
        let cache_key = (r.id, r.len, path.to_vec());
        let cached = self.inner.pages.lock().unwrap().get(&cache_key);
        if let Some(page) = cached {
            self.cache_inline(&page);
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
            self.cache_inline(&page);
            return Ok(page);
        }
        let key = self.page_key(r);
        let object = self
            .inner
            .base
            .get_immutable(&key, wire::MAX_PAGE + 256)
            .await?
            .ok_or("namespace page missing")?;
        let bytes = wire::open(&self.inner.key, &self.inner.fs, &key, &object.bytes, false)?;
        if bytes.len() != r.len as usize {
            return Err("namespace page length mismatch".into());
        }
        let page = Page::decode(&bytes, path)?;
        self.cache_inline(&page);
        let mut cache = self.inner.pages.lock().unwrap();
        cache.insert(cache_key, page.clone());
        Ok(page)
    }
    async fn save_page(
        &self,
        page: Page,
        path: &[u8],
        uploads: &mut PageUploads,
    ) -> Result<Reference> {
        let plain = zeroize::Zeroizing::new(page.encode()?);
        let reference = Reference {
            id: crypto::random_uuid()?,
            len: plain.len() as u32,
        };
        let key = self.page_key(&reference);
        let bytes = wire::seal(
            &self.inner.key,
            &self.inner.fs,
            &key,
            &self.inner.suite,
            &plain,
            false,
        )?;
        let owner = self.clone();
        let cached_reference = reference.clone();
        let path = path.to_vec();
        // Parent pages can name immutable children before their uploads finish.
        // The mutable root is published only after every page upload succeeds.
        uploads.spawn(async move {
            match owner.inner.base.put_immutable(&key, bytes).await? {
                PutResult::Applied(_) => {
                    let mut cache = owner.inner.pages.lock().unwrap();
                    cache.insert((cached_reference.id, cached_reference.len, path), page);
                    Ok(())
                }
                PutResult::Conflict => Err("immutable namespace page collision".into()),
            }
        });
        if uploads.len() >= 4 {
            uploads.join_next().await.unwrap()??;
        }
        Ok(reference)
    }
    async fn lookup(&self, root: &Root, key: &str) -> Result<Option<Reference>> {
        let mut next = root.tree.clone();
        let mut path = Vec::new();
        let hash = wire::hash(key);
        while let Some(reference) = next {
            match self.page(&reference, &path).await? {
                Page::Leaf(entries) => {
                    return Ok(entries.into_iter().find(|e| e.key == key).map(|e| e.value));
                }
                Page::Branch(children) => {
                    let slot = wire::slot(&hash, path.len());
                    next = children
                        .into_iter()
                        .find(|c| c.slot == slot)
                        .map(|c| c.page);
                    path.push(slot);
                }
            }
        }
        Ok(None)
    }
    /// Memoize immutable path copies within this commit. A disjoint winner may
    /// change the root while leaving our leaf's base revision untouched.
    fn apply<'a>(
        &'a self,
        current: Option<Reference>,
        path: Vec<u8>,
        changes: Changes,
        prepared: &'a mut Prepared,
        uploads: &'a mut PageUploads,
    ) -> BoxFuture<'a, Result<Option<Reference>>> {
        Box::pin(async move {
            let mut digest = sha2::Sha256::new();
            for (key, value) in &changes {
                digest.update((key.len() as u64).to_le_bytes());
                digest.update(key.as_bytes());
                match value {
                    Some(r) => {
                        digest.update([1]);
                        digest.update(r.value.id);
                        digest.update(r.value.len.to_le_bytes());
                        digest.update(&r.inline);
                    }
                    None => digest.update([0]),
                }
            }
            let (id, len) = current.as_ref().map_or(([0; 16], 0), |r| (r.id, r.len));
            let cache_key = (id, len, path.clone(), digest.finalize().into());
            if let Some(result) = prepared.get(&cache_key) {
                return Ok(result.clone());
            }
            let result = self
                .apply_uncached(current, path, changes, prepared, uploads)
                .await?;
            if prepared.len() >= 4096 {
                prepared.clear();
            }
            prepared.insert(cache_key, result.clone());
            Ok(result)
        })
    }
    fn apply_uncached<'a>(
        &'a self,
        current: Option<Reference>,
        path: Vec<u8>,
        changes: Changes,
        prepared: &'a mut Prepared,
        uploads: &'a mut PageUploads,
    ) -> BoxFuture<'a, Result<Option<Reference>>> {
        Box::pin(async move {
            let page = match &current {
                Some(r) => self.page(r, &path).await?,
                None => Page::Leaf(vec![]),
            };
            let children = match page {
                Page::Leaf(entries) => {
                    let mut entries: BTreeMap<_, _> =
                        entries.into_iter().map(|e| (e.key.clone(), e)).collect();
                    for (key, value) in changes {
                        match value {
                            Some(value) => {
                                entries.insert(key, value);
                            }
                            None => {
                                entries.remove(&key);
                            }
                        }
                    }
                    if entries.is_empty() {
                        return Ok(None);
                    }
                    let leaf = Page::Leaf(entries.values().cloned().collect());
                    if entries.len() <= wire::LEAF_ENTRIES && leaf.encode().is_ok() {
                        return Ok(Some(self.save_page(leaf, &path, uploads).await?));
                    }
                    if path.len() >= wire::MAX_DEPTH {
                        return Err("namespace hash depth exhausted".into());
                    }
                    let mut groups: BTreeMap<u8, Changes> = BTreeMap::new();
                    for (key, value) in entries {
                        groups
                            .entry(wire::slot(&wire::hash(&key), path.len()))
                            .or_default()
                            .insert(key, Some(value));
                    }
                    let mut children = Vec::new();
                    for (slot, changes) in groups {
                        let mut child_path = path.clone();
                        child_path.push(slot);
                        if let Some(page) = self
                            .apply(None, child_path, changes, prepared, uploads)
                            .await?
                        {
                            children.push(Child { slot, page });
                        }
                    }
                    children
                }
                Page::Branch(children) => {
                    let mut children: BTreeMap<_, _> =
                        children.into_iter().map(|c| (c.slot, c.page)).collect();
                    let mut groups: BTreeMap<u8, Changes> = BTreeMap::new();
                    for (key, value) in changes {
                        groups
                            .entry(wire::slot(&wire::hash(&key), path.len()))
                            .or_default()
                            .insert(key, value);
                    }
                    for (slot, changes) in groups {
                        let mut child_path = path.clone();
                        child_path.push(slot);
                        if let Some(page) = self
                            .apply(
                                children.remove(&slot),
                                child_path,
                                changes,
                                prepared,
                                uploads,
                            )
                            .await?
                        {
                            children.insert(slot, page);
                        }
                    }
                    children
                        .into_iter()
                        .map(|(slot, page)| Child { slot, page })
                        .collect()
                }
            };
            if children.is_empty() {
                Ok(None)
            } else {
                Ok(Some(
                    self.save_page(Page::Branch(children), &path, uploads)
                        .await?,
                ))
            }
        })
    }
    async fn object(&self, key: &str, r: &Reference, limit: usize) -> Result<Option<StoredObject>> {
        if r.len as usize > limit {
            return Err("S3 object exceeds read limit".into());
        }
        // The pinned, authenticated root selects an immutable revision. Unlike
        // namespace/root, this ciphertext needs no conditional GET on reuse.
        let name = self.value_key(key, r);
        if let Some(object) = self.inner.values.lock().unwrap().get(&name, limit) {
            if object.bytes.len() != r.len as usize {
                return Err("namespace object length mismatch".into());
            }
            return Ok(Some((*object).clone()));
        }
        let object = self.inner.base.get_immutable(&name, limit).await?;
        let Some(object) = object else {
            return Ok(None);
        };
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
    async fn entries(
        &self,
        root: &Root,
        prefix: &str,
        limit: usize,
    ) -> Result<BTreeMap<String, Reference>> {
        let scan_limit = limit.max(MAX_INVENTORY);
        let mut entries = BTreeMap::new();
        let mut todo: Vec<_> = root.tree.clone().into_iter().map(|r| (r, vec![])).collect();
        let mut visited = BTreeSet::new();
        let mut scanned = 0usize;
        while let Some((reference, path)) = todo.pop() {
            if !visited.insert(reference.id) || visited.len() > scan_limit {
                return Err("namespace inventory page limit or repeated page".into());
            }
            match self.page(&reference, &path).await? {
                Page::Leaf(values) => {
                    for entry in values {
                        scanned += 1;
                        if scanned > scan_limit {
                            return Err("namespace inventory object scan limit exceeded".into());
                        }
                        if !format!("{}{}", self.inner.prefix, entry.key).starts_with(prefix) {
                            continue;
                        }
                        if entries.len() >= limit {
                            return Err("namespace inventory object limit exceeded".into());
                        }
                        entries.insert(entry.key, entry.value);
                    }
                }
                Page::Branch(children) => {
                    for c in children {
                        let mut p = path.clone();
                        p.push(c.slot);
                        todo.push((c.page, p));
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
    ) -> Result<Vec<ListedObject>> {
        let root = Root {
            generation: 0,
            tree: Some(tree.clone()),
            recent: vec![],
        };
        Ok(self
            .entries(&root, prefix, limit)
            .await?
            .into_iter()
            .map(|(key, value)| ListedObject {
                key: format!("{}{}", self.inner.prefix, key),
                etag: value.etag(),
                size: u64::from(value.len),
            })
            .collect())
    }
    async fn inventory(
        &self,
        snapshot: &Snapshot,
        prefix: &str,
        limit: usize,
    ) -> Result<ObjectPage> {
        let mut objects: Vec<_> = self
            .entries(&snapshot.root, prefix, limit)
            .await?
            .into_iter()
            .filter_map(|(key, value)| {
                let name = format!("{}{}", self.inner.prefix, key);
                name.starts_with(prefix).then(|| ListedObject {
                    key: name,
                    etag: value.etag(),
                    size: u64::from(value.len),
                })
            })
            .collect();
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
                    if objects.len() >= limit {
                        return Err("namespace inventory object limit exceeded".into());
                    }
                    objects.push(object);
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
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(ObjectPage {
            objects,
            next: None,
        })
    }
    async fn validate_reads(
        &self,
        snapshot: &Snapshot,
        transaction: &Transaction,
        reads: &BTreeMap<String, Option<Reference>>,
        full_scan: bool,
    ) -> Result<bool> {
        let mut valid = !full_scan || snapshot.etag == transaction.snapshot.etag;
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
        if !Arc::ptr_eq(&self.inner, &transaction.owner.inner) {
            return Err("transaction belongs to another namespace".into());
        }
        let (reads, writes, full_scan, data_deletes) = {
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
                                    (!v.uploaded).then(|| v.object.bytes.clone()),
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
        // The first CAS validates the pinned root without a preparatory GET.
        // Only a failed CAS needs a fresh root and read-set validation.
        let mut snapshot = transaction.snapshot.clone();
        let preparation_started = std::time::Instant::now();
        let mut changes = Changes::new();
        let mut uploads = tokio::task::JoinSet::new();
        for (key, value) in writes {
            match value {
                Some((reference, None, inline)) => {
                    // Uploaded before the transaction staged it; link only.
                    changes.insert(
                        key.clone(),
                        Some(Entry {
                            key,
                            value: reference,
                            inline,
                        }),
                    );
                }
                Some((reference, Some(bytes), inline)) => {
                    let name = self.value_key(&key, &reference);
                    let owner = self.clone();
                    let etag = reference.etag();
                    let logical_key = format!("{}{}", owner.inner.prefix, key);
                    uploads.spawn(async move {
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
        let mut attempted_generation = snapshot.root.generation;
        for attempt in 0..ATTEMPTS {
            if attempt > 0 {
                snapshot = self.snapshot("maintenance").await?;
                if snapshot.root.recent.contains(&transaction.id) {
                    self.inner.metrics.commits.fetch_add(1, Ordering::Relaxed);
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
                    if !self
                        .validate_reads(&snapshot, transaction, &reads, full_scan)
                        .await?
                    {
                        return Ok(false);
                    }
                }
                self.inner.metrics.rebases.fetch_add(1, Ordering::Relaxed);
            }
            let tree = self
                .apply(
                    snapshot.root.tree.clone(),
                    Vec::new(),
                    changes.clone(),
                    &mut prepared,
                    &mut uploads,
                )
                .await?;
            while let Some(result) = uploads.join_next().await {
                result??;
            }
            let mut recent = vec![transaction.id];
            recent.extend(
                snapshot
                    .root
                    .recent
                    .iter()
                    .copied()
                    .take(wire::RECENT_COMMITS - 1),
            );
            let root = Root {
                generation: snapshot
                    .root
                    .generation
                    .checked_add(1)
                    .ok_or("namespace generation overflow")?,
                tree,
                recent,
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
                        .is_ok_and(|s| s.root.recent.contains(&transaction.id))
                    {
                        self.inner.metrics.commits.fetch_add(1, Ordering::Relaxed);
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
        let mut marked = BTreeSet::from([self.root_key()]);
        let mut trees: Vec<_> = snapshot.root.tree.clone().into_iter().collect();
        trees.extend_from_slice(roots);
        let mut visited = BTreeMap::new();
        let mut marked_values = 0usize;
        for tree in trees {
            let mut local = BTreeSet::new();
            let mut todo = vec![(tree, vec![])];
            while let Some((r, path)) = todo.pop() {
                if !local.insert(r.id) {
                    return Err("namespace sweep repeated page".into());
                }
                if let Some((len, previous_path)) = visited.get(&r.id) {
                    if *len != r.len || previous_path != &path {
                        return Err("namespace sweep shared page reference mismatch".into());
                    }
                    continue;
                }
                if visited.len() >= mark_limit {
                    return Err("namespace sweep page limit exceeded".into());
                }
                let page = self.page(&r, &path).await?;
                visited.insert(r.id, (r.len, path.clone()));
                marked.insert(self.page_key(&r));
                match page {
                    Page::Leaf(entries) => {
                        for e in entries {
                            let name = self.value_key(&e.key, &e.value);
                            if marked.insert(name) {
                                marked_values += 1;
                            }
                            if marked_values > mark_limit {
                                return Err("namespace sweep object limit exceeded".into());
                            }
                        }
                    }
                    Page::Branch(children) => {
                        for c in children {
                            let mut p = path.clone();
                            p.push(c.slot);
                            todo.push((c.page, p));
                        }
                    }
                }
            }
        }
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
            let guard = snapshot.etag.clone();
            jobs.spawn(async move {
                if owner.inner.base.head_etag(&owner.root_key()).await? != guard {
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
    async fn original(&self, key: &str) -> Result<Option<Reference>> {
        let value = self.owner.lookup(&self.snapshot.root, key).await?;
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
    /// Stage a revision whose immutable object is uploaded now (`None`) or was
    /// already uploaded under `uploaded`. Conflict checks are identical.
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
            || s.bytes - old + bytes.len() > MAX_STAGED
            || (!s.writes.contains_key(&key) && s.writes.len() >= MAX_WRITES)
        {
            return Err(Box::new(TransactionLimit(
                "namespace staged-write limit exceeded",
            )));
        }
        let reference = match uploaded {
            Some(reference) if reference.len as usize == bytes.len() => reference.clone(),
            Some(_) => return Err("prepared namespace revision length mismatch".into()),
            None => Reference {
                id: crypto::random_uuid()?,
                len: bytes.len() as u32,
            },
        };
        let etag = reference.etag();
        s.bytes = s.bytes - old + bytes.len();
        s.writes.insert(
            key,
            Some(Value {
                object: StoredObject {
                    bytes,
                    etag: etag.clone(),
                },
                reference,
                uploaded: uploaded.is_some(),
            }),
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
            MAX_WRITES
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
                Some(r) => self.object(key, &r, limit).await,
                None => Ok(None),
            }
        })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        self.inner.base.get_data(key, limit)
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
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
    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        self.inner.base.put_data(key, bytes, expected)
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
    fn namespace_store(&self) -> Option<NamespaceStore> {
        Some(self.owner.clone())
    }
    fn capture_tree(&self) -> Option<Reference> {
        self.snapshot.root.tree.clone()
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
                Some(r) => self.owner.object(relative, &r, limit).await,
                None => Ok(None),
            }
        })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        self.owner.inner.base.get_data(key, limit)
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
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
    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        self.owner.inner.base.put_data(key, bytes, expected)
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
        self.require_unchanged_root();
        let mut page = self.owner.inventory(&self.snapshot, prefix, limit).await?;
        let mut s = self.stage.lock().unwrap();
        s.delete_budget = s.delete_budget.max(limit);
        // Remove replacements/deletions first: a new key sorting before a
        // deleted one must not transiently consume an extra inventory slot.
        page.objects.retain(|object| {
            !object
                .key
                .strip_prefix(&self.owner.inner.prefix)
                .is_some_and(|relative| s.writes.contains_key(relative))
        });
        for (key, value) in &s.writes {
            let full = format!("{}{}", self.owner.inner.prefix, key);
            if full.starts_with(prefix)
                && let Some(v) = value
            {
                if page.objects.len() >= limit {
                    return Err("namespace inventory object limit exceeded".into());
                }
                page.objects.push(ListedObject {
                    key: full,
                    etag: v.reference.etag(),
                    size: u64::from(v.reference.len),
                });
            }
        }
        page.objects.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(page)
    }
}

/// A namespace write recorded outside any transaction. A put has already
/// uploaded its immutable revision; replay stages only the reference and repeats
/// the transaction's own conflict and resource checks.
#[derive(Clone)]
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
/// Records a publication's namespace writes while uploading their immutable
/// revisions immediately. Nothing becomes visible until a transaction replays
/// the writes and its root CAS succeeds; an abandoned upload is an unreferenced
/// revision, as after any failed CAS, and offline GC reclaims it.
pub(crate) struct Preupload {
    owner: NamespaceStore,
    state: Mutex<PreuploadState>,
    uploads: tokio::sync::Mutex<PageUploads>,
}
impl NamespaceStore {
    pub(crate) fn preupload(&self) -> Arc<Preupload> {
        Arc::new(Preupload {
            owner: self.clone(),
            state: Mutex::default(),
            uploads: tokio::sync::Mutex::new(PageUploads::new()),
        })
    }
}
impl Preupload {
    /// Wait for every revision upload; only then may the writes be staged.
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
            self.owner.get(key, limit).await
        })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        self.owner.inner.base.get_data(key, limit)
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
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
                id: crypto::random_uuid()?,
                len: bytes.len() as u32,
            };
            let etag = reference.etag();
            let name = self.owner.value_key(&relative, &reference);
            let owner = self.owner.clone();
            let logical_key = key.to_owned();
            let upload = bytes.clone();
            let cached_etag = etag.clone();
            let mut uploads = self.uploads.lock().await;
            uploads.spawn(async move {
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
    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        self.owner.inner.base.put_data(key, bytes, expected)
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
            self.owner.head_etag(key).await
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
                Some(r) => self.owner.object(relative, &r, limit).await,
                None => Ok(None),
            }
        })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        self.owner.inner.base.get_data(key, limit)
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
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
