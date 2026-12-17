//! Object storage backends and provider-neutral `ObjectStore` abstraction.
mod metadata_cache;
pub mod namespace;
pub mod s3;
pub(crate) mod sweep_spool;

use s3::{Connection, ConnectionError, DirectoryPage, ObjectPage, PutResult, StoredObject};
use std::{future::Future, pin::Pin, sync::Arc};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Provider-neutral conditional object store used by `volume`.
pub trait ObjectStore: Send + Sync {
    fn rc_pack(&self, _pack: [u8; 16], _delta: i64, _fresh: bool) -> Result<(), ConnectionError> {
        Err("pack delta outside a namespace transaction".into())
    }
    fn rc_inode(&self, _inode: [u8; 16], _links: u32) -> Result<(), ConnectionError> {
        Err("inode count outside a namespace transaction".into())
    }
    fn retire_pack_refs(
        &self,
        _job: crate::format::namespace::Reference,
    ) -> Result<(), ConnectionError> {
        Err("pack release outside a namespace transaction".into())
    }
    /// Project immutable index reads onto a small frozen baseline when none of
    /// the index roots are staged. Avoid retaining an entire writer batch.
    fn index_reader(&self, _roots: &[String]) -> Option<Arc<dyn ObjectStore>> {
        None
    }
    fn retire_snapshot_tree(&self, _generation: u64) -> Result<(), ConnectionError> {
        Err("snapshot retirement outside a namespace transaction".into())
    }
    fn capture_generation(&self) -> Option<u64> {
        None
    }
    fn flock_lease(&self, _session: [u8; 16]) -> Result<Option<u64>, ConnectionError> {
        Err("flock lease lookup outside the publication transaction".into())
    }
    fn retire_pack(
        &self,
        _pack: [u8; 16],
        _birth: u64,
        _retirement: [u8; 16],
    ) -> Result<(), ConnectionError> {
        Err("pack retirement outside a namespace transaction".into())
    }
    fn retire_inode(&self, _inode: [u8; 16], _revision: String) -> Result<(), ConnectionError> {
        Err("inode retirement outside a namespace transaction".into())
    }
    fn is_local_store(&self) -> bool {
        false
    }
    /// True only if a namespace-root CAS conflict cannot hide an earlier applied
    /// attempt (for example, the transport never automatically retries root PUTs).
    /// Unknown backends retain the conservative commit-receipt history guard.
    fn root_cas_conflicts_are_definitive(&self) -> bool {
        false
    }

    fn namespace_store(&self) -> Option<namespace::NamespaceStore> {
        None
    }
    /// Return the committed tree observed at transaction begin (T0); allow rebase.
    fn capture_tree(&self) -> Option<crate::format::namespace::Reference> {
        None
    }
    /// Guard offline scans by the entire pinned root, without per-key read tracking.
    fn require_unchanged_root(&self) {}
    /// Record when a deferred pack edge was logically removed.
    fn set_release_origin(&self, _generation: u64) -> Result<(), ConnectionError> {
        Err("release outside transaction".into())
    }
    /// Fence GC maintenance writes against checkpoint retirement.
    fn require_gc_scan(&self, _scan: &crate::format::namespace::Reference) -> bool {
        false
    }
    /// Providers with hierarchical listing can prune reserved subtrees before recursion.
    /// Flat fallback remains bounded by the consumer's object/directory budgets.
    fn list_directory<'a>(
        &'a self,
        prefix: &'a str,
        continuation: Option<&'a str>,
    ) -> BoxFuture<'a, Result<DirectoryPage, ConnectionError>> {
        Box::pin(async move {
            Ok(DirectoryPage {
                page: self.list_page(prefix, continuation).await?,
                prefixes: vec![],
            })
        })
    }
    fn root_etag(&self) -> Option<String> {
        None
    }
    fn is_transaction_view(&self) -> bool {
        false
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>>;

    /// Immutable metadata has a namespace-level cache; avoid duplicating it in
    /// backend conditional-GET caches. Keep these requests in the control class.
    fn get_immutable<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        self.get(key, limit)
    }
    fn put_immutable<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        self.put(key, bytes, None)
    }
    /// Stream one complete inventory without materializing a synthetic page.
    fn scan_inventory<'a>(
        &'a self,
        prefix: &'a str,
        limit: usize,
        visit: &'a mut (dyn FnMut(s3::ListedObject) -> Result<(), ConnectionError> + Send),
    ) -> BoxFuture<'a, Result<(), ConnectionError>> {
        Box::pin(async move {
            let mut token = None;
            let mut remaining = limit;
            loop {
                let page = self
                    .list_page_limited(prefix, token.as_deref(), remaining)
                    .await?;
                for object in page.objects {
                    remaining = remaining
                        .checked_sub(1)
                        .ok_or("GC inventory exceeds --max-objects")?;
                    visit(object)?;
                }
                match page.next {
                    Some(next) if Some(&next) != token.as_ref() => token = Some(next),
                    Some(_) => return Err("inventory pagination did not advance".into()),
                    None => return Ok(()),
                }
            }
        })
    }
    /// Remaining inventory budget for adapters which synthesize a logical page.
    /// Native paginated stores retain their bounded page behavior; callers also
    /// enforce the budget as they consume each page.
    fn list_page_limited<'a>(
        &'a self,
        prefix: &'a str,
        continuation: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<ObjectPage, ConnectionError>> {
        let _ = limit;
        self.list_page(prefix, continuation)
    }

    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        self.get(key, limit)
    }

    /// Read one complete independently authenticated record from an immutable pack.
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>>;

    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>>;

    /// Create an immutable pack from an anonymous ciphertext file.
    /// Backends must implement conditional completion or reject it.
    fn put_data_file<'a>(
        &'a self,
        _key: &'a str,
        _file: std::fs::File,
        _len: u64,
        _hash: [u8; 32],
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        Box::pin(async { Err("backend cannot conditionally publish large packs".into()) })
    }
    /// Read a large abandoned upload without collecting its body.
    fn data_digest<'a>(
        &'a self,
        _key: &'a str,
        _len: u64,
    ) -> BoxFuture<'a, Result<Option<[u8; 32]>, ConnectionError>> {
        Box::pin(async { Err("backend cannot verify a large pack".into()) })
    }
    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        self.put(key, bytes, expected)
    }

    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String, ConnectionError>>;

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ConnectionError>>;

    fn delete_checked<'a>(
        &'a self,
        key: &'a str,
        etag: &'a str,
    ) -> BoxFuture<'a, Result<(), ConnectionError>>;

    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        continuation: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage, ConnectionError>>;
}

impl ObjectStore for Connection {
    fn put_data_file<'a>(
        &'a self,
        key: &'a str,
        file: std::fs::File,
        len: u64,
        hash: [u8; 32],
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        Box::pin(self.multipart_pack(key, file, len, hash))
    }
    fn data_digest<'a>(
        &'a self,
        key: &'a str,
        len: u64,
    ) -> BoxFuture<'a, Result<Option<[u8; 32]>, ConnectionError>> {
        Box::pin(self.stream_digest(key, len))
    }

    fn root_cas_conflicts_are_definitive(&self) -> bool {
        true
    }

    fn list_directory<'a>(
        &'a self,
        prefix: &'a str,
        continuation: Option<&'a str>,
    ) -> BoxFuture<'a, Result<DirectoryPage, ConnectionError>> {
        Box::pin(Connection::list_directory(self, prefix, continuation))
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(Connection::get(self, key, limit))
    }

    fn get_immutable<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(Connection::get_immutable(self, key, limit))
    }
    fn put_immutable<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        Box::pin(Connection::put_immutable(self, key, bytes))
    }

    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(Connection::get_data(self, key, limit))
    }

    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(Connection::get_data_range(self, key, offset, len))
    }
    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        Box::pin(Connection::put(self, key, bytes, expected))
    }

    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        Box::pin(Connection::put_data(self, key, bytes, expected))
    }

    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String, ConnectionError>> {
        Box::pin(Connection::head_etag(self, key))
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), ConnectionError>> {
        Box::pin(Connection::delete(self, key))
    }

    fn delete_checked<'a>(
        &'a self,
        key: &'a str,
        etag: &'a str,
    ) -> BoxFuture<'a, Result<(), ConnectionError>> {
        Box::pin(Connection::delete_checked(self, key, etag))
    }

    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        continuation: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage, ConnectionError>> {
        Box::pin(Connection::list_page(self, prefix, continuation))
    }
}

impl From<Connection> for Arc<dyn ObjectStore> {
    fn from(connection: Connection) -> Self {
        Arc::new(connection)
    }
}

#[cfg(test)]
mod namespace_tests;
