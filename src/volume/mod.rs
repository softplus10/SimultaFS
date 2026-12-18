//! Experimental encrypted S3 volume. Publication is durable at commit, not write().
use crate::{
    crypto::{self, SecretKey, encryption, kdf, naming, objects},
    format::{
        directory::{Directory, Entry},
        header::{Algorithm, Extension, Header, NamingConfig},
        inode::{self, InodeBody, InodeContent, InodeObject},
    },
    storage::{
        ObjectStore,
        s3::{ConnectionError, PutResult},
    },
};
use std::{
    fmt,
    fs::OpenOptions,
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Debug)]
pub enum Error {
    Other(ConnectionError),
    Conflict,
    LockLost,
    Exists,
    Missing,
    ChunkMissing,
    NotDirectory,
    Invalid,
    TooLarge,
    NotEmpty,
    Permission,
    IsDirectory,
    Unsupported,
    NoSpace,
    NoMemory,
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Other(e) => e.fmt(f),
            v => write!(f, "{v:?}"),
        }
    }
}
impl std::error::Error for Error {}
impl Error {
    pub(super) fn is_stale(&self) -> bool {
        matches!(self, Self::Other(e) if e.downcast_ref::<std::io::Error>()
            .is_some_and(|e| e.raw_os_error() == Some(libc::ESTALE)))
    }

    pub(super) fn stale() -> Self {
        std::io::Error::from_raw_os_error(libc::ESTALE).into()
    }

    /// Clone errno-relevant variants for additional observers while preserving
    /// raw OS error codes inside `Error::Other`.
    pub(super) fn clone_preserving_errno(&self, context: &str) -> Self {
        match self {
            Self::Conflict => Self::Conflict,
            Self::LockLost => Self::LockLost,
            Self::Exists => Self::Exists,
            Self::Missing => Self::Missing,
            Self::ChunkMissing => Self::ChunkMissing,
            Self::NotDirectory => Self::NotDirectory,
            Self::Invalid => Self::Invalid,
            Self::TooLarge => Self::TooLarge,
            Self::NotEmpty => Self::NotEmpty,
            Self::Permission => Self::Permission,
            Self::IsDirectory => Self::IsDirectory,
            Self::Unsupported => Self::Unsupported,
            Self::NoSpace => Self::NoSpace,
            Self::NoMemory => Self::NoMemory,
            Self::Other(source) => {
                if let Some(expired) =
                    source.downcast_ref::<crate::storage::namespace::UploadEpochExpired>()
                {
                    Self::Other((*expired).into())
                } else if let Some(code) = source
                    .downcast_ref::<std::io::Error>()
                    .and_then(|e| e.raw_os_error())
                {
                    Self::Other(std::io::Error::from_raw_os_error(code).into())
                } else {
                    Self::Other(format!("{context}: {source}").into())
                }
            }
        }
    }
}
impl From<ConnectionError> for Error {
    fn from(e: ConnectionError) -> Self {
        Self::Other(e)
    }
}
impl From<crypto::Error> for Error {
    fn from(e: crypto::Error) -> Self {
        Self::Other(e.into())
    }
}
impl From<crate::format::header::FormatError> for Error {
    fn from(e: crate::format::header::FormatError) -> Self {
        Self::Other(e.into())
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Other(e.into())
    }
}
impl From<tokio::task::JoinError> for Error {
    fn from(e: tokio::task::JoinError) -> Self {
        Self::Other(e.into())
    }
}
pub type Result<T> = std::result::Result<T, Error>;
pub(super) const CAS_ATTEMPTS: u32 = 16;
const NAMESPACE_ATTEMPTS: u32 = 64;

pub(super) async fn cas_backoff(attempt: u32) {
    tokio::time::sleep(std::time::Duration::from_millis(
        (5u64 << attempt.min(5)).min(160),
    ))
    .await;
}

pub(super) async fn retry_cas<T, F, Fut>(mut f: F) -> Result<T>
where
    F: FnMut(u32) -> Fut,
    Fut: std::future::Future<Output = Result<Option<T>>>,
{
    for attempt in 0..CAS_ATTEMPTS {
        if let Some(value) = f(attempt).await? {
            return Ok(value);
        }
    }
    Err(Error::Conflict)
}
mod bulk_create;
mod directory_index;
mod intervals;
pub use crate::format::header::GcPolicy;
mod keys;
pub use keys::{GcPolicyUpdate, HeaderSession, RestoreOptions};
mod file_index;
pub mod flock;
mod fsck;
mod gc;
mod online_batch;
mod online_gc;
pub use online_batch::{GcBatch, GcStatus};
mod orphan_gc;
pub use crate::storage::namespace::OrphanGcReport;
use online_gc::OnlineGcOptions;
pub use online_gc::OnlineGcReport;
pub mod resources;
pub use fsck::{FsckOptions, FsckReport};
pub use gc::{GcOptions, GcReport};
mod background_gc;
pub mod commit_queue;
pub use background_gc::BackgroundGc;
mod cow;

mod metadata;
mod namespace;

pub mod inode_cache;
mod packs;
mod scrub;
pub use scrub::{ScrubOptions, ScrubReport};
mod session;
mod snapshots;
pub use crate::format::snapshot::SnapshotInfo;
pub use snapshots::{CommittedView, SnapshotFile, SnapshotOptions, SnapshotView};
mod local_namespace;
pub mod persistent_writeback;
pub mod writeback;
mod writer_policy;
mod xattrs;
pub use metadata::MetadataUpdate;
pub use session::FileSession;
pub use session::export::{ConflictInfo, recover_writeback};
pub use writer_policy::{DEFAULT_CHUNK_SIZE, DEFAULT_PACK_SIZE, WriterPolicy};
pub use xattrs::XattrSetMode;

pub struct Volume {
    pub fs_id: [u8; 16],
    pub root: [u8; 16],
    store: Arc<dyn ObjectStore>,
    prefix: String,
    // Snapshot metadata has a private prefix; data AAD retains the live pack key.
    data_prefix: String,
    master: SecretKey,
    names: NamingConfig,
    suite: Algorithm,
    pub writer: WriterPolicy,
    gc_policy: GcPolicy,
    pub resources: Arc<resources::Resources>,
    packs: Arc<packs::PackWriter>,
    commits: Arc<Mutex<Option<Arc<commit_queue::CommitQueue>>>>,
    journal: Arc<Mutex<Option<Arc<persistent_writeback::Journal>>>>,
    local: Option<Arc<local_namespace::LocalNamespace>>,
}
#[derive(Clone)]
pub struct Loaded {
    pub body: InodeBody,
    pub object_extensions: Vec<Extension>,
    pub key: Arc<SecretKey>,
    pub suite: Algorithm,
    pub etag: String,
    index: Option<Arc<file_index::IndexState>>,
    _memory: Arc<resources::Memory>,

    /// Resolve private index-page keys in the same generation as this inode.
    _reader: Option<Arc<dyn ObjectStore>>,
}
type Piece = crate::format::inode::ChunkSlice;

fn pieces(body: &InodeBody) -> Vec<Piece> {
    match &body.content {
        InodeContent::Chunks(c) => c.extents.clone(),
        _ => vec![],
    }
}

impl Volume {
    pub fn set_metadata_cache_ttl(&self, ttl: std::time::Duration) -> Result<()> {
        self.store
            .namespace_store()
            .ok_or(Error::Invalid)?
            .set_read_cache_ttl(ttl)?;
        Ok(())
    }
    pub(super) async fn metadata_read_view(&self) -> Result<Arc<Self>> {
        let store = if let Some(local) = self.local_namespace() {
            local.refresh_if_needed(self, false).await?;
            local.read_view()
        } else if self.store.is_transaction_view() {
            self.store.clone()
        } else {
            self.store
                .namespace_store()
                .ok_or(Error::Invalid)?
                .metadata_read_view()
                .await?
        };
        Ok(Arc::new(self.view(store)))
    }
    pub(super) async fn read_transaction<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: FnOnce(Arc<Self>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        operation(self.metadata_read_view().await?).await
    }
    pub(super) async fn fresh_read_view(&self) -> Result<Arc<Self>> {
        let store = if let Some(local) = self.local_namespace() {
            // Deferred writes validate this local baseline at the remote root CAS.
            // A synchronous remote refresh here would serialize every cached write.
            local.read_view()
        } else if self.store.is_transaction_view() {
            self.store.clone()
        } else {
            self.store
                .namespace_store()
                .ok_or(Error::Invalid)?
                .read_view()
                .await?
        };
        Ok(Arc::new(self.view(store)))
    }
    /// Every operation observes one root and publishes its entire write set with one CAS.
    pub(super) async fn transaction<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: Fn(Arc<Self>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        if self.store.is_transaction_view() {
            return operation(Arc::new(self.view(self.store.clone()))).await;
        }
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let mut retry_cost = std::time::Duration::ZERO;
        for attempt in 0..NAMESPACE_ATTEMPTS {
            let started = std::time::Instant::now();
            let transaction = namespace.begin().await?;
            let view = Arc::new(self.view(transaction.clone()));
            let result = match operation(view).await {
                Err(error) if error.is_stale() => continue,
                result => result?,
            };
            if namespace.commit(&transaction).await? {
                return Ok(result);
            }
            retry_cost = retry_cost.max(started.elapsed());
            // Wait before acquiring the next snapshot. Waiting with a read set
            // already captured can starve this operation under continuous writers.
            // A single collision retries immediately, including EEXIST lookup.
            if attempt > 0 {
                transaction.backoff(retry_cost).await;
            }
        }
        Err(Error::Conflict)
    }
    /// Offline administration fails on any concurrent metadata change; it never reruns a scan.
    pub(super) async fn transaction_once<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: Fn(Arc<Self>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        if self.store.is_transaction_view() {
            return operation(Arc::new(self.view(self.store.clone()))).await;
        }
        let namespace = self
            .store
            .namespace_store()
            .ok_or(Error::Invalid)?
            .with_empty_caches();
        let transaction = namespace.begin().await?;
        transaction.require_unchanged_root();
        match operation(Arc::new(self.view(transaction.clone()))).await {
            Ok(result) => match namespace.commit(&transaction).await {
                Ok(true) => Ok(result),
                Ok(false) => Err(Error::Conflict),
                Err(e) => Err(e.into()),
            },
            Err(e) => Err(e),
        }
    }
    #[cfg(test)]
    fn cold_view(&self) -> Self {
        self.view(Arc::new(
            self.store.namespace_store().unwrap().with_empty_caches(),
        ))
    }
    #[cfg(test)]
    async fn physical_name(&self, key: &str) -> String {
        self.store
            .namespace_store()
            .unwrap()
            .physical_name(key)
            .await
            .unwrap()
    }
    fn view(&self, store: Arc<dyn ObjectStore>) -> Self {
        Self {
            fs_id: self.fs_id,
            root: self.root,
            store,
            prefix: self.prefix.clone(),
            data_prefix: self.data_prefix.clone(),
            master: SecretKey::from_bytes(self.master.0),
            names: self.names.clone(),
            suite: self.suite.clone(),
            writer: self.writer,
            gc_policy: self.gc_policy,
            resources: self.resources.clone(),
            packs: self.packs.clone(),
            commits: self.commits.clone(),
            journal: self.journal.clone(),
            local: self.local.clone(),
        }
    }
    pub(super) async fn load_writable(&self, id: [u8; 16]) -> Result<Loaded> {
        let loaded = self.load(id).await?;
        if loaded.body.deleted {
            return Err(Error::Missing);
        }
        Ok(loaded)
    }
    #[cfg(test)]
    async fn replace_directory(&self, id: [u8; 16], directory: &Directory) -> Result<()> {
        self.transaction(|v| async move {
            let loaded = v.load_writable(id).await?;
            let (content, retired) = v.prepare_directory(&loaded, directory).await?;
            let mut body = loaded.body.clone();
            body.content = content;
            body.nlink = 2 + directory
                .entries
                .iter()
                .filter(|e| e.kind == inode::DIRECTORY)
                .count() as u32;
            body.generation += 1;
            v.publish(&loaded, &body, Some(&loaded.etag)).await?;
            v.delete_objects(retired).await;
            Ok(())
        })
        .await
    }
    pub(super) async fn delete_objects(&self, names: impl IntoIterator<Item = String>) {
        let mut jobs = tokio::task::JoinSet::new();
        let mut names = names.into_iter();
        loop {
            while jobs.len() < self.writer.parallelism {
                let Some(name) = names.next() else { break };
                let store = self.store.clone();
                jobs.spawn(async move {
                    if let Err(error) = store.delete(&name).await {
                        log::warn!("retired object deletion failed for {name}: {error}");
                    }
                });
            }
            match jobs.join_next().await {
                Some(Err(error)) => log::warn!("retired object deletion task failed: {error}"),
                Some(Ok(())) => {}
                None => break,
            }
        }
    }
    /// Change one selected keyslot with one exact header CAS.
    pub async fn change_key(
        store: impl Into<Arc<dyn ObjectStore>>,
        prefix: &str,
        slot: Option<[u8; 16]>,
        old_password: &[u8],
        new_password: &[u8],
    ) -> Result<()> {
        HeaderSession::open(store, prefix)
            .await?
            .change_key(slot, old_password, new_password)
            .await
    }
    fn validate_policy(prefix: &str, writer: WriterPolicy) -> Result<()> {
        writer.validate()?;
        if prefix.is_empty() || !prefix.ends_with('/') || prefix.len() > 800 {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    pub async fn format(
        store: impl Into<Arc<dyn ObjectStore>>,
        prefix: String,
        password: &[u8],
        writer: WriterPolicy,
    ) -> Result<Arc<Self>> {
        Self::format_with_metadata(
            store,
            prefix,
            password,
            writer,
            crate::format::metadata::Metadata::new(0, 0, 0o755),
        )
        .await
    }
    pub async fn format_with_metadata(
        store: impl Into<Arc<dyn ObjectStore>>,
        prefix: String,
        password: &[u8],
        writer: WriterPolicy,
        metadata: crate::format::metadata::Metadata,
    ) -> Result<Arc<Self>> {
        Self::format_with_metadata_and_gc_policy(
            store,
            prefix,
            password,
            writer,
            metadata,
            GcPolicy::default(),
        )
        .await
    }
    pub async fn format_with_metadata_and_gc_policy(
        store: impl Into<Arc<dyn ObjectStore>>,
        prefix: String,
        password: &[u8],
        writer: WriterPolicy,
        metadata: crate::format::metadata::Metadata,
        gc_policy: GcPolicy,
    ) -> Result<Arc<Self>> {
        gc_policy.validate()?;
        let store = store.into();
        Self::validate_policy(&prefix, writer)?;
        if store
            .get(&format!("{prefix}header"), crate::format::header::MAX_SIZE)
            .await?
            .is_some()
        {
            return Err(Error::Exists);
        }
        let suite = encryption::algorithm(encryption::XCHACHA20_POLY1305)?;
        let root = crypto::random_array()?;
        let (header, unlocked) = objects::create_header_with_gc_policy(
            password,
            root,
            &suite,
            &kdf::argon2id::Parameters::recommended()?,
            gc_policy,
        )?;
        let namespace = crate::storage::namespace::NamespaceStore::new(
            store,
            prefix.clone(),
            header.filesystem_id,
            kdf::derive(
                &unlocked.master_key,
                &header.filesystem_id,
                kdf::Purpose::Namespace,
            )?,
            header.protected.algorithm.clone(),
        )
        .with_epoch_target(unlocked.config.gc.target_objects);
        namespace.initialize().await?;
        let store: Arc<dyn ObjectStore> = Arc::new(namespace);
        let volume = Arc::new(Self {
            fs_id: header.filesystem_id,
            root,
            store,
            data_prefix: prefix.clone(),
            prefix,
            master: unlocked.master_key,
            names: unlocked.config.naming.clone(),
            suite,
            writer,
            gc_policy: unlocked.config.gc,
            resources: Arc::new(resources::Resources::default()),
            packs: Arc::default(),
            commits: Arc::default(),
            journal: Arc::default(),
            local: None,
        });
        volume
            .transaction(|v| {
                let metadata = metadata.clone();
                async move {
                    v.create_inode(root, inode::DIRECTORY, metadata).await?;
                    v.publish_snapshot_catalog(
                        &crate::format::snapshot::Catalog::default(),
                        &[],
                        None,
                    )
                    .await
                }
            })
            .await?;
        match volume
            .store
            .put(&format!("{}header", volume.prefix), header.encode()?, None)
            .await?
        {
            PutResult::Applied(_) => Ok(volume),
            PutResult::Conflict => Err(Error::Exists),
        }
    }
    pub async fn open(
        store: impl Into<Arc<dyn ObjectStore>>,
        prefix: String,
        password: &[u8],
        slot: Option<[u8; 16]>,
        writer: WriterPolicy,
    ) -> Result<Arc<Self>> {
        let store = store.into();
        Self::validate_policy(&prefix, writer)?;
        let stored = store
            .get(&format!("{prefix}header"), crate::format::header::MAX_SIZE)
            .await?
            .ok_or(Error::Missing)?;
        let header = Header::decode(&stored.bytes)?;
        Self::open_header(store, prefix, password, slot, writer, header).await
    }
    async fn open_header(
        store: Arc<dyn ObjectStore>,
        prefix: String,
        password: &[u8],
        slot: Option<[u8; 16]>,
        writer: WriterPolicy,
        header: Header,
    ) -> Result<Arc<Self>> {
        Self::validate_policy(&prefix, writer)?;
        let id = keys::select_slot(&header, slot)?;
        let unlocked = objects::unlock_header(&header, password, &id)?;
        let namespace = crate::storage::namespace::NamespaceStore::new(
            store,
            prefix.clone(),
            header.filesystem_id,
            kdf::derive(
                &unlocked.master_key,
                &header.filesystem_id,
                kdf::Purpose::Namespace,
            )?,
            header.protected.algorithm.clone(),
        )
        .with_epoch_target(unlocked.config.gc.target_objects);

        let store: Arc<dyn ObjectStore> = Arc::new(namespace);
        let volume = Arc::new(Self {
            fs_id: header.filesystem_id,
            root: unlocked.config.root_inode,
            store,
            data_prefix: prefix.clone(),
            prefix,
            master: unlocked.master_key,
            names: unlocked.config.naming.clone(),
            suite: header.protected.algorithm,
            writer,
            gc_policy: unlocked.config.gc,
            resources: Arc::new(resources::Resources::default()),
            packs: Arc::default(),
            commits: Arc::default(),
            journal: Arc::default(),
            local: None,
        });
        volume.load(volume.root).await?;
        volume.read_snapshot_catalog().await?;
        Ok(volume)
    }
    pub fn gc_policy(&self) -> GcPolicy {
        self.gc_policy
    }

    /// Ordered storage route. Kept separate from the per-inode encryption AAD.
    pub fn inode_name(&self, id: &[u8; 16]) -> Result<String> {
        Ok(format!(
            "{}~inode:{}:{}",
            self.prefix,
            uuid::Uuid::from_bytes(*id).simple(),
            naming::inode(&self.names, &self.fs_id, id)?
        ))
    }
    pub(super) fn inode_aad_name(&self, id: &[u8; 16]) -> Result<String> {
        Ok(format!(
            "{}{}",
            self.prefix,
            naming::inode(&self.names, &self.fs_id, id)?
        ))
    }
    fn allocate_inode(&self, parent: &[u8; 16]) -> Result<[u8; 16]> {
        let group = naming::birth_group(&self.names, &self.fs_id, parent)?;
        let mut id = crypto::random_array()?;
        id[..8].copy_from_slice(&group);
        Ok(id)
    }
    fn chunk_name(
        &self,
        config: &NamingConfig,
        allocation: &[u8; 16],
        index: u64,
    ) -> Result<String> {
        Ok(format!(
            "{}{}",
            self.prefix,
            naming::chunk(config, &self.fs_id, allocation, index)?
        ))
    }
    fn data_name(&self, object: &[u8; 16]) -> String {
        self.store
            .namespace_store()
            .expect("pack requires namespace")
            .pack_name(*object)
    }
    fn data_record_len(piece: &Piece, suite: &Algorithm) -> Result<usize> {
        Ok(piece.chunk_len as usize + encryption::nonce_size(suite)? + encryption::TAG_SIZE)
    }
    async fn read_data_record(
        &self,
        piece: &Piece,
        suite: &Algorithm,
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        let name = self.data_name(&piece.object);
        let record = self
            .store
            .get_data_range(
                &name,
                piece.record_offset,
                Self::data_record_len(piece, suite)?,
            )
            .await?
            .ok_or(Error::ChunkMissing)?;
        self.open_data_record(&name, piece, suite, &record.bytes)
    }
    fn open_data_record(
        &self,
        name: &str,
        piece: &Piece,
        suite: &Algorithm,
        bytes: &[u8],
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        let context = crate::format::data_chunk::RecordContext {
            filesystem_id: &self.fs_id,
            data_id: &piece.data.id,
            object_key: name,
            offset: piece.record_offset,
        };
        let key = SecretKey::from_bytes(piece.data.key);
        Ok(objects::open_record(
            &key,
            &context,
            suite,
            piece.chunk_len,
            bytes,
        )?)
    }
    pub async fn inode_etag(&self, id: [u8; 16]) -> Result<String> {
        Ok(self.store.head_etag(&self.inode_name(&id)?).await?)
    }
    pub async fn load(&self, id: [u8; 16]) -> Result<Loaded> {
        if !self.store.is_transaction_view() {
            return Box::pin(async { self.metadata_read_view().await?.load(id).await }).await;
        }
        let name = self.inode_name(&id)?;
        let stored = self
            .store
            .get(&name, inode::MAX_INODE_SIZE)
            .await?
            .ok_or(Error::Missing)?;
        let memory = Arc::new(
            self.resources
                .memory(stored.bytes.len() as u64 * 8 + 4096)?,
        );
        let object = InodeObject::decode(&stored.bytes)?;
        let (key, body) = objects::open_inode(
            &self.master,
            &self.fs_id,
            &self.inode_aad_name(&id)?,
            &id,
            &object,
        )?;
        let mut loaded = Loaded {
            body,
            object_extensions: object.extensions,
            key: Arc::new(key),
            suite: object.protected.algorithm,
            etag: stored.etag,
            index: None,
            _memory: memory,

            _reader: None,
        };
        if let InodeContent::Indexed(root) = &loaded.body.content {
            let mut roots = [&root.extents, &root.versions]
                .into_iter()
                .flatten()
                .map(|r| self.file_page_name(&loaded, &r.child))
                .collect::<Result<Vec<_>>>()?;
            if let Some(tree) = &root.packs {
                roots.push(self.file_page_id(&loaded, &tree.id)?);
            }
            loaded._reader = Some(
                self.store
                    .index_reader(&roots)
                    .unwrap_or_else(|| self.store.clone()),
            );
        }
        Ok(loaded)
    }
    async fn publish(
        &self,
        loaded: &Loaded,
        body: &InodeBody,
        expected: Option<&str>,
    ) -> Result<String> {
        self.publish_raw(loaded, body, expected).await
    }
    async fn publish_raw(
        &self,
        loaded: &Loaded,
        body: &InodeBody,
        expected: Option<&str>,
    ) -> Result<String> {
        if expected.is_some() && loaded.body.nlink == 0 && body.nlink != 0 {
            return Err(Error::Missing);
        }
        let name = self.inode_name(&body.id)?;
        let object = objects::seal_inode_with_extensions(
            &self.master,
            &loaded.key,
            &self.fs_id,
            &self.inode_aad_name(&body.id)?,
            &loaded.suite,
            body,
            loaded.object_extensions.clone(),
        )?;
        match self.store.put(&name, object.encode()?, expected).await? {
            PutResult::Applied(etag) => {
                if self.store.capture_generation().is_some() {
                    self.record_inode_refs(body, &etag)?;
                }
                Ok(etag)
            }
            PutResult::Conflict => Err(Error::Conflict),
        }
    }
    // Preuploads and journal replay stage the final revision separately. Record
    // its absolute count in the same transaction that publishes that revision.
    fn record_inode_refs(&self, body: &InodeBody, etag: &str) -> Result<()> {
        self.store.rc_inode(body.id, body.nlink)?;
        if body.nlink == 0 {
            self.store.retire_inode(body.id, etag.to_owned())?;
        }
        Ok(())
    }
    async fn create_inode(
        &self,
        id: [u8; 16],
        kind: u8,
        metadata: crate::format::metadata::Metadata,
    ) -> Result<Loaded> {
        let content = if kind == inode::DIRECTORY {
            Directory::default().encode()?
        } else {
            Vec::new()
        };
        self.create_inode_content(id, kind, metadata, content).await
    }
    async fn create_inode_content(
        &self,
        id: [u8; 16],
        kind: u8,
        metadata: crate::format::metadata::Metadata,
        content: Vec<u8>,
    ) -> Result<Loaded> {
        let content_memory = content.len() as u64 * 8 + 4096;
        let mut loaded = Loaded {
            body: InodeBody {
                id,
                kind,
                generation: 0,
                metadata,
                deleted: false,
                nlink: if kind == inode::DIRECTORY { 2 } else { 1 },

                mutations: vec![],
                xattrs: Default::default(),
                access_acl: None,
                default_acl: None,
                writeback_receipt: None,
                content: InodeContent::Inline(content),
                extensions: vec![],
            },
            object_extensions: vec![],
            key: Arc::new(SecretKey::generate()?),
            suite: self.suite.clone(),
            etag: String::new(),
            index: None,
            _memory: Arc::new(self.resources.memory(content_memory)?),

            _reader: None,
        };
        loaded.etag = self.publish(&loaded, &loaded.body, None).await?;
        Ok(loaded)
    }
    pub(super) async fn read_consistent<T, F, Fut>(&self, id: [u8; 16], mut f: F) -> Result<T>
    where
        F: FnMut(Loaded) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        for _ in 0..CAS_ATTEMPTS {
            let loaded = self.load(id).await?;
            let etag = loaded.etag.clone();
            match f(loaded).await {
                Err(Error::ChunkMissing) if self.inode_etag(id).await? != etag => continue,
                result => return result,
            }
        }
        Err(Error::Conflict)
    }
    pub async fn list(&self, id: [u8; 16]) -> Result<Vec<Entry>> {
        self.read_transaction(|v| async move { v.list_inner(id).await })
            .await
    }
    async fn list_inner(&self, id: [u8; 16]) -> Result<Vec<Entry>> {
        self.read_consistent(id, |loaded| async move {
            Ok(self.directory(&loaded).await?.entries)
        })
        .await
    }
    pub async fn update_metadata(
        &self,
        id: [u8; 16],
        update: &MetadataUpdate,
        actor: (u32, u32),
    ) -> Result<Loaded> {
        if let Some(queue) = self.commit_queue() {
            return queue
                .submit(commit_queue::Mutation::Metadata {
                    id,
                    update: update.clone(),
                    actor,
                })
                .await?
                .loaded();
        }
        // Capture the baseline in the first transaction's pinned root, and
        // retain it across retries so overlapping edits and ABA still conflict.
        let baseline = tokio::sync::OnceCell::new();
        self.transaction(|v| {
            let baseline = &baseline;
            async move {
                let (loaded, desired) = baseline
                    .get_or_try_init(|| async {
                        let loaded = v.load(id).await?;
                        let desired = update.apply(&loaded.body.metadata, actor)?;
                        Ok::<_, Error>((loaded, desired))
                    })
                    .await?;
                v.update_metadata_inner(id, update, actor, loaded, desired)
                    .await
            }
        })
        .await
    }
    async fn update_metadata_inner(
        &self,
        id: [u8; 16],
        update: &MetadataUpdate,
        actor: (u32, u32),
        baseline: &Loaded,
        desired: &crate::format::metadata::Metadata,
    ) -> Result<Loaded> {
        retry_cas(|_| async {
            let loaded = match self.load_writable(id).await {
                Ok(l) => l,
                Err(Error::Conflict) => {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    return Ok(None);
                }
                Err(e) => return Err(e),
            };
            if update.is_empty() {
                return Ok(Some(loaded));
            }
            let mut body = loaded.body.clone();
            update.apply(&body.metadata, actor)?;
            let different = update.different_fields(desired, &body.metadata);
            if body.mutations.iter().any(|m| {
                m.generation > baseline.body.generation && m.attribute_fields & different != 0
            }) {
                return Err(Error::Conflict);
            }
            body.metadata = update.rebase(&baseline.body.metadata, &body.metadata, desired)?;
            body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
            let generation = body.generation;
            if let InodeContent::Indexed(root) = &mut body.content {
                // Attribute generations are already authenticated in the
                // descriptor. No data or version page changes in this case.
                for i in 0..5 {
                    if different & (1 << i) != 0 && root.flags[i + 1] > baseline.body.generation {
                        return Err(Error::Conflict);
                    }
                    if update.fields() & (1 << i) != 0 {
                        root.flags[i + 1] = generation
                    }
                }
                if loaded.body.metadata.mode & 0o777 != body.metadata.mode & 0o777
                    && let Some(acl) = &mut body.access_acl
                {
                    acl.chmod(body.metadata.mode)
                }
                let memory = Arc::new(
                    self.resources
                        .memory(body.encoded_len()? as u64 * 8 + 4096)?,
                );
                return match self.publish(&loaded, &body, Some(&loaded.etag)).await {
                    Ok(etag) => Ok(Some(Loaded {
                        body,
                        etag,
                        _memory: memory,
                        ..loaded
                    })),
                    Err(Error::Conflict) => Ok(None),
                    Err(e) => Err(e),
                };
            }
            record_mutation(
                &mut body,
                inode::Mutation {
                    generation,
                    size_changed: false,
                    attribute_fields: update.fields(),
                    ranges: vec![],
                },
            )?;
            match self.publish_file(&loaded, body).await {
                Ok(next) => Ok(Some(next)),
                Err(Error::Conflict) => Ok(None),
                Err(e) => Err(e),
            }
        })
        .await
    }
    /// Async session opening, including a possible durable owner handoff.
    pub async fn open_file(
        self: &Arc<Self>,
        loaded: Loaded,
        cache_dir: &Path,
    ) -> Result<FileSession> {
        let volume = self.clone();
        let cache_dir = cache_dir.to_owned();
        tokio::task::spawn_blocking(move || volume.file(loaded, &cache_dir)).await?
    }
    /// Synchronous variant; async callers should use open_file.
    pub fn file(self: &Arc<Self>, loaded: Loaded, cache_dir: &Path) -> Result<FileSession> {
        if loaded.body.nlink == 0 {
            return Err(Error::Missing);
        }
        let mut session = self.file_unrestored(loaded, cache_dir)?;
        session.adopt_pending()?;
        Ok(session)
    }
    fn file_unrestored(self: &Arc<Self>, loaded: Loaded, cache_dir: &Path) -> Result<FileSession> {
        self.ensure_usable(loaded.body.id)?;
        if loaded.body.kind != inode::FILE {
            return Err(Error::IsDirectory);
        }
        std::fs::create_dir_all(cache_dir)?;
        let path = cache_dir.join(format!(
            "simultafs-{}",
            naming::inode(&self.names, &self.fs_id, &crypto::random_array()?)?
        ));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        std::fs::remove_file(path)?; // anonymous plaintext spool, removed automatically on process exit
        let size = loaded.body.size()?;
        if self.journal().is_none() || size > persistent_writeback::SMALL_FILE_LIMIT as u64 {
            file.set_len(size)?;
        }
        FileSession::new(self.clone(), loaded, file, size, cache_dir.to_owned())
    }
}

/// Compact last-writer versions, not a bounded-age history. Old handles can
/// still merge untouched ranges after arbitrarily many unrelated commits.
fn record_mutation(body: &mut InodeBody, mut next: inode::Mutation) -> Result<()> {
    let next_ranges = intervals::IntervalSet::from_ranges(next.ranges);
    for old in &mut body.mutations {
        if next.size_changed {
            old.size_changed = false;
        }
        old.attribute_fields &= !next.attribute_fields;
        let mut remaining = intervals::IntervalSet::from_ranges(std::mem::take(&mut old.ranges));
        remaining.subtract(&next_ranges);
        old.ranges = remaining.into_vec();
    }
    next.ranges = next_ranges.into_vec();
    body.mutations
        .retain(|m| !m.ranges.is_empty() || m.size_changed || m.attribute_fields != 0);
    body.mutations.push(next);
    if body.mutations.len() > crate::format::file_index::MAX_ENTRIES as usize
        || body.mutations.iter().map(|m| m.ranges.len()).sum::<usize>()
            > crate::format::file_index::MAX_ENTRIES as usize
    {
        return Err(Error::TooLarge);
    }
    Ok(())
}
