//! Opt-in, encrypted, fsync-backed local intents. Shared remote schemas stay v9/v13/v4.
//! An authenticated inode extension proves publication after a lost local ACK.
use super::{Error, Result, Volume};
use crate::{
    crypto::{self, SecretKey, encryption, kdf},
    format::{
        header::{Extension, SealedRegion},
        inode,
        metadata::Metadata,
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, File, OpenOptions},
    io::{Read, Write},
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
        },
    },
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use zeroize::{Zeroize, Zeroizing};

pub const SMALL_FILE_LIMIT: usize = 64 * 1024;
const MAX_RECORD: usize = 256 * 1024;
const MAX_ENTRIES: usize = 65_536;
const MARKER: u16 = 0xb001;
const MAGIC: &[u8; 8] = b"SMTFSWJ1";
const MARKER_MAGIC: &[u8; 8] = b"SMTFSWB1";
type Id = [u8; 16];

#[derive(Clone, Debug)]
pub struct Options {
    pub directory: PathBuf,
    /// Stable endpoint/bucket identity, without credentials. Prefix and fs ID are added internally.
    pub destination: String,
    pub max_bytes: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Receipt {
    pub inode: Id,
    pub intent: Id,
    pub sequence: u64,
}
#[derive(Serialize, Deserialize)]
pub(super) struct Patch {
    pub offset: u64,
    pub bytes: Vec<u8>,
}
impl Drop for Patch {
    fn drop(&mut self) {
        self.bytes.zeroize();
    }
}
#[derive(Serialize, Deserialize)]
pub(super) struct Intent {
    pub inode: Id,
    pub intent: Id,
    pub sequence: u64,
    pub base_etag: String,
    pub size: u64,
    pub visible: u64,
    pub metadata: Metadata,
    pub patches: Vec<Patch>,
    pub resize_ranges: Vec<(u64, u64)>,
    pub resized: bool,
    pub append: bool,
    pub fields: u8,
    pub actor: Option<(u32, u32)>,
}
impl Intent {
    pub fn validate(&self) -> Result<()> {
        self.metadata.validate()?;
        if self.inode == [0; 16]
            || self.intent == [0; 16]
            || self.sequence == 0
            || self.size > SMALL_FILE_LIMIT as u64
            || self.visible > self.size
            || self.base_etag.is_empty()
            || self.base_etag.len() > 256
            || self.fields & !31 != 0
            || self.patches.len() > SMALL_FILE_LIMIT
            || self.resize_ranges.len() > 65536
        {
            return Err(Error::Invalid);
        }
        let mut end = 0;
        for patch in &self.patches {
            let next = patch
                .offset
                .checked_add(patch.bytes.len() as u64)
                .ok_or(Error::TooLarge)?;
            if patch.bytes.is_empty() || patch.offset < end || next > self.size {
                return Err(Error::Invalid);
            }
            end = next;
        }
        if self
            .resize_ranges
            .iter()
            .any(|(a, b)| a >= b || *b > i64::MAX as u64)
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    pub fn receipt(&self) -> Receipt {
        Receipt {
            inode: self.inode,
            intent: self.intent,
            sequence: self.sequence,
        }
    }
}
struct Descriptor {
    receipt: Receipt,
    len: u64,
    // A failed directory sync must never authorize retiring an older ACKed record.
    durable: bool,
}
#[derive(Default)]
struct State {
    files: BTreeMap<Id, Descriptor>,
    latest: BTreeMap<Id, Receipt>,
    sequences: BTreeMap<Id, u64>,
    owners: BTreeMap<Id, Id>,
    memory: Option<super::resources::Memory>,
    bytes: u64,
}
pub struct Journal {
    directory: PathBuf,
    _lock: File,
    dir: File,
    key: SecretKey,
    aad: Vec<u8>,
    max_bytes: u64,
    state: Mutex<State>,
    ready: std::sync::atomic::AtomicBool,
    recovery: tokio::sync::Mutex<()>,
    #[cfg(test)]
    pub(super) fail_ack: std::sync::atomic::AtomicBool,
    #[cfg(test)]
    pub(super) fail_checkpoint_sync: std::sync::atomic::AtomicBool,
}
fn secure_file(path: &Path) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let m = file.metadata()?;
    if !m.is_file()
        || m.uid() != unsafe { libc::geteuid() }
        || m.mode() & 0o077 != 0
        || m.nlink() != 1
    {
        return Err(Error::Other(
            "writeback files must be private, regular, singly linked files owned by this user"
                .into(),
        ));
    }
    Ok(file)
}
impl Journal {
    fn path(&self, id: &Id) -> PathBuf {
        self.directory
            .join(format!("{}.pending", uuid::Uuid::from_bytes(*id).simple()))
    }
    fn seal(&self, name: &str, plain: &[u8]) -> Result<Vec<u8>> {
        let mut region =
            encryption::region(encryption::algorithm(encryption::XCHACHA20_POLY1305)?)?;
        let mut aad = self.aad.clone();
        aad.extend_from_slice(name.as_bytes());
        encryption::seal(&mut region, &self.key, &aad, plain)?;
        let mut bytes = MAGIC.to_vec();
        bytes.extend(postcard::to_allocvec(&region).map_err(|e| Error::Other(e.into()))?);
        if bytes.len() > MAX_RECORD {
            return Err(Error::TooLarge);
        }
        Ok(bytes)
    }
    fn open(&self, name: &str, bytes: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        if bytes.len() > MAX_RECORD || !bytes.starts_with(MAGIC) {
            return Err(Error::Invalid);
        }
        let region: SealedRegion =
            postcard::from_bytes(&bytes[8..]).map_err(|e| Error::Other(e.into()))?;
        if region.algorithm != encryption::algorithm(encryption::XCHACHA20_POLY1305)? {
            return Err(Error::Invalid);
        }
        let mut aad = self.aad.clone();
        aad.extend_from_slice(name.as_bytes());
        Ok(encryption::open(&region, &self.key, &aad)?)
    }
    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        let mut bytes = vec![];
        secure_file(path)?
            .take(MAX_RECORD as u64 + 1)
            .read_to_end(&mut bytes)?;
        if bytes.len() > MAX_RECORD {
            return Err(Error::TooLarge);
        }
        Ok(bytes)
    }
    fn atomic_create(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        let temp = self.directory.join(format!(
            "{}.tmp",
            uuid::Uuid::from_bytes(crypto::random_uuid()?).simple()
        ));
        let result = (|| {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&temp)?;
            file.write_all(bytes)?;
            file.sync_all()?;
            // Fresh UUID destinations never replace a previously acknowledged intent.
            let old =
                std::ffi::CString::new(temp.as_os_str().as_bytes()).map_err(|_| Error::Invalid)?;
            let new =
                std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| Error::Invalid)?;
            if unsafe {
                libc::renameat2(
                    libc::AT_FDCWD,
                    old.as_ptr(),
                    libc::AT_FDCWD,
                    new.as_ptr(),
                    libc::RENAME_NOREPLACE,
                )
            } != 0
            {
                return Err(std::io::Error::last_os_error().into());
            }
            #[cfg(test)]
            if self
                .fail_checkpoint_sync
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                return Err(Error::Other(
                    "injected checkpoint directory sync failure".into(),
                ));
            }
            self.dir.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp);
        }
        result
    }
    fn load_intent(&self, id: &Id) -> Result<Intent> {
        let name = format!("{}.pending", uuid::Uuid::from_bytes(*id).simple());
        let plain = self.open(&name, &self.read(&self.path(id))?)?;
        let intent: Intent = postcard::from_bytes(&plain).map_err(|e| Error::Other(e.into()))?;
        intent.validate()?;
        if intent.intent != *id {
            return Err(Error::Invalid);
        }
        Ok(intent)
    }
    fn build(volume: &Volume, options: Options) -> Result<Arc<Self>> {
        if options.destination.is_empty()
            || options.destination.len() > 4096
            || options.max_bytes < 2 * MAX_RECORD as u64
        {
            return Err(Error::Invalid);
        }
        if !options.directory.exists() {
            DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&options.directory)?;
        }
        let meta = fs::symlink_metadata(&options.directory)?;
        if !meta.is_dir()
            || meta.file_type().is_symlink()
            || meta.uid() != unsafe { libc::geteuid() }
            || meta.mode() & 0o077 != 0
        {
            return Err(Error::Other("writeback directory must be a real private directory owned by this user (chmod 700)".into()));
        }
        let directory = options.directory.canonicalize()?;
        // Persist the directory itself, including any parents newly created by
        // the CLI, before acknowledging files inside it.
        for parent in directory.ancestors() {
            File::open(parent)?.sync_all()?;
        }
        let dir = File::open(&directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(directory.join(".lock"))?;
        let m = lock.metadata()?;
        if !m.is_file()
            || m.uid() != unsafe { libc::geteuid() }
            || m.mode() & 0o077 != 0
            || m.nlink() != 1
        {
            return Err(Error::Invalid);
        }
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(Error::Other(
                "writeback cache is already in use by another process".into(),
            ));
        }
        let mut aad = b"SimultaFS/local-writeback/v1\0".to_vec();
        aad.extend(
            postcard::to_allocvec(&(volume.fs_id, &volume.prefix, &options.destination))
                .map_err(|e| Error::Other(e.into()))?,
        );
        let key = kdf::derive(&volume.master, &volume.fs_id, kdf::Purpose::LocalWriteback)?;
        let journal = Arc::new(Self {
            directory,
            _lock: lock,
            dir,
            key,
            aad,
            max_bytes: options.max_bytes,
            state: Mutex::default(),
            ready: std::sync::atomic::AtomicBool::new(false),
            recovery: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            fail_ack: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_checkpoint_sync: std::sync::atomic::AtomicBool::new(false),
        });
        journal.state.lock().unwrap().memory = Some(volume.resources.memory(0)?);
        let _scan_memory = volume.resources.work_memory(4 * MAX_RECORD as u64)?;
        let meta = journal.directory.join("cache.meta");
        if meta.exists() {
            let plain = journal.open("cache.meta", &journal.read(&meta)?)?;
            if plain.as_slice() != b"SimultaFS encrypted writeback v1" {
                return Err(Error::Invalid);
            }
        } else {
            // Never adopt a nonempty directory from another application or lose old intents.
            for e in fs::read_dir(&journal.directory)? {
                let e = e?;
                let name = e.file_name();
                let n = name.to_str().ok_or(Error::Invalid)?;
                if n != ".lock" && !is_temp(n) {
                    return Err(Error::Other(
                        "uninitialized writeback directory is not empty".into(),
                    ));
                }
            }
            journal.atomic_create(
                &meta,
                &journal.seal("cache.meta", b"SimultaFS encrypted writeback v1")?,
            )?;
        }
        let mut state = journal.state.lock().unwrap();
        let mut obsolete = vec![];
        for e in fs::read_dir(&journal.directory)? {
            let e = e?;
            let name = e.file_name();
            let n = name.to_str().ok_or(Error::Invalid)?;
            if n == ".lock" || n == "cache.meta" {
                continue;
            }
            if is_temp(n) {
                obsolete.push(e.path());
                continue;
            }
            let id = n
                .strip_suffix(".pending")
                .filter(|v| v.len() == 32)
                .and_then(|v| uuid::Uuid::parse_str(v).ok())
                .ok_or(Error::Invalid)?
                .into_bytes();
            if state.files.len() >= MAX_ENTRIES {
                return Err(Error::TooLarge);
            }
            account(&mut state, 1024)?;
            let intent = journal.load_intent(&id)?;
            let len = fs::metadata(e.path())?.len();
            state.bytes = state.bytes.checked_add(len).ok_or(Error::TooLarge)?;
            if state.bytes > journal.max_bytes {
                return Err(Error::NoSpace);
            }
            let receipt = intent.receipt();
            if let Some(old) = state.latest.get(&receipt.inode)
                && old.sequence == receipt.sequence
            {
                return Err(Error::Other("duplicate writeback sequence".into()));
            }
            if state
                .latest
                .get(&receipt.inode)
                .is_none_or(|r| r.sequence < receipt.sequence)
            {
                state.latest.insert(receipt.inode, receipt);
            }
            let seq = state.sequences.entry(receipt.inode).or_default();
            *seq = (*seq).max(receipt.sequence);
            state.files.insert(
                id,
                Descriptor {
                    receipt,
                    len,
                    durable: true,
                },
            );
        }
        // All persistent records are authenticated before any cleanup or S3 write.
        for p in obsolete {
            secure_file(&p)?;
            fs::remove_file(p)?;
        }
        journal.dir.sync_all()?;
        journal.ready.store(
            state.latest.is_empty(),
            std::sync::atomic::Ordering::Release,
        );
        drop(state);
        Ok(journal)
    }
    pub(super) fn save(&self, mut intent: Intent, owner: Id) -> Result<Receipt> {
        if !self.ready.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Other(
                "recover encrypted pending writes before accepting new mutations".into(),
            ));
        }
        let mut state = self.state.lock().unwrap();
        if state
            .owners
            .get(&intent.inode)
            .is_some_and(|previous| *previous != owner)
        {
            return Err(std::io::Error::from_raw_os_error(libc::EBUSY).into());
        }
        intent.intent = crypto::random_uuid()?;
        intent.sequence = state
            .sequences
            .get(&intent.inode)
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(Error::TooLarge)?;
        intent.validate()?;
        let receipt = intent.receipt();
        let path = self.path(&intent.intent);
        let name = path.file_name().unwrap().to_str().unwrap();
        let plain =
            Zeroizing::new(postcard::to_allocvec(&intent).map_err(|e| Error::Other(e.into()))?);
        let bytes = self.seal(name, &plain)?;
        self.clean_obsolete(&mut state, None)?;
        if state.files.len() >= MAX_ENTRIES || state.bytes + bytes.len() as u64 > self.max_bytes {
            return Err(Error::NoSpace);
        }
        account(&mut state, 1024)?;
        let result = self.atomic_create(&path, &bytes);
        // If rename succeeded but directory fsync failed, retain accounting;
        // the caller receives an error, and restart may recover this newer snapshot.
        if path.exists() {
            state.bytes += bytes.len() as u64;
            state.sequences.insert(receipt.inode, receipt.sequence);
            state.files.insert(
                receipt.intent,
                Descriptor {
                    receipt,
                    len: bytes.len() as u64,
                    durable: result.is_ok(),
                },
            );
            state.latest.insert(receipt.inode, receipt);
            state.owners.insert(receipt.inode, owner);
        }
        result?;
        // The newer complete checkpoint is durable before older ones are removed.
        if let Err(e) = self.clean_obsolete(&mut state, None) {
            log::warn!("old encrypted writeback checkpoint retained: {e}");
        }
        Ok(receipt)
    }
    fn clean_obsolete(&self, state: &mut State, applied: Option<Receipt>) -> Result<()> {
        let remove = state
            .files
            .iter()
            .filter(|(_, d)| {
                state.latest.get(&d.receipt.inode).is_some_and(|r| {
                    r.sequence > d.receipt.sequence
                        && state
                            .files
                            .get(&r.intent)
                            .is_some_and(|latest| latest.durable)
                }) || applied
                    .is_some_and(|r| r.inode == d.receipt.inode && r.sequence >= d.receipt.sequence)
            })
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        for id in remove {
            fs::remove_file(self.path(&id))?;
            let d = state.files.remove(&id).unwrap();
            state.bytes -= d.len;
        }
        // Supersession already synced the newer complete record. A crash may
        // resurrect an older sequence, which recovery ignores. The next save
        // syncs these unlinks; publication ACKs must sync removal immediately.
        if applied.is_some() {
            self.dir.sync_all()?;
        }
        Ok(())
    }
    pub(super) fn ack(&self, receipt: Receipt) -> Result<()> {
        #[cfg(test)]
        if self
            .fail_ack
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Other(
                "injected local acknowledgement failure".into(),
            ));
        }
        let mut state = self.state.lock().unwrap();
        self.clean_obsolete(&mut state, Some(receipt))?;
        if state.latest.get(&receipt.inode) == Some(&receipt) {
            state.latest.remove(&receipt.inode);
            if !state
                .files
                .values()
                .any(|d| d.receipt.inode == receipt.inode)
            {
                state.sequences.remove(&receipt.inode);
                state.owners.remove(&receipt.inode);
            }
        }
        account(&mut state, 0)?;
        Ok(())
    }
    pub fn pending(&self) -> usize {
        self.state.lock().unwrap().latest.len()
    }
    pub(super) fn receipts(&self) -> Vec<Receipt> {
        self.state
            .lock()
            .unwrap()
            .latest
            .values()
            .copied()
            .collect()
    }
    pub(super) fn intent(&self, r: Receipt) -> Result<Intent> {
        let i = self.load_intent(&r.intent)?;
        if i.receipt() != r {
            return Err(Error::Invalid);
        }
        Ok(i)
    }
}
fn account(state: &mut State, extra: u64) -> Result<()> {
    let entries =
        state.files.len() + state.latest.len() + state.sequences.len() + state.owners.len();
    if let Some(memory) = &mut state.memory {
        memory.resize(entries as u64 * 256 + extra)?;
    }
    Ok(())
}
fn is_temp(name: &str) -> bool {
    name.strip_suffix(".tmp")
        .is_some_and(|v| v.len() == 32 && uuid::Uuid::parse_str(v).is_ok())
}
pub(super) fn marker(body: &inode::InodeBody) -> Result<Option<Id>> {
    let Some(e) = body.extensions.iter().find(|e| e.kind == MARKER) else {
        return Ok(None);
    };
    if e.required || e.value.len() != 24 || !e.value.starts_with(MARKER_MAGIC) {
        return Err(Error::Other(
            "unsupported writeback receipt extension".into(),
        ));
    }
    Ok(Some(e.value[8..].try_into().unwrap()))
}
pub(super) fn mark(body: &mut inode::InodeBody, intent: Id) -> Result<()> {
    marker(body)?;
    if let Some(e) = body.extensions.iter_mut().find(|e| e.kind == MARKER) {
        e.value = MARKER_MAGIC.iter().copied().chain(intent).collect();
    } else {
        if body.extensions.len() >= crate::format::header::MAX_EXTENSIONS {
            return Err(Error::TooLarge);
        }
        body.extensions.push(Extension {
            kind: MARKER,
            required: false,
            value: MARKER_MAGIC.iter().copied().chain(intent).collect(),
        });
        body.extensions.sort_by_key(|e| e.kind);
    }
    Ok(())
}
impl Volume {
    pub fn persistent_writeback_enabled(&self) -> bool {
        self.journal.lock().unwrap().is_some()
    }
    pub(super) fn journal(&self) -> Option<Arc<Journal>> {
        self.journal.lock().unwrap().clone()
    }
    /// Configure before opening sessions/starting FUSE. Returns pending inode count;
    /// callers must recover successfully before admitting writes or mounting.
    pub fn enable_persistent_writeback(&self, options: Options) -> Result<usize> {
        let mut slot = self.journal.lock().unwrap();
        if slot.is_some() {
            return Err(Error::Invalid);
        }
        let journal = Journal::build(self, options)?;
        let n = journal.pending();
        *slot = Some(journal);
        Ok(n)
    }

    /// Authenticate the whole local queue at open, then replay bounded batches
    /// before serving FUSE. Same-inode remote edits fail closed and stay on disk.
    pub async fn recover_persistent_writeback(self: &Arc<Self>, spool: &Path) -> Result<usize> {
        let journal = self.journal().ok_or(Error::Invalid)?;
        let _recovery = journal.recovery.lock().await;
        let receipts = journal.receipts();
        let mut recovered = 0;
        for group in receipts.chunks(64) {
            let view = self.fresh_read_view().await?;
            let mut sessions = vec![];
            for receipt in group {
                let intent = journal.intent(*receipt)?;
                let latest=view.load(intent.inode).await.map_err(|error|Error::Other(format!("cannot recover encrypted writeback inode {}: {error}; local intent preserved",uuid::Uuid::from_bytes(intent.inode)).into()))?;
                if marker(&latest.body)? == Some(intent.intent) {
                    journal.ack(*receipt)?;
                    recovered += 1;
                    continue;
                }
                if latest.etag != intent.base_etag
                    || latest.body.kind != inode::FILE
                    || latest.body.deleted
                    || latest.body.nlink == 0
                {
                    return Err(Error::Other(format!("encrypted writeback conflict for inode {}; remote inode changed, local intent preserved",uuid::Uuid::from_bytes(intent.inode)).into()));
                }
                let mut file = self.file(latest, spool)?;
                file.restore_intent(intent).await?;
                sessions.push(file);
            }
            let mut refs = sessions.iter_mut().collect::<Vec<_>>();
            let flags = vec![true; refs.len()];
            for result in super::FileSession::commit_small_batch(&mut refs, &flags).await {
                result?;
                recovered += 1;
            }
        }
        journal
            .ready
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(recovered)
    }
}
