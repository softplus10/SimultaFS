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
const MAX_ENVELOPE: usize = 128 * 1024 * 1024;
const MARKER: u16 = 0xb001;
const MAGIC: &[u8; 8] = b"SMTFSWJ1";
const MARKER_MAGIC: &[u8; 8] = b"SMTFSWB1";
// The first sixteen bytes of a legacy body were its nonzero inode ID.
// Older readers reject this tag rather than replaying an incomplete intent.
const PUNCH_INTENT_TAG: &[u8] = b"\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0SMTFSWJ2";
type Id = [u8; 16];

#[derive(Clone, Debug)]
pub struct Options {
    pub directory: PathBuf,
    /// Stable endpoint/bucket identity, without credentials. Prefix and fs ID are added internally.
    pub destination: String,
    pub max_bytes: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Receipt {
    pub inode: Id,
    pub intent: Id,
    pub sequence: u64,
}
pub(super) struct Producer {
    pub id: Id,
}
impl Producer {
    pub fn new() -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            id: crypto::random_uuid()?,
        }))
    }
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
    #[serde(skip)]
    pub punches: Vec<(u64, u64)>,
}
impl Intent {
    fn encode(&self) -> Result<Zeroizing<Vec<u8>>> {
        if self.punches.is_empty() {
            return Ok(Zeroizing::new(
                postcard::to_allocvec(self).map_err(|e| Error::Other(e.into()))?,
            ));
        }
        let mut bytes = Zeroizing::new(PUNCH_INTENT_TAG.to_vec());
        let payload = Zeroizing::new(
            postcard::to_allocvec(&(self, &self.punches)).map_err(|e| Error::Other(e.into()))?,
        );
        bytes.extend_from_slice(&payload);
        Ok(bytes)
    }

    fn decode(plain: &[u8]) -> Result<Self> {
        let intent = if let Some(payload) = plain.strip_prefix(PUNCH_INTENT_TAG) {
            #[derive(Deserialize)]
            struct PunchedIntent(
                Intent,
                #[serde(deserialize_with = "crate::format::codec::bounded::<_, _, 4096>")]
                Vec<(u64, u64)>,
            );
            let (PunchedIntent(mut intent, punches), rest) =
                postcard::take_from_bytes(payload).map_err(|e| Error::Other(e.into()))?;
            if !rest.is_empty() || punches.is_empty() {
                return Err(Error::Invalid);
            }
            intent.punches = punches;
            intent
        } else {
            let (intent, rest) =
                postcard::take_from_bytes(plain).map_err(|e| Error::Other(e.into()))?;
            if !rest.is_empty() {
                return Err(Error::Invalid);
            }
            intent
        };
        intent.validate()?;
        Ok(intent)
    }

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
            || self.punches.len() > 4096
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
        if self.punches.iter().any(|&(a, b)| a >= b || b > self.size)
            || self.punches.windows(2).any(|pair| pair[0].1 >= pair[1].0)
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
mod database;
use database::{Database, delete, get, put};
use rusqlite::{OptionalExtension, params};
pub(super) const DATA: i64 = 1;
pub(super) const NAMESPACE: i64 = 2;
pub(super) const PACK: i64 = 3;
pub(super) const CONFLICT: i64 = 4;
pub(super) const META: i64 = 5;

struct Cipher {
    key: SecretKey,
    aad: Vec<u8>,
}
impl Cipher {
    fn seal(&self, name: &str, plain: &[u8]) -> Result<Vec<u8>> {
        let mut region =
            encryption::region(encryption::algorithm(encryption::XCHACHA20_POLY1305)?)?;
        let mut aad = self.aad.clone();
        aad.extend_from_slice(name.as_bytes());
        encryption::seal(&mut region, &self.key, &aad, plain)?;
        let mut bytes = MAGIC.to_vec();
        bytes.extend(postcard::to_allocvec(&region).map_err(|e| Error::Other(e.into()))?);
        if bytes.len() > MAX_ENVELOPE {
            return Err(Error::TooLarge);
        }
        Ok(bytes)
    }
    fn open(&self, name: &str, bytes: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        if bytes.len() > MAX_ENVELOPE || !bytes.starts_with(MAGIC) {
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
}
pub struct Journal {
    directory: PathBuf,
    _lock: File,
    cipher: Cipher,
    db: Database,
    client: std::sync::OnceLock<Id>,
    blocked: Mutex<BTreeMap<Id, String>>,
    producers: Mutex<BTreeMap<Id, (Receipt, std::sync::Weak<Producer>)>>,
    uploaded: Mutex<std::collections::BTreeSet<Id>>,
    failed_namespace: Mutex<std::collections::BTreeSet<u64>>,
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
            "writeback files must be private regular singly linked files owned by this user".into(),
        ));
    }
    Ok(file)
}
fn read_private(path: &Path) -> Result<Vec<u8>> {
    let mut bytes = vec![];
    secure_file(path)?
        .take(MAX_RECORD as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_RECORD {
        return Err(Error::TooLarge);
    }
    Ok(bytes)
}
fn atomic_create(directory: &Path, dir: &File, path: &Path, bytes: &[u8]) -> Result<()> {
    let temp = directory.join(format!(
        "{}.tmp",
        uuid::Uuid::from_bytes(crypto::random_uuid()?).simple()
    ));
    let result = (|| -> Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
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
        dir.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result
}
fn id_string(id: Id) -> String {
    uuid::Uuid::from_bytes(id).simple().to_string()
}
/// Prepare and durably create a private queue directory. Existing ancestors
/// need only search permission; only newly created links require parent fsync.
pub fn prepare_directory(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)?;
    let mut missing = Vec::new();
    let mut ancestor = absolute.as_path();
    loop {
        match fs::symlink_metadata(ancestor) {
            Ok(_) => break,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                missing.push(ancestor.to_path_buf());
                ancestor = ancestor.parent().ok_or(Error::Invalid)?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    for directory in missing.iter().rev() {
        match DirBuilder::new().mode(0o700).create(directory) {
            Ok(()) => {
                File::open(directory)?.sync_all()?;
                File::open(directory.parent().ok_or(Error::Invalid)?)?.sync_all()?;
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
    }
    let validate = |path: &Path| -> Result<()> {
        let m = fs::symlink_metadata(path)?;
        if !m.is_dir()
            || m.file_type().is_symlink()
            || m.uid() != unsafe { libc::geteuid() }
            || m.mode() & 0o077 != 0
        {
            return Err(Error::Other("writeback directory must be a private real directory owned by this user (chmod 700)".into()));
        }
        Ok(())
    };
    validate(&absolute)?;
    let canonical = absolute.canonicalize()?;
    validate(&canonical)?;
    Ok(canonical)
}
impl Journal {
    fn build(volume: &Volume, options: Options) -> Result<Arc<Self>> {
        if options.destination.is_empty()
            || options.destination.len() > 4096
            || options.max_bytes < 2 * MAX_RECORD as u64
        {
            return Err(Error::Invalid);
        }
        let directory = prepare_directory(&options.directory)?;
        let dir = File::open(&directory)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(directory.join(".lock"))?;
        secure_file(&directory.join(".lock"))?;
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
        let cipher = Cipher {
            key: kdf::derive(&volume.master, &volume.fs_id, kdf::Purpose::LocalWriteback)?,
            aad,
        };
        let meta = directory.join("cache.meta");
        if meta.exists() {
            if cipher.open("cache.meta", &read_private(&meta)?)?.as_slice()
                != b"SimultaFS encrypted writeback v1"
            {
                return Err(Error::Invalid);
            }
        } else {
            for entry in fs::read_dir(&directory)? {
                let n = entry?.file_name();
                let n = n.to_str().ok_or(Error::Invalid)?;
                if n != ".lock" && !is_temp(n) {
                    return Err(Error::Other(
                        "uninitialized writeback directory is not empty".into(),
                    ));
                }
            }
            atomic_create(
                &directory,
                &dir,
                &meta,
                &cipher.seal("cache.meta", b"SimultaFS encrypted writeback v1")?,
            )?;
        }
        let path = directory.join("pending.sqlite");
        if !path.exists() {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&path)?;
        }
        for name in ["pending.sqlite", "pending.sqlite-wal", "pending.sqlite-shm"] {
            let path = directory.join(name);
            if path.exists() {
                secure_file(&path)?;
            }
        }
        let db = Database::open(&path, options.max_bytes)?;
        let journal = Arc::new(Self {
            directory,
            _lock: lock,
            cipher,
            db,
            client: std::sync::OnceLock::new(),
            blocked: Mutex::default(),
            producers: Mutex::default(),
            uploaded: Mutex::default(),
            failed_namespace: Mutex::default(),
            ready: std::sync::atomic::AtomicBool::new(false),
            recovery: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            fail_ack: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            fail_checkpoint_sync: std::sync::atomic::AtomicBool::new(false),
        });
        journal.validate()?;
        let mut legacy = vec![];
        let mut temps = vec![];
        for entry in fs::read_dir(&journal.directory)? {
            let entry = entry?;
            let n = entry.file_name();
            let name = n.to_str().ok_or(Error::Invalid)?;
            if matches!(
                name,
                ".lock"
                    | "cache.meta"
                    | "pending.sqlite"
                    | "pending.sqlite-wal"
                    | "pending.sqlite-shm"
            ) {
                continue;
            }
            if is_temp(name) {
                secure_file(&entry.path())?;
                temps.push(entry.path());
                continue;
            }
            let key = name
                .strip_suffix(".pending")
                .filter(|s| s.len() == 32)
                .ok_or(Error::Invalid)?;
            let id = uuid::Uuid::parse_str(key)
                .map_err(|_| Error::Invalid)?
                .into_bytes();
            let bytes = read_private(&entry.path())?;
            let plain = journal.cipher.open(name, &bytes)?;
            let intent = Intent::decode(&plain)?;
            if intent.intent != id {
                return Err(Error::Invalid);
            }
            legacy.push((entry.path(), intent, bytes));
            if legacy.len() > MAX_ENTRIES {
                return Err(Error::TooLarge);
            }
        }
        // Authenticate every legacy record before atomically importing any of them.
        if !legacy.is_empty() {
            let values = legacy
                .iter()
                .map(|(_, i, b)| (i.receipt(), b.clone()))
                .collect::<Vec<_>>();
            journal.db.call(move |tx| {
                for (r, cipher) in values {
                    let key = id_string(r.intent);
                    if get(tx, DATA, &key)?.is_none() {
                        put(tx, DATA, &key, &cipher)?;
                        tx.execute(
                            "INSERT INTO intents(id,inode,sequence,owner) VALUES(?,?,?,NULL)",
                            params![key, r.inode.as_slice(), r.sequence],
                        )?;
                    }
                }
                Ok(())
            })?;
        }
        let client = journal.with_db(|j, tx| {
            if let Some(bytes) = get(tx, META, "client")? {
                let value: Id = j.decode(META, "client", &bytes)?;
                return Ok(value);
            }
            let id = crypto::random_uuid()?;
            j.put_record(tx, META, "client", &id)?;
            j.put_record(tx, META, "sequence", &0u64)?;
            j.put_record(tx, META, "protocol", &2u8)?;
            Ok(id)
        })?;
        journal.client.set(client).map_err(|_| Error::Invalid)?;
        dir.sync_all()?;
        for (path, _, _) in legacy {
            fs::remove_file(path)?;
        }
        for path in temps {
            fs::remove_file(path)?;
        }
        dir.sync_all()?;
        journal
            .ready
            .store(journal.pending() == 0, std::sync::atomic::Ordering::Release);
        Ok(journal)
    }
    fn validate(self: &Arc<Self>) -> Result<()> {
        self.with_db(|j, tx| {
            let mut statement = tx.prepare("SELECT kind,key,length(cipher),cipher FROM blobs")?;
            let mut rows = statement.query([])?;
            let mut count = 0;
            while let Some(row) = rows.next()? {
                count += 1;
                if count > MAX_ENTRIES {
                    return Err(Error::TooLarge);
                }
                let kind: i64 = row.get(0)?;
                let key: String = row.get(1)?;
                let len: i64 = row.get(2)?;
                if len < 0 || len as usize > MAX_ENVELOPE {
                    return Err(Error::TooLarge);
                }
                let bytes: Vec<u8> = row.get(3)?;
                let plain = j.open_record(kind, &key, &bytes)?;
                if kind == DATA {
                    let intent = Intent::decode(&plain)?;
                    if id_string(intent.intent) != key {
                        return Err(Error::Invalid);
                    }
                    let (index_inode, index_seq): (Vec<u8>, u64) = tx.query_row(
                        "SELECT inode,sequence FROM intents WHERE id=?",
                        [&key],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )?;
                    if index_inode != intent.inode || index_seq != intent.sequence {
                        return Err(Error::Invalid);
                    }
                } else if kind == NAMESPACE {
                    let record: super::local_namespace::Record =
                        postcard::from_bytes(&plain).map_err(|e| Error::Other(e.into()))?;
                    if format!("{:020}", record.sequence) != key || record.sequence == 0 {
                        return Err(Error::Invalid);
                    }
                    let failed: bool = tx.query_row(
                        "SELECT failed FROM namespace_state WHERE sequence=?",
                        [record.sequence],
                        |r| r.get(0),
                    )?;
                    if failed {
                        j.failed_namespace.lock().unwrap().insert(record.sequence);
                    }
                } else if kind == PACK {
                    let (owner, _): (Id, Vec<u8>) =
                        postcard::from_bytes(&plain).map_err(|e| Error::Other(e.into()))?;
                    let token: Vec<u8> =
                        tx.query_row("SELECT token FROM pack_members WHERE pack=?", [&key], |r| {
                            r.get(0)
                        })?;
                    if token != owner {
                        return Err(Error::Invalid);
                    }
                } else if kind == CONFLICT {
                    let id = uuid::Uuid::parse_str(&key)
                        .map_err(|_| Error::Invalid)?
                        .into_bytes();
                    let reason: String =
                        postcard::from_bytes(&plain).map_err(|e| Error::Other(e.into()))?;
                    j.blocked.lock().unwrap().insert(id, reason);
                } else if !(NAMESPACE..=META).contains(&kind) {
                    return Err(Error::Invalid);
                }
            }
            if let Some(cipher) = get(tx, META, "protocol")? {
                let version: u8 = j.decode(META, "protocol", &cipher)?;
                if version != 2 {
                    return Err(Error::Invalid);
                }
            }
            Ok(())
        })
    }
    pub(super) fn with_db<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl FnOnce(&Arc<Self>, &rusqlite::Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let journal = self.clone();
        self.db.call(move |tx| work(&journal, tx))
    }
    /// Run blocking journal work without occupying an async runtime worker.
    pub(super) async fn blocking<T: Send + 'static>(
        self: &Arc<Self>,
        work: impl FnOnce(Arc<Self>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let journal = self.clone();
        tokio::task::spawn_blocking(move || work(journal)).await?
    }
    fn open_record(&self, kind: i64, key: &str, bytes: &[u8]) -> Result<Zeroizing<Vec<u8>>> {
        self.cipher.open(
            &if kind == DATA {
                format!("{key}.pending")
            } else {
                format!("row/{kind}/{key}")
            },
            bytes,
        )
    }
    pub(super) fn decode<T: serde::de::DeserializeOwned>(
        &self,
        kind: i64,
        key: &str,
        bytes: &[u8],
    ) -> Result<T> {
        let plain = self.open_record(kind, key, bytes)?;
        postcard::from_bytes(&plain).map_err(|e| Error::Other(e.into()))
    }
    pub(super) fn put_record<T: Serialize>(
        &self,
        tx: &rusqlite::Transaction<'_>,
        kind: i64,
        key: &str,
        value: &T,
    ) -> Result<()> {
        let plain =
            Zeroizing::new(postcard::to_allocvec(value).map_err(|e| Error::Other(e.into()))?);
        self.put_plain_record(tx, kind, key, &plain)
    }
    fn put_plain_record(
        &self,
        tx: &rusqlite::Transaction<'_>,
        kind: i64,
        key: &str,
        plain: &[u8],
    ) -> Result<()> {
        let cipher = self.cipher.seal(
            &if kind == DATA {
                format!("{key}.pending")
            } else {
                format!("row/{kind}/{key}")
            },
            plain,
        )?;
        put(tx, kind, key, &cipher)
    }
    pub(super) fn client_id(&self) -> Id {
        *self.client.get().expect("initialized journal identity")
    }
    pub(super) fn save(
        self: &Arc<Self>,
        mut intent: Intent,
        owner: Arc<Producer>,
    ) -> Result<Receipt> {
        if !self.ready.load(std::sync::atomic::Ordering::Acquire) {
            return Err(Error::Other(
                "recover encrypted pending writes before accepting new mutations".into(),
            ));
        }
        #[cfg(test)]
        if self
            .fail_checkpoint_sync
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Other(
                "injected journal synchronization failure".into(),
            ));
        }
        self.with_db(move|j,tx|{
            let old:Option<(u64,Option<Vec<u8>>)>=tx.query_row("SELECT sequence,owner FROM intents WHERE inode=? ORDER BY sequence DESC LIMIT 1",[intent.inode.as_slice()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
            if old.as_ref().and_then(|(_,owner)|owner.as_ref()).is_some_and(|previous|previous.as_slice()!=owner.id){return Err(std::io::Error::from_raw_os_error(libc::EBUSY).into())}
            intent.sequence=old.map_or(0,|r|r.0).checked_add(1).ok_or(Error::TooLarge)?;intent.intent=crypto::random_uuid()?;intent.validate()?;
            let receipt=intent.receipt();
            let mut stmt=tx.prepare("SELECT id FROM intents WHERE inode=? AND pinned=0")?;
            let obsolete=stmt.query_map([intent.inode.as_slice()],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            for key in obsolete{delete(tx,DATA,&key)?;tx.execute("DELETE FROM intents WHERE id=?",[key])?;}
            let key=id_string(intent.intent);j.put_plain_record(tx,DATA,&key,&intent.encode()?)?;
            tx.execute("INSERT INTO intents(id,inode,sequence,owner) VALUES(?,?,?,?)",params![key,intent.inode.as_slice(),intent.sequence,owner.id.as_slice()])?;
            j.producers.lock().unwrap().insert(intent.inode,(receipt,Arc::downgrade(&owner)));
            Ok(receipt)
        })
    }
    fn forget_producer(&self, receipt: Receipt) {
        let mut producers = self.producers.lock().unwrap();
        if producers
            .get(&receipt.inode)
            .is_some_and(|(r, _)| *r == receipt)
        {
            producers.remove(&receipt.inode);
        }
    }
    /// Claim only a dead producer's complete intent. The durable owner update
    /// and live weak token prevent a second session from stealing its state.
    pub(super) fn adopt_pending(
        self: &Arc<Self>,
        inode: Id,
        owner: Arc<Producer>,
    ) -> Result<Option<Intent>> {
        self.with_db(move |j, tx| {
            let key: Option<String> = tx
                .query_row(
                    "SELECT id FROM intents WHERE inode=? ORDER BY sequence DESC LIMIT 1",
                    [inode.as_slice()],
                    |r| r.get(0),
                )
                .optional()?;
            let Some(key) = key else { return Ok(None) };
            if j.producers
                .lock()
                .unwrap()
                .get(&inode)
                .and_then(|(_, w)| w.upgrade())
                .is_some_and(|live| live.id != owner.id)
            {
                return Err(std::io::Error::from_raw_os_error(libc::EBUSY).into());
            }
            let cipher = get(tx, DATA, &key)?.ok_or(Error::Invalid)?;
            let intent = Intent::decode(&j.open_record(DATA, &key, &cipher)?)?;
            tx.execute(
                "UPDATE intents SET owner=? WHERE id=?",
                params![owner.id.as_slice(), key],
            )?;
            j.producers
                .lock()
                .unwrap()
                .insert(inode, (intent.receipt(), Arc::downgrade(&owner)));
            Ok(Some(intent))
        })
    }
    pub(super) fn ack(self: &Arc<Self>, receipt: Receipt) -> Result<()> {
        #[cfg(test)]
        if self
            .fail_ack
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Other(
                "injected local acknowledgement failure".into(),
            ));
        }
        self.with_db(move |j, tx| {
            let key = id_string(receipt.intent);
            delete(tx, DATA, &key)?;
            tx.execute("DELETE FROM intents WHERE id=?", [key])?;
            j.forget_producer(receipt);
            Ok(())
        })
    }
    pub fn pending(self: &Arc<Self>) -> usize {
        self.db
            .call(|tx| {
                Ok(
                    tx.query_row("SELECT count(DISTINCT inode) FROM intents", [], |r| {
                        r.get::<_, usize>(0)
                    })?,
                )
            })
            .unwrap_or(usize::MAX)
    }
    pub(super) fn receipts(self: &Arc<Self>) -> Result<Vec<Receipt>> {
        self.db.call(|tx|{let mut stmt=tx.prepare("SELECT id,inode,sequence FROM intents i WHERE sequence=(SELECT max(sequence) FROM intents WHERE inode=i.inode) ORDER BY inode")?;
            let values=stmt.query_map([],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Vec<u8>>(1)?,r.get::<_,u64>(2)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
            values.into_iter().map(|(id,inode,sequence)|Ok(Receipt{inode:inode.try_into().map_err(|_|Error::Invalid)?,intent:uuid::Uuid::parse_str(&id).map_err(|_|Error::Invalid)?.into_bytes(),sequence})).collect()
        })
    }
    pub(super) fn intent(self: &Arc<Self>, receipt: Receipt) -> Result<Intent> {
        self.with_db(move |j, tx| {
            let key = id_string(receipt.intent);
            let bytes = get(tx, DATA, &key)?.ok_or(Error::Missing)?;
            let intent = Intent::decode(&j.open_record(DATA, &key, &bytes)?)?;
            if intent.receipt() != receipt {
                return Err(Error::Invalid);
            }
            Ok(intent)
        })
    }
    pub(super) fn conflict(self: &Arc<Self>, id: Id) -> Result<Option<String>> {
        Ok(self.blocked.lock().unwrap().get(&id).cloned())
    }
    pub(super) fn mark_conflicts(self: &Arc<Self>, ids: Vec<Id>, reason: String) -> Result<()> {
        let durable_ids = ids.clone();
        let durable_reason = reason.clone();
        self.with_db(move |j, tx| {
            for id in durable_ids {
                j.put_record(tx, CONFLICT, &id_string(id), &durable_reason)?;
            }
            Ok(())
        })?;
        for id in ids {
            self.blocked.lock().unwrap().insert(id, reason.clone());
        }
        Ok(())
    }
    pub(super) fn find_receipt(self: &Arc<Self>, id: Id) -> Result<Option<Receipt>> {
        self.with_db(move |_, tx| {
            let row: Option<(Vec<u8>, u64)> = tx
                .query_row(
                    "SELECT inode,sequence FROM intents WHERE id=?",
                    [id_string(id)],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            row.map(|(inode, sequence)| {
                Ok(Receipt {
                    inode: inode.try_into().map_err(|_| Error::Invalid)?,
                    intent: id,
                    sequence,
                })
            })
            .transpose()
        })
    }
    /// Only a durably empty queue can retire its remote replay receipt.
    pub(super) fn drained_sequence(self: &Arc<Self>) -> Result<Option<u64>> {
        self.with_db(|j, tx| {
            let pending: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM blobs WHERE kind IN (1,2))",
                [],
                |r| r.get(0),
            )?;
            if pending {
                return Ok(None);
            }
            let cipher = get(tx, META, "sequence")?.ok_or(Error::Invalid)?;
            Ok(Some(j.decode(META, "sequence", &cipher)?))
        })
    }
    pub(super) fn namespace_records(
        self: &Arc<Self>,
    ) -> Result<(Vec<super::local_namespace::Record>, u64)> {
        self.with_db(|j,tx|{
            let value=get(tx,META,"sequence")?.ok_or(Error::Invalid)?;
            let counter:u64=j.decode(META,"sequence",&value)?;
            let mut stmt=tx.prepare("SELECT key,cipher FROM blobs b JOIN namespace_state n ON n.sequence=CAST(b.key AS INTEGER) WHERE b.kind=2 AND n.failed=0 ORDER BY n.sequence")?;
            let mut rows=stmt.query([])?;let mut records=vec![];
            while let Some(row)=rows.next()?{
                let key:String=row.get(0)?;let cipher:Vec<u8>=row.get(1)?;
                let record:super::local_namespace::Record=j.decode(NAMESPACE,&key,&cipher)?;
                if format!("{:020}",record.sequence)!=key||record.sequence>counter{return Err(Error::Invalid)}
                records.push(record);
            }Ok((records,counter))
        })
    }
    pub(super) fn save_namespace(
        self: &Arc<Self>,
        record: super::local_namespace::Record,
    ) -> Result<()> {
        self.with_db(move |j, tx| {
            let cipher = get(tx, META, "sequence")?.ok_or(Error::Invalid)?;
            let counter: u64 = j.decode(META, "sequence", &cipher)?;
            if counter.checked_add(1) != Some(record.sequence) {
                return Err(Error::Conflict);
            }
            if let Some(owner) = record.owner {
                // The complete publication plus its encrypted data objects now
                // own durability. Retire the working delta in the same WAL commit.
                let key = id_string(owner.intent);
                delete(tx, DATA, &key)?;
                tx.execute("DELETE FROM intents WHERE id=?", [&key])?;
                tx.execute(
                    "INSERT INTO publication_owners(owner,sequence) VALUES(?,?)",
                    params![key, record.sequence],
                )?;
            }
            let key = format!("{:020}", record.sequence);
            j.put_record(tx, NAMESPACE, &key, &record)?;
            tx.execute(
                "INSERT INTO namespace_state(sequence,failed) VALUES(?,0)",
                [record.sequence],
            )?;
            j.put_record(tx, META, "sequence", &record.sequence)?;
            if let Some(owner) = record.owner {
                j.forget_producer(owner);
            }
            Ok(())
        })
    }
    pub(super) fn namespace_failed(&self, sequence: u64) -> Result<bool> {
        Ok(self.failed_namespace.lock().unwrap().contains(&sequence))
    }
    pub(super) fn fail_namespace(
        self: &Arc<Self>,
        sequence: u64,
        ids: Vec<Id>,
        reason: String,
    ) -> Result<()> {
        let durable_ids = ids.clone();
        let text = reason.clone();
        self.with_db(move |j, tx| {
            for id in durable_ids {
                j.put_record(tx, CONFLICT, &id_string(id), &text)?;
            }
            tx.execute(
                "UPDATE namespace_state SET failed=1 WHERE sequence=?",
                [sequence],
            )?;
            Ok(())
        })?;
        for id in ids {
            self.blocked.lock().unwrap().insert(id, reason.clone());
        }
        self.failed_namespace.lock().unwrap().insert(sequence);
        Ok(())
    }
    pub(super) fn ack_namespace(self: &Arc<Self>, sequences: Vec<u64>) -> Result<()> {
        self.with_db(move |_, tx| {
            for sequence in sequences {
                let failed: bool = tx
                    .query_row(
                        "SELECT failed FROM namespace_state WHERE sequence=?",
                        [sequence],
                        |r| r.get(0),
                    )
                    .optional()?
                    .unwrap_or(false);
                if failed {
                    continue;
                }
                let mut stmt =
                    tx.prepare("SELECT owner FROM publication_owners WHERE sequence=?")?;
                let owners = stmt
                    .query_map([sequence], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for owner in owners {
                    release_objects(tx, &owner)?;
                }
                tx.execute(
                    "DELETE FROM publication_owners WHERE sequence=?",
                    [sequence],
                )?;
                delete(tx, NAMESPACE, &format!("{sequence:020}"))?;
                tx.execute("DELETE FROM namespace_state WHERE sequence=?", [sequence])?;
            }
            Ok(())
        })
    }
    pub(super) fn encode_ledger(&self, sequence: u64) -> Result<Vec<u8>> {
        self.cipher.seal(
            &format!("ledger/{}", id_string(self.client_id())),
            &postcard::to_allocvec(&sequence).map_err(|e| Error::Other(e.into()))?,
        )
    }
    pub(super) fn decode_ledger(&self, bytes: &[u8]) -> Result<u64> {
        let plain = self
            .cipher
            .open(&format!("ledger/{}", id_string(self.client_id())), bytes)?;
        postcard::from_bytes(&plain).map_err(|e| Error::Other(e.into()))
    }
    pub(super) fn cache_object(
        self: &Arc<Self>,
        id: Id,
        owner: Receipt,
        bytes: Vec<u8>,
    ) -> Result<()> {
        self.with_db(move |j, tx| {
            let key = id_string(id);
            if let Some(old) = get(tx, PACK, &key)? {
                let (old_owner, old_bytes): (Id, Vec<u8>) = j.decode(PACK, &key, &old)?;
                if old_owner != owner.intent || old_bytes != bytes {
                    return Err(Error::Invalid);
                }
                return Ok(());
            }
            j.put_record(tx, PACK, &key, &(owner.intent, bytes))?;
            tx.execute(
                "INSERT INTO pack_members(pack,token) VALUES(?,?)",
                params![key, owner.intent.as_slice()],
            )?;
            Ok(())
        })
    }
    pub(super) fn cached_object(self: &Arc<Self>, id: Id) -> Result<Option<Vec<u8>>> {
        self.with_db(move |j, tx| {
            let key = id_string(id);
            get(tx, PACK, &key)?
                .map(|cipher| {
                    j.decode::<(Id, Vec<u8>)>(PACK, &key, &cipher)
                        .map(|(_, bytes)| bytes)
                })
                .transpose()
        })
    }
    pub(super) fn uploaded(&self, id: Id) {
        self.uploaded.lock().unwrap().insert(id);
    }
    pub(super) async fn restore_object(self: &Arc<Self>, volume: &Volume, id: Id) -> Result<()> {
        if self.uploaded.lock().unwrap().contains(&id) {
            return Ok(());
        }
        let bytes = self.blocking(move |j| j.cached_object(id)).await?;
        let Some(bytes) = bytes else { return Ok(()) };
        let key = volume.data_name(&id);
        match volume.store.put_data(&key, bytes.clone(), None).await? {
            crate::storage::s3::PutResult::Applied(_) => {}
            crate::storage::s3::PutResult::Conflict => {
                let remote = volume
                    .store
                    .get_data(&key, bytes.len())
                    .await?
                    .ok_or(Error::ChunkMissing)?;
                if remote.bytes != bytes {
                    return Err(Error::Invalid);
                }
            }
        }
        self.uploaded(id);
        Ok(())
    }
    pub(super) fn abandon_objects(self: &Arc<Self>, owner: Receipt) -> Result<()> {
        self.with_db(move |_, tx| {
            let key = id_string(owner.intent);
            let exists: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM publication_owners WHERE owner=?)",
                [&key],
                |r| r.get(0),
            )?;
            if !exists {
                release_objects(tx, &key)?;
            }
            Ok(())
        })
    }
}
fn release_objects(tx: &rusqlite::Transaction<'_>, owner: &str) -> Result<()> {
    let token = uuid::Uuid::parse_str(owner)
        .map_err(|_| Error::Invalid)?
        .into_bytes();
    let mut stmt = tx.prepare("SELECT pack FROM pack_members WHERE token=?")?;
    let objects = stmt
        .query_map([token.as_slice()], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    tx.execute("DELETE FROM pack_members WHERE token=?", [token.as_slice()])?;
    for key in objects {
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pack_members WHERE pack=?)",
            [&key],
            |r| r.get(0),
        )?;
        if !exists {
            delete(tx, PACK, &key)?;
        }
    }
    Ok(())
}
fn is_temp(name: &str) -> bool {
    name.strip_suffix(".tmp")
        .is_some_and(|s| s.len() == 32 && uuid::Uuid::parse_str(s).is_ok())
}

pub(super) fn marker(body: &inode::InodeBody) -> Result<Option<Id>> {
    let Some(extension) = body.extensions.iter().find(|e| e.kind == MARKER) else {
        return Ok(None);
    };
    if extension.required
        || extension.value.len() != 24
        || !extension.value.starts_with(MARKER_MAGIC)
    {
        return Err(Error::Other(
            "unsupported writeback receipt extension".into(),
        ));
    }
    Ok(Some(extension.value[8..].try_into().unwrap()))
}
pub(super) fn mark(body: &mut inode::InodeBody, intent: Id) -> Result<()> {
    marker(body)?;
    let value = MARKER_MAGIC.iter().copied().chain(intent).collect();
    if let Some(extension) = body.extensions.iter_mut().find(|e| e.kind == MARKER) {
        extension.value = value;
    } else {
        if body.extensions.len() >= crate::format::header::MAX_EXTENSIONS {
            return Err(Error::TooLarge);
        }
        body.extensions.push(Extension {
            kind: MARKER,
            required: false,
            value,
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
    pub fn enable_persistent_writeback(&self, options: Options) -> Result<usize> {
        let mut slot = self.journal.lock().unwrap();
        if slot.is_some() {
            return Err(Error::Invalid);
        }
        let journal = Journal::build(self, options)?;
        let pending = journal.pending();
        *slot = Some(journal);
        Ok(pending)
    }
    pub(super) fn ensure_usable(&self, id: Id) -> Result<()> {
        if let Some(journal) = self.journal()
            && let Some(reason) = journal.conflict(id)?
        {
            log::warn!(
                "writeback conflict for inode {}: {reason}",
                uuid::Uuid::from_bytes(id)
            );
            return Err(std::io::Error::from_raw_os_error(libc::EREMOTEIO).into());
        }
        Ok(())
    }
    pub async fn recover_persistent_writeback(self: &Arc<Self>, spool: &Path) -> Result<usize> {
        let journal = self.journal().ok_or(Error::Invalid)?;
        let _recovery = journal.recovery.lock().await;
        let receipts = journal.blocking(|j| j.receipts()).await?;
        let mut recovered = 0;
        for group in receipts.chunks(64) {
            let view = self.fresh_read_view().await?;
            let mut sessions = vec![];
            for receipt in group {
                if journal.conflict(receipt.inode)?.is_some() {
                    continue;
                }
                let receipt = *receipt;
                let intent = journal.blocking(move |j| j.intent(receipt)).await?;
                let latest = match view.load(intent.inode).await {
                    Ok(loaded) => loaded,
                    Err(Error::Missing) => {
                        let id = intent.inode;
                        journal
                            .blocking(move |j| {
                                j.mark_conflicts(
                                    vec![id],
                                    "remote inode is missing; encrypted pending bytes preserved"
                                        .into(),
                                )
                            })
                            .await?;
                        continue;
                    }
                    Err(error) => return Err(error),
                };
                if marker(&latest.body)? == Some(intent.intent) {
                    journal.blocking(move |j| j.ack(receipt)).await?;
                    recovered += 1;
                    continue;
                }
                if latest.etag != intent.base_etag
                    || latest.body.kind != inode::FILE
                    || latest.body.deleted
                    || latest.body.nlink == 0
                {
                    let id = intent.inode;
                    journal
                        .blocking(move |j| {
                            j.mark_conflicts(
                                vec![id],
                                "remote inode changed; encrypted pending bytes preserved".into(),
                            )
                        })
                        .await?;
                    log::warn!(
                        "writeback recovery isolated conflicting inode {}",
                        uuid::Uuid::from_bytes(intent.inode)
                    );
                    continue;
                }
                let mut file = self.open_file(latest, spool).await?;
                if file.persistent != Some(intent.receipt()) {
                    file.restore_intent(intent).await?;
                }
                file.recovering = true;
                sessions.push(file);
            }
            let ids = sessions.iter().map(|f| f.base.body.id).collect::<Vec<_>>();
            let mut refs = sessions.iter_mut().collect::<Vec<_>>();
            let flags = vec![true; refs.len()];
            for (id, result) in ids
                .into_iter()
                .zip(super::FileSession::commit_small_batch(&mut refs, &flags).await)
            {
                match result {
                    Ok(()) => recovered += 1,
                    Err(Error::Conflict) => {
                        journal
                            .blocking(move |j| {
                                j.mark_conflicts(
                                    vec![id],
                                    "inode changed during recovery; local bytes preserved".into(),
                                )
                            })
                            .await?
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        journal
            .ready
            .store(true, std::sync::atomic::Ordering::Release);
        Ok(recovered)
    }
}
