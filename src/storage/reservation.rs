//! Write-ahead reservations for immutable namespace objects and data packs.
use super::*;
use crate::format::gc::{self, Reservation, ReservedObject};
use sha2::{Digest, Sha256};
use tokio::sync::oneshot;

#[derive(Debug)]
pub(super) struct ReservationMismatch;
impl std::fmt::Display for ReservationMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("reservation ciphertext mismatch")
    }
}
impl std::error::Error for ReservationMismatch {}

const UPLOAD_SECONDS: u64 = 3600;
// A successful publication consumes its grants. Abandoned uploads must not
// grow the mount's receipt table without bound when no collector is running.
const MAX_GRANTS: usize = 65_536;
type Ack = oneshot::Sender<std::result::Result<u64, String>>;
type Batch = Vec<(ReservedObject, Ack)>;

#[derive(Default)]
pub(super) struct Reservations {
    pending: Mutex<Batch>,
    // These grants bridge the gap between upload and the transaction which
    // first publishes the object. The durable log is independently collectible.
    grants: Mutex<BTreeMap<String, u64>>,
    last_epoch: AtomicU64,
}

fn uuid(name: &str) -> bool {
    name.len() == 32
        && name
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl NamespaceStore {
    pub(crate) fn reservation_epoch(&self) -> Result<u64> {
        let deadline = online_gc::now()?
            .checked_add(UPLOAD_SECONDS)
            .ok_or("reservation epoch overflow")?;
        // An operation may start before its actual batches are assembled.
        // Its initial lower bound must cover every subsequent log, even if
        // the local clock steps backwards.
        let last = self
            .inner
            .reservations
            .last_epoch
            .fetch_max(deadline, Ordering::Relaxed);
        let epoch = last.max(deadline);
        if self
            .inner
            .known_root
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|(s, _)| s.root.gc.closed_epoch >= epoch)
        {
            return Err(stale_view().into());
        }
        Ok(epoch)
    }

    fn validate_member(&self, member: &ReservedObject) -> Result<()> {
        let key = member
            .key
            .strip_prefix(&self.inner.prefix)
            .ok_or("foreign reservation")?;
        let valid = match key.split_once('/') {
            Some(("packs", id)) => {
                uuid(id) && member.len <= crate::format::data_chunk::MAX_PACK_BYTES
            }
            Some(("namespace", name))
                if member.len <= crate::format::inode::MAX_INODE_SIZE as u64 =>
            {
                match name.split_once('/') {
                    Some(("objects", revision)) => {
                        revision.rsplit_once('.').is_some_and(|(name, id)| {
                            uuid(id)
                                && name.len() <= 1024
                                && name
                                    .split('/')
                                    .all(|s| !s.is_empty() && s != "." && s != "..")
                        })
                    }
                    Some(("pages" | "history" | "scans" | "releases" | "deletions" | "rc", id)) => {
                        uuid(id)
                    }
                    _ => false,
                }
            }
            _ => false,
        };
        if !valid || member.key.len() > 1024 {
            return Err("invalid reservation member".into());
        }
        Ok(())
    }

    pub(crate) async fn get_reservation(&self, key: &str) -> Result<Reservation> {
        if !key
            .strip_prefix(&self.inner.prefix)
            .and_then(|name| name.strip_prefix("namespace/reservations/"))
            .is_some_and(uuid)
        {
            return Err("invalid reservation name".into());
        }
        let object = self
            .inner
            .base
            .get(key, gc::MAX_RECORD + 1024)
            .await?
            .ok_or("missing reservation")?;
        let log = Reservation::decode(&self.open_gc(key, &object.bytes)?)?;
        if log.epoch == 0 || log.members.is_empty() {
            return Err("invalid reservation epoch or member count".into());
        }
        let mut seen = BTreeSet::new();
        for member in &log.members {
            self.validate_member(member)?;
            if !seen.insert(&member.key) {
                return Err("duplicate reservation member".into());
            }
        }
        Ok(log)
    }

    /// Only untracked candidates need byte verification. A mismatching
    /// create-only collision belongs to someone else and must never be swept.
    pub(crate) async fn matches_reservation(&self, member: &ReservedObject) -> Result<bool> {
        self.validate_member(member)?;
        let len = usize::try_from(member.len)?;
        let result = if member.key[self.inner.prefix.len()..].starts_with("packs/") {
            self.inner.base.get_data(&member.key, len).await
        } else {
            self.inner.base.get_immutable(&member.key, len).await
        };
        let object = match result {
            Err(e) if e.is::<crate::storage::s3::ReadLimitExceeded>() => {
                return Err(Box::new(ReservationMismatch));
            }
            result => result?,
        };
        let Some(object) = object else {
            return Ok(false);
        };
        if object.bytes.len() != len || digest(object.bytes).await?.0 != member.hash {
            return Err(Box::new(ReservationMismatch));
        }
        Ok(true)
    }

    async fn put_reservation(&self, members: Vec<ReservedObject>) -> Result<u64> {
        let epoch = self.reservation_epoch()?;
        let plain = Reservation { epoch, members }.encode()?;
        for _ in 0..8 {
            let key = self.gc_key(
                "reservations",
                &Reference {
                    id: crypto::random_uuid()?,
                    len: plain.len() as u32,
                },
            );
            let bytes = self.seal_gc(&key, &plain)?;
            // Direct create-only write. The log itself is never reserved.
            if let PutResult::Applied(_) = self.inner.base.put_immutable(&key, bytes).await? {
                return Ok(epoch);
            }
        }
        Err("reservation ID collision".into())
    }

    async fn flush_reservations(&self, batch: Batch) {
        let (members, waiters): (Vec<_>, Vec<_>) = batch.into_iter().unzip();
        let result = self
            .put_reservation(members)
            .await
            .map_err(|e| e.to_string());
        for waiter in waiters {
            let _ = waiter.send(result.clone());
        }
    }

    async fn reserve_member(&self, member: ReservedObject) -> Result<u64> {
        self.validate_member(&member)?;
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.inner.reservations.pending.lock().unwrap();
            if pending.iter().any(|(m, _)| m.key == member.key) {
                return Err("duplicate in-flight reservation".into());
            }
            pending.push((member, tx));
            if pending.len() == 1 {
                // Only the first waiter schedules a flush. Cancellation of
                // that waiter must not strand the rest of the batch.
                let owner = self.clone();
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    let batch =
                        std::mem::take(&mut *owner.inner.reservations.pending.lock().unwrap());
                    if !batch.is_empty() {
                        owner.flush_reservations(batch).await;
                    }
                });
            } else if pending.len() == gc::MAX_RESERVATION {
                let batch = std::mem::take(&mut *pending);
                let owner = self.clone();
                tokio::spawn(async move { owner.flush_reservations(batch).await });
            }
        }
        let epoch = rx.await??;
        if online_gc::now()? >= epoch {
            return Err(stale_view().into());
        }
        Ok(epoch)
    }

    pub(super) async fn reserve_upload(&self, key: &str, bytes: &[u8]) -> Result<u64> {
        self.reserve_member(ReservedObject {
            key: key.to_owned(),
            len: bytes.len() as u64,
            hash: Sha256::digest(bytes).into(),
        })
        .await
    }

    pub(super) async fn put_pack(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected: Option<&str>,
    ) -> Result<PutResult> {
        if expected.is_some()
            || !key
                .strip_prefix(&self.inner.prefix)
                .and_then(|k| k.strip_prefix("packs/"))
                .is_some_and(uuid)
        {
            return Err("pack PUT requires a fresh immutable pack key".into());
        }
        let (hash, bytes) = digest(bytes).await?;
        let epoch = self
            .reserve_member(ReservedObject {
                key: key.to_owned(),
                len: bytes.len() as u64,
                hash,
            })
            .await?;
        let result = self.inner.base.put_data(key, bytes, None).await?;
        if matches!(result, PutResult::Applied(_)) {
            self.record_grant(key.to_owned(), epoch)?;
        }
        Ok(result)
    }

    pub(super) fn record_grant(&self, key: String, epoch: u64) -> Result<()> {
        self.record_grants(vec![key], epoch)
    }

    fn record_grants(&self, keys: Vec<String>, epoch: u64) -> Result<()> {
        let mut grants = self.inner.reservations.grants.lock().unwrap();
        if grants.len() + keys.len() > MAX_GRANTS {
            let now = online_gc::now()?;
            grants.retain(|_, deadline| *deadline > now);
            let additional = keys.iter().filter(|k| !grants.contains_key(*k)).count();
            if grants.len() + additional > MAX_GRANTS {
                return Err(Box::new(TransactionLimit("reservation receipt limit")));
            }
        }
        for key in keys {
            grants
                .entry(key)
                .and_modify(|previous| *previous = (*previous).min(epoch))
                .or_insert(epoch);
        }
        Ok(())
    }
}

async fn digest(bytes: Vec<u8>) -> Result<([u8; 32], Vec<u8>)> {
    if bytes.len() <= 64 * 1024 {
        return Ok((Sha256::digest(&bytes).into(), bytes));
    }
    let hash = move || (Sha256::digest(&bytes).into(), bytes);
    Ok(tokio::task::spawn_blocking(hash).await?)
}

pub(super) struct Publication {
    epoch: u64,
    grants: Vec<String>,
}
impl Publication {
    pub(super) fn check(&self, closed_epoch: u64) -> Result<()> {
        if self.epoch <= closed_epoch {
            return Err(stale_view().into());
        }
        Ok(())
    }
    pub(super) fn published(&self, owner: &NamespaceStore) {
        let mut grants = owner.inner.reservations.grants.lock().unwrap();
        for key in &self.grants {
            grants.remove(key);
        }
    }
}

impl NamespaceStore {
    fn pack_name(&self, id: [u8; 16]) -> String {
        format!(
            "{}packs/{}",
            self.inner.prefix,
            uuid::Uuid::from_bytes(id).simple()
        )
    }

    pub(super) fn record_release(
        &self,
        key: String,
        next: Option<&Reference>,
        epoch: u64,
    ) -> Result<()> {
        // A release chain is built tail-first. Carry the earliest dependency
        // through the head, including the case where assembly crosses epochs.
        let mut grants = self.inner.reservations.grants.lock().unwrap();
        let epoch = match next {
            Some(next) => epoch.min(
                grants
                    .remove(&self.gc_key("releases", next))
                    .ok_or_else(stale_view)?,
            ),
            None => epoch,
        };
        drop(grants);
        self.record_grant(key, epoch)
    }

    pub(super) fn publication_guard(&self, tx: &Transaction) -> Result<Publication> {
        // All regular page, revision and history PUTs happen after this point.
        // Previously prepared objects carry the earlier actual upload epoch.
        let mut epoch = self.reservation_epoch()?;
        let stage = tx.stage.lock().unwrap();
        let mut grants = Vec::new();
        for (&id, &(_, fresh)) in &stage.rc_packs {
            if fresh {
                grants.push(self.pack_name(id));
            }
        }
        for job in &stage.releases {
            grants.push(self.gc_key("releases", job));
        }
        for (key, value) in &stage.writes {
            if let Some(v) = value
                && v.uploaded
                && external(&v.object.bytes)
            {
                grants.push(self.value_key(key, &v.reference));
            }
        }
        let receipts = self.inner.reservations.grants.lock().unwrap();
        for key in &grants {
            epoch = epoch.min(*receipts.get(key).ok_or_else(stale_view)?);
        }
        Ok(Publication { epoch, grants })
    }

    // WAL members keep their immutable names across restarts. A timed grant
    // cannot safely be renewed after a collector has selected an old upload.
    // Give these members a durable reservation from their very first PUT.
    fn wal_key(&self, id: [u8; 16]) -> String {
        self.gc_key("reservations", &Reference { id, len: 0 })
    }
    pub(super) async fn reserve_wal(&self, id: [u8; 16], key: &str, bytes: &[u8]) -> Result<()> {
        let member = ReservedObject {
            key: key.to_owned(),
            len: bytes.len() as u64,
            hash: Sha256::digest(bytes).into(),
        };
        self.validate_member(&member)?;
        let name = self.wal_key(id);
        let plain = Reservation {
            epoch: u64::MAX,
            members: vec![member],
        }
        .encode()?;
        let cipher = self.seal_gc(&name, &plain)?;
        if matches!(
            self.inner.base.put(&name, cipher, None).await?,
            PutResult::Conflict
        ) {
            let old = self.get_reservation(&name).await?;
            if old.encode()? != plain {
                return Err("WAL reservation identity mismatch".into());
            }
        }
        Ok(())
    }

    pub(crate) async fn put_wal_pack(
        &self,
        id: [u8; 16],
        bytes: Vec<u8>,
        replay: bool,
    ) -> Result<()> {
        let key = self.pack_name(id);
        self.reserve_wal(id, &key, &bytes).await?;
        let result = self.inner.base.put_data(&key, bytes.clone(), None).await?;
        if matches!(result, PutResult::Conflict)
            && (!replay
                || !self
                    .inner
                    .base
                    .get_data(&key, bytes.len())
                    .await?
                    .is_some_and(|o| o.bytes == bytes))
        {
            return Err("WAL pack collision".into());
        }
        self.record_grant(key, u64::MAX)
    }

    /// Called only after the remote ledger covers the record. A lost response
    /// can be retried without extending an already released grant. Superseded
    /// spills in coalesced commits still need ordinary orphan collection.
    pub(crate) async fn release_wal(&self, id: [u8; 16], key: &str) -> Result<()> {
        let name = self.wal_key(id);
        let Some(old) = self.inner.base.get(&name, gc::MAX_RECORD + 1024).await? else {
            return Ok(());
        };
        let mut log = Reservation::decode(&self.open_gc(&name, &old.bytes)?)?;
        if log.epoch != u64::MAX || log.members.len() != 1 || log.members[0].key != key {
            return Ok(());
        }
        log.epoch = online_gc::now()?.max(1);
        let cipher = self.seal_gc(&name, &log.encode()?)?;
        if matches!(
            self.inner.base.put(&name, cipher, Some(&old.etag)).await?,
            PutResult::Conflict
        ) {
            return Err("WAL release CAS conflict".into());
        }
        self.inner.reservations.grants.lock().unwrap().remove(key);
        Ok(())
    }

    pub(crate) async fn release_journaled(
        &self,
        writes: &[PreparedWrite],
        packs: &[[u8; 16]],
    ) -> Result<()> {
        for write in writes {
            if let PreparedWrite::Put {
                key,
                reference,
                bytes,
                ..
            } = write
                && external(bytes)
            {
                self.release_wal(
                    reference.id,
                    &self.value_key(self.relative(key)?, reference),
                )
                .await?;
            }
        }
        for &id in packs {
            self.release_wal(id, &self.pack_name(id)).await?;
        }
        Ok(())
    }
}

fn external(bytes: &[u8]) -> bool {
    bytes.is_empty() || bytes.len() > wire::MAX_INLINE
}

impl NamespaceStore {
    /// An atomic import has an explicit batch boundary. Persist the complete
    /// member list before releasing the first request to the bounded PUT queue.
    pub(crate) async fn put_import_batch(
        &self,
        batch: Vec<(String, Vec<u8>)>,
        parallelism: usize,
    ) -> Result<()> {
        if batch.is_empty() || batch.len() > gc::MAX_RESERVATION || parallelism == 0 {
            return Err("invalid import batch".into());
        }
        let (batch, members) = tokio::task::spawn_blocking(move || {
            let members: Vec<_> = batch
                .iter()
                .map(|(key, bytes)| ReservedObject {
                    key: key.clone(),
                    len: bytes.len() as u64,
                    hash: Sha256::digest(bytes).into(),
                })
                .collect();
            (batch, members)
        })
        .await?;
        let mut unique = BTreeSet::new();
        for member in &members {
            self.validate_member(member)?;
            if !unique.insert(member.key.as_str())
                || !member
                    .key
                    .starts_with(&format!("{}packs/", self.inner.prefix))
            {
                return Err("invalid batch pack key".into());
            }
        }
        let epoch = self.put_reservation(members).await?;
        let mut completed = Vec::with_capacity(batch.len());
        let mut uploads = tokio::task::JoinSet::new();
        for (name, bytes) in batch {
            let ns = self.clone();
            uploads.spawn(async move {
                if online_gc::now()? >= epoch {
                    return Err::<_, ConnectionError>(stale_view().into());
                }
                match ns.inner.base.put_data(&name, bytes, None).await? {
                    PutResult::Applied(_) => Ok(name),
                    PutResult::Conflict => Err("immutable UUID pack collision".into()),
                }
            });
            if uploads.len() >= parallelism {
                completed.push(uploads.join_next().await.unwrap()??);
            }
        }
        while let Some(result) = uploads.join_next().await {
            completed.push(result??);
        }
        // A failed atomic import has no session which can reuse partial receipts.
        self.record_grants(completed, epoch)
    }
}
