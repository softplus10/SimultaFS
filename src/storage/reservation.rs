//! Write-ahead reservations for immutable namespace objects and data packs.
use super::*;
use crate::format::gc::{self, Reservation, ReservedObject};
use sha2::{Digest, Sha256};
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, watch};

/// A definitive refusal to publish prepared objects. Only the session
/// retaining the original edits can rebuild them under fresh addresses.
#[derive(Clone, Copy, Debug)]
pub(crate) struct UploadEpochExpired {
    pub(crate) closed_epoch: u64,
}
impl std::fmt::Display for UploadEpochExpired {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "upload epochs through {} are closed", self.closed_epoch)
    }
}
impl std::error::Error for UploadEpochExpired {}

#[derive(Debug)]
pub(super) struct ReservationMismatch;
impl std::fmt::Display for ReservationMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("reservation ciphertext mismatch")
    }
}
impl std::error::Error for ReservationMismatch {}

// A successful publication consumes its grants. Abandoned uploads must not
// grow the mount's receipt table without bound when no collector is running.
const MAX_GRANTS: usize = 65_536;
type Ack = oneshot::Sender<std::result::Result<u64, String>>;
type Batch = Vec<(ReservedObject, Ack)>;

#[derive(Default)]
pub(super) struct Reservations {
    pending: Mutex<Batch>,
    probe: watch::Sender<Option<Instant>>,
    // These grants bridge the gap between upload and the transaction which
    // first publishes the object. The durable log is independently collectible.
    grants: Mutex<BTreeMap<String, u64>>,
}

impl Reservations {
    fn request_probe(&self, now: Instant) {
        if !self.probe.is_closed() {
            self.probe.send_if_modified(|last| {
                if last.is_some_and(|t| {
                    now.saturating_duration_since(t) < Duration::from_secs(gc::EPOCH_PROBE_SECONDS)
                }) {
                    return false;
                }
                *last = Some(now);
                true
            });
        }
    }
}

impl NamespaceStore {
    pub(crate) fn reservation_probes(&self) -> watch::Receiver<Option<Instant>> {
        self.inner.reservations.probe.subscribe()
    }

    fn validate_member(&self, member: &ReservedObject) -> Result<u64> {
        let (kind, epoch, _) = self
            .parse_address(&member.key)
            .ok_or("invalid reservation key")?;
        if member.rc.is_some() && kind != Kind::Rc {
            return Err("RC locator on non-RC reservation".into());
        }
        let limit = if kind == Kind::Pack {
            crate::format::data_chunk::MAX_PACK_BYTES
        } else {
            crate::format::inode::MAX_INODE_SIZE as u64
        };
        if member.len > limit || member.key.len() > 1024 {
            return Err("invalid reservation member".into());
        }
        Ok(epoch)
    }

    pub(crate) async fn get_reservation(&self, key: &str) -> Result<Reservation> {
        let epoch = self.log_epoch(key).ok_or("invalid reservation name")?;
        let object = self
            .inner
            .base
            .get(key, gc::MAX_RECORD + 1024)
            .await?
            .ok_or("missing reservation")?;
        let log = Reservation::decode(&self.open_gc(key, &object.bytes)?)?;
        if log.epoch != epoch || log.members.is_empty() {
            return Err("invalid reservation epoch or member count".into());
        }
        let mut seen = BTreeSet::new();
        for member in &log.members {
            if self.validate_member(member)? != epoch {
                return Err("reservation epoch mismatch".into());
            }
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
        if member.len > crate::format::data_chunk::SMALL_PACK_WIRE_LIMIT {
            return match self.inner.base.data_digest(&member.key, member.len).await {
                Ok(None) => Ok(false),
                Ok(Some(hash)) if hash == member.hash => Ok(true),
                Ok(_) => Err(Box::new(ReservationMismatch)),
                Err(e) if e.is::<crate::storage::s3::ReadLimitExceeded>() => {
                    Err(Box::new(ReservationMismatch))
                }
                Err(e) => Err(e),
            };
        }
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
        let (hash, bytes) = digest(object.bytes).await?;
        if bytes.len() != len || hash != member.hash {
            return Err(Box::new(ReservationMismatch));
        }
        if let Some(location) = &member.rc {
            // Verify the locator against the authenticated, digest-matched
            // candidate itself. A bad hint cannot authorize deletion.
            let page = gc::IndexPage::decode(&self.open_gc(&member.key, &bytes)?)?;
            if page.location() != *location {
                return Err("RC reservation locator mismatch".into());
            }
        }
        Ok(true)
    }

    async fn put_reservation(&self, members: Vec<ReservedObject>) -> Result<u64> {
        let epoch = self.validate_member(members.first().ok_or("empty reservation")?)?;
        for member in &members {
            if self.validate_member(member)? != epoch {
                return Err("mixed reservation epochs".into());
            }
        }
        let plain = Reservation { epoch, members }.encode()?;
        for _ in 0..8 {
            let key = format!(
                "{}namespace/reservations/{}/{}",
                self.inner.prefix,
                self.cohort(epoch),
                uuid::Uuid::from_bytes(crypto::random_uuid()?).simple()
            );
            let bytes = self.seal_gc(&key, &plain)?;
            // Direct create-only write. The log itself is never reserved.
            if let PutResult::Applied(_) = self.inner.base.put_immutable(&key, bytes).await? {
                // Signal before either normal or import payloads are released.
                // Already assigned addresses keep their original epoch.
                self.inner.reservations.request_probe(Instant::now());
                return Ok(epoch);
            }
        }
        Err("reservation ID collision".into())
    }

    async fn flush_reservations(&self, batch: Batch) {
        let mut groups = BTreeMap::<u64, Batch>::new();
        for (member, ack) in batch {
            match self.validate_member(&member) {
                Ok(epoch) => groups.entry(epoch).or_default().push((member, ack)),
                Err(e) => {
                    let _ = ack.send(Err(e.to_string()));
                }
            }
        }
        for group in groups.into_values() {
            let (members, waiters): (Vec<_>, Vec<_>) = group.into_iter().unzip();
            let result = self
                .put_reservation(members)
                .await
                .map_err(|e| e.to_string());
            for waiter in waiters {
                let _ = waiter.send(result.clone());
            }
        }
    }

    pub(super) async fn reserve_member(&self, member: ReservedObject) -> Result<u64> {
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
        rx.await?.map_err(Into::into)
    }

    pub(super) async fn reserve_upload(&self, key: &str, bytes: &[u8]) -> Result<u64> {
        self.reserve_member(ReservedObject {
            rc: None,
            key: key.to_owned(),
            len: bytes.len() as u64,
            hash: Sha256::digest(bytes).into(),
        })
        .await
    }

    pub(super) async fn put_pack_file(
        &self,
        key: &str,
        file: std::fs::File,
        len: u64,
        hash: [u8; 32],
    ) -> Result<PutResult> {
        if !matches!(self.parse_address(key), Some((Kind::Pack, _, _))) || self.journal_pack(key) {
            return Err("large pack requires a fresh physical address".into());
        }
        let epoch = self
            .reserve_member(ReservedObject {
                rc: None,
                key: key.to_owned(),
                len,
                hash,
            })
            .await?;
        let result = self.inner.base.put_data_file(key, file, len, hash).await?;
        if matches!(result, PutResult::Applied(_)) {
            self.record_grant(key.to_owned(), epoch)?;
        }
        Ok(result)
    }

    pub(super) async fn put_pack(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected: Option<&str>,
    ) -> Result<PutResult> {
        if expected.is_some() || !matches!(self.parse_address(key), Some((Kind::Pack, _, _))) {
            return Err("pack PUT requires a fresh immutable pack key".into());
        }
        let (hash, bytes) = digest(bytes).await?;
        let epoch = self
            .reserve_member(ReservedObject {
                rc: None,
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
            let closed = self
                .inner
                .known_root
                .lock()
                .unwrap()
                .as_ref()
                .map_or(0, |(s, _)| s.root.gc.closed_epoch);
            grants.retain(|_, epoch| *epoch > closed);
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
    pub(super) oldest_grant: u64,
    pub(super) newest_grant: u64,
    pub(super) grants: Vec<String>,
}
impl Publication {
    pub(super) fn published(&self, owner: &NamespaceStore) {
        let mut grants = owner.inner.reservations.grants.lock().unwrap();
        for key in &self.grants {
            grants.remove(key);
        }
    }
}

impl NamespaceStore {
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
        let mut oldest_grant = u64::MAX;
        let mut newest_grant = 0;
        let stage = tx.stage.lock().unwrap();
        let mut grants = Vec::new();
        for (&id, &(_, fresh)) in &stage.rc_packs {
            if fresh && pack_epoch(&id) == 0 {
                let name = self.pack_name(id);
                if !stage
                    .writes
                    .get(self.relative(&name)?)
                    .is_some_and(Option::is_some)
                {
                    return Err("WAL pack without payload".into());
                }
            } else if fresh {
                newest_grant = newest_grant.max(pack_epoch(&id));
                grants.push(self.pack_name(id));
            }
        }
        for job in &stage.releases {
            newest_grant = newest_grant.max(job.epoch);
            grants.push(self.gc_key("releases", job));
        }
        for (key, value) in &stage.writes {
            if let Some(v) = value
                && v.uploaded
                && external(&v.object.bytes)
            {
                newest_grant = newest_grant.max(v.reference.epoch);
                grants.push(self.value_key(key, &v.reference));
            }
        }
        let receipts = self.inner.reservations.grants.lock().unwrap();
        for key in &grants {
            let Some(&earliest) = receipts.get(key) else {
                // Capacity pruning may already have removed a closed receipt.
                // An address can prove expiry, never a successful create.
                let closed_epoch = self
                    .inner
                    .known_root
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map_or(0, |(s, _)| s.root.gc.closed_epoch);
                if self
                    .parse_address(key)
                    .is_some_and(|(_, epoch, _)| epoch <= closed_epoch)
                {
                    return Err(UploadEpochExpired { closed_epoch }.into());
                }
                return Err(stale_view().into());
            };
            // A release chain can have older dependencies than its head.
            oldest_grant = oldest_grant.min(earliest);
        }
        Ok(Publication {
            oldest_grant,
            newest_grant,
            grants,
        })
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
                    rc: None,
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
                match ns.inner.base.put_data(&name, bytes, None).await? {
                    PutResult::Applied(_) => Ok(name),
                    PutResult::Conflict => {
                        Err::<String, ConnectionError>("immutable UUID pack collision".into())
                    }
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

#[test]
fn probe_throttle_needs_a_new_write_after_each_interval() {
    let state = Reservations::default();
    let t = Instant::now();
    state.request_probe(t);
    let mut receiver = state.probe.subscribe();
    assert!(!receiver.has_changed().unwrap());
    state.request_probe(t);
    assert_eq!(*receiver.borrow_and_update(), Some(t));
    state.request_probe(t + Duration::from_secs(59));
    assert!(!receiver.has_changed().unwrap());
    state.request_probe(t + Duration::from_secs(60));
    assert!(receiver.has_changed().unwrap());
}
