//! Encrypted root history, deferred pack deaths and collector state.
use super::{codec, header::FormatError, namespace::Reference};
use serde::{Deserialize, Serialize};

/// Initial online policy and default per-inventory offline scan budget.
pub const DEFAULT_MAX_OBJECTS: u64 = 1_000_000;
/// Bound release-chain cycle detection independently of the configured scan budget.
pub const MAX_RELEASE_PAGES: usize = 1 << 21;
pub const MAX_ITEMS: usize = 4096;
pub const MAX_PACK_DELTAS: usize = 24_576;
pub const MAX_RECORD: usize = 512 * 1024;
pub const MAX_RESERVATION: usize = 128;
pub const EPOCH_PROBE_SECONDS: u64 = 60;
pub const EPOCH_MAX_SECONDS: u64 = 3600;
pub const EPOCH_GRACE_SECONDS: u64 = 7200;
const OPEN_EPOCHS: usize = EPOCH_GRACE_SECONDS.div_ceil(EPOCH_PROBE_SECONDS) as usize;
pub const MAX_DEFERRED_EPOCHS: usize = 4096;
pub const LEASE_SECONDS: u64 = 180;
/// Supported maximum wall-clock skew. Clients stop before the remote expiry.
pub const CLOCK_MARGIN: u64 = 30;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Deferral {
    /// Retry after a bounded exponential delay. Legacy mismatches are due immediately.
    Mismatch { failures: u8, retry_at: u64 },
    /// Lower bound from the first reservation that did not fit.
    BudgetExceeded { min_members: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeferredEpoch {
    pub epoch: u64,
    pub reason: Deferral,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GcRoot {
    /// Contiguous sweep progress. Deferred epochs retain their logs for recheck.
    pub cleaned_epoch: u64,
    pub revision: u64,
    pub applied: u64,
    pub cleaned: u64,
    /// Live and snapshot-only partitions are published in one CAS.
    pub rc: Option<Reference>,
    pub pinned: Option<Reference>,
    pub pending: Option<Reference>,
    pub installed: Option<Reference>,
    pub delta: Option<DeltaChild>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_DEFERRED_EPOCHS>")]
    pub deferred_epochs: Vec<DeferredEpoch>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct State {
    pub control: u64,
    pub history: Option<Reference>,
    pub scanning: Option<Reference>,
    pub last_collection: u64,
    /// Oldest transaction generation allowed to publish after a GC capture.
    pub floor: u64,
    /// Allocate new uploads here. First publication accepts (closed, current].
    pub current_epoch: u64,
    pub closed_epoch: u64,
    pub epoch_started: u64,
    /// Allocation ended at these timestamps for closed_epoch+1 .. current_epoch.
    #[serde(deserialize_with = "codec::bounded::<_, _, OPEN_EPOCHS>")]
    pub retired_at: Vec<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReservedObject {
    pub key: String,
    pub len: u64,
    /// SHA-256 of the exact ciphertext intended for this key. A failed
    /// create-only PUT cannot transfer ownership of conflicting bytes.
    pub hash: [u8; 32],
    pub rc: Option<RcLocation>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Reservation {
    pub epoch: u64,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_RESERVATION>")]
    pub members: Vec<ReservedObject>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackStamp {
    pub owner: [u8; 16],
    /// Conservative publication-generation lower bound; never later than birth.
    pub birth: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PackDeath {
    pub pack: [u8; 16],
    pub birth: u64,
    pub retirement: [u8; 16],
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Unlinked {
    pub inode: [u8; 16],
    pub revision: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct History {
    /// The retired root. Deaths linearize in generation + 1.
    pub generation: u64,
    pub retired_at: u64,
    /// Logical loss generation when a deferred pack release advances its cursor.
    pub release_origin: Option<u64>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_PACK_DELTAS>")]
    pub packs: Vec<([u8; 16], i64, bool)>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub inodes: Vec<([u8; 16], u32)>,
    pub tree: Option<Reference>,
    pub previous: Option<Reference>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub deaths: Vec<PackDeath>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub unlinked: Vec<Unlinked>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub retired_snapshots: Vec<u64>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub releases: Vec<Reference>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReleaseJob {
    pub inode: [u8; 16],
    pub next: Option<Reference>,
    #[serde(deserialize_with = "codec::bounded::<_, _, 128>")]
    pub packs: Vec<([u8; 16], PackStamp)>,
    #[serde(deserialize_with = "codec::bounded::<_, _, 128>")]
    pub keys: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SharedPack {
    pub birth: u64,
    pub sealed: bool,
    /// Assigned on the terminal transition to zero. Sealing preserves this ID.
    pub retirement: Option<[u8; 16]>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub inodes: Vec<[u8; 16]>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Deletions {
    pub next: Option<Reference>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub keys: Vec<String>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            current_epoch: 1,
            closed_epoch: 0,
            epoch_started: 0,
            retired_at: Vec::new(),
            control: 0,
            history: None,
            scanning: None,
            last_collection: 0,
            floor: 0,
        }
    }
}
impl State {
    /// Retire allocation and fence first publication independently. Even a
    /// large clock jump gives the epoch just retired a full grace period.
    pub(crate) fn maintain(&mut self, now: u64, full: bool) -> Result<bool, FormatError> {
        let elapsed = now.saturating_sub(self.epoch_started);
        let close = self
            .retired_at
            .partition_point(|&t| now.saturating_sub(t) >= EPOCH_GRACE_SECONDS);
        self.closed_epoch += close as u64;
        self.retired_at.drain(..close);
        if elapsed >= EPOCH_MAX_SECONDS || (full && elapsed >= EPOCH_PROBE_SECONDS) {
            self.advance_epoch(now)?;
            self.retired_at.push(now);
            return Ok(true);
        }
        Ok(close != 0)
    }

    /// Exclusive offline inventory has no in-flight writers. It must close
    /// every existing cohort before removing their reservation logs.
    pub(crate) fn close_all_epochs(&mut self, now: u64) -> Result<(), FormatError> {
        self.advance_epoch(now)?;
        self.closed_epoch = self.current_epoch - 1;
        self.retired_at.clear();
        Ok(())
    }

    fn advance_epoch(&mut self, now: u64) -> Result<(), FormatError> {
        if self.current_epoch >= u32::MAX as u64 {
            return Err(FormatError::Invalid("epoch exhausted"));
        }
        self.current_epoch += 1;
        self.epoch_started = now;
        Ok(())
    }
    pub fn validate(&self, generation: u64) -> Result<(), FormatError> {
        if self.floor > generation
            || !(1..=u32::MAX as u64).contains(&self.current_epoch)
            || self.closed_epoch >= self.current_epoch
            || self.current_epoch - self.closed_epoch - 1 != self.retired_at.len() as u64
            || self.retired_at.len() > OPEN_EPOCHS
            || self
                .retired_at
                .last()
                .is_some_and(|&t| t != self.epoch_started)
            || self
                .retired_at
                .windows(2)
                .any(|w| w[1].saturating_sub(w[0]) < EPOCH_PROBE_SECONDS)
        {
            return Err(FormatError::Invalid("GC floor or epoch window"));
        }
        for r in self.history.iter().chain(&self.scanning) {
            r.validate(MAX_RECORD)?;
        }
        Ok(())
    }
}
impl GcRoot {
    pub fn validate(&self) -> Result<(), FormatError> {
        if let Some(d) = &self.delta {
            d.validate()?;
            if d.first != self.applied {
                return Err(FormatError::Invalid("delta coverage"));
            }
        }
        if self.deferred_epochs.len() > MAX_DEFERRED_EPOCHS
            || self.deferred_epochs.iter().any(|entry| {
                entry.epoch == 0
                    || entry.epoch > self.cleaned_epoch
                    || matches!(entry.reason, Deferral::BudgetExceeded { min_members: 0 })
            })
            || self
                .deferred_epochs
                .windows(2)
                .any(|w| w[0].epoch >= w[1].epoch)
            || self.cleaned > self.applied
            || (self.pending.is_none() && self.cleaned != self.applied)
            || (self.applied != 0 && self.rc.is_none())
            || self.pinned.is_some() && (self.rc.is_none() || self.pinned == self.rc)
            || self
                .installed
                .as_ref()
                .is_some_and(|r| r.validate(MAX_RECORD).is_err())
        {
            return Err(FormatError::Invalid("GC checkpoint"));
        }
        for r in self.rc.iter().chain(&self.pinned).chain(&self.pending) {
            r.validate(MAX_RECORD)?;
        }
        Ok(())
    }
}
macro_rules! record {
    ($ty:ty, $magic:literal) => {
        impl $ty {
            pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
                codec::frame($magic, 1, MAX_RECORD, self)
            }
            pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
                codec::unframe($magic, 1, MAX_RECORD, bytes)
            }
        }
    };
}
// The first eight Postcard fields form the original v1 checkpoint.
// v2 appends the history index, v3 adds mismatch IDs and v4 records retry policy.
#[derive(Serialize, Deserialize)]
struct LegacyMismatches(
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_DEFERRED_EPOCHS>")] Vec<u64>,
);
type LegacyCheckpoint = (
    u64,
    u64,
    u64,
    u64,
    Option<Reference>,
    Option<Reference>,
    Option<Reference>,
    Option<Reference>,
);
impl GcRoot {
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        if !self.deferred_epochs.is_empty() {
            return codec::frame(b"SMTFSGRG", 4, MAX_RECORD, self);
        }
        let core = (
            self.cleaned_epoch,
            self.revision,
            self.applied,
            self.cleaned,
            &self.rc,
            &self.pinned,
            &self.pending,
            &self.installed,
        );
        if self.delta.is_some() {
            return codec::frame(b"SMTFSGRG", 2, MAX_RECORD, &(core, &self.delta));
        }
        codec::frame(b"SMTFSGRG", 1, MAX_RECORD, &core)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let mut deferred_epochs = vec![];
        let (core, delta): (LegacyCheckpoint, Option<DeltaChild>) = match bytes.get(8..10) {
            Some([1, 0]) => (codec::unframe(b"SMTFSGRG", 1, MAX_RECORD, bytes)?, None),
            Some([2, 0]) => codec::unframe(b"SMTFSGRG", 2, MAX_RECORD, bytes)?,
            Some([3, 0]) => {
                let (core, delta, legacy): (
                    LegacyCheckpoint,
                    Option<DeltaChild>,
                    LegacyMismatches,
                ) = codec::unframe(b"SMTFSGRG", 3, MAX_RECORD, bytes)?;
                deferred_epochs = legacy
                    .0
                    .into_iter()
                    .map(|epoch| DeferredEpoch {
                        epoch,
                        reason: Deferral::Mismatch {
                            failures: 0,
                            retry_at: 0,
                        },
                    })
                    .collect();
                (core, delta)
            }
            _ => return codec::unframe(b"SMTFSGRG", 4, MAX_RECORD, bytes),
        };
        let (cleaned_epoch, revision, applied, cleaned, rc, pinned, pending, installed) = core;
        Ok(Self {
            cleaned_epoch,
            revision,
            applied,
            cleaned,
            rc,
            pinned,
            pending,
            installed,
            delta,
            deferred_epochs,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaChild {
    pub first: u64,
    pub last: u64,
    pub height: u8,
    pub page: Reference,
    pub newest: Reference,
    pub work: u64,
    pub drops: bool,
}
impl DeltaChild {
    pub(crate) fn validate(&self) -> Result<(), FormatError> {
        self.page.validate(crate::btree::MAX_BYTES)?;
        self.newest.validate(MAX_RECORD)?;
        if self.first > self.last || self.last == u64::MAX || self.height > 64 {
            return Err(FormatError::Invalid("delta bounds"));
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DeltaRow {
    pub generation: u64,
    pub retired_at: u64,
    pub record: Reference,
    pub tree: Option<Reference>,
    pub work: u64,
    pub drops: bool,
}
#[derive(Serialize, Deserialize)]
pub(crate) enum DeltaPage {
    Leaf(#[serde(deserialize_with = "codec::bounded::<_, _, 128>")] Vec<DeltaRow>),
    Branch(#[serde(deserialize_with = "codec::bounded::<_, _, 128>")] Vec<DeltaChild>),
}
record!(History, b"SMTFSGCH");
record!(SharedPack, b"SMTFSGCS");
record!(Deletions, b"SMTFSGCD");

impl Deletions {
    // Only a partially acknowledged, previously verified queue has a v2 head.
    // The authenticated count covers this page and its immutable v1 suffix.
    pub(crate) fn encode_resume(&self, remaining: u64) -> Result<Vec<u8>, FormatError> {
        codec::frame(b"SMTFSGCD", 2, MAX_RECORD, &(remaining, self))
    }

    pub(crate) fn decode_resume(bytes: &[u8]) -> Result<(Option<u64>, Self), FormatError> {
        if bytes.get(8..10) == Some(&2u16.to_le_bytes()) {
            let (remaining, page) = codec::unframe(b"SMTFSGCD", 2, MAX_RECORD, bytes)?;
            return Ok((Some(remaining), page));
        }
        Ok((None, Self::decode(bytes)?))
    }
}
record!(ReleaseJob, b"SMTFSGCJ");
#[derive(Serialize, Deserialize)]
struct LegacyReservation {
    epoch: u64,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_RESERVATION>")]
    members: Vec<(String, u64, [u8; 32])>,
}
impl Reservation {
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        if self.members.iter().all(|m| m.rc.is_none()) {
            let old = LegacyReservation {
                epoch: self.epoch,
                members: self
                    .members
                    .iter()
                    .map(|m| (m.key.clone(), m.len, m.hash))
                    .collect(),
            };
            return codec::frame(b"SMTFSGCR", 1, MAX_RECORD, &old);
        }
        codec::frame(b"SMTFSGCR", 2, MAX_RECORD, self)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        match codec::unframe(b"SMTFSGCR", 2, MAX_RECORD, bytes) {
            Err(FormatError::UnsupportedVersion(1)) => {
                let old: LegacyReservation = codec::unframe(b"SMTFSGCR", 1, MAX_RECORD, bytes)?;
                Ok(Self {
                    epoch: old.epoch,
                    members: old
                        .members
                        .into_iter()
                        .map(|(key, len, hash)| ReservedObject {
                            key,
                            len,
                            hash,
                            rc: None,
                        })
                        .collect(),
                })
            }
            result => result,
        }
    }
}

/// Separate logical inode, physical metadata and pack identities.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Identity {
    Pack([u8; 16]),
    Inode([u8; 16]),
    Metadata(String),
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Count {
    pub refs: u64,
    pub birth: u64,
    pub death: Option<u64>,
    pub snapshot_rc: u64,
    pub retirement: Option<[u8; 16]>,
    pub last_loss: u64,
}
/// The reservation is sealed before the create-only PUT. The same locator
/// is checked against the actual page before deleting an unmatched object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RcLocation {
    pub pinned: bool,
    pub first: Option<Identity>, // None only for the empty live root.
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RcChild {
    pub first: Identity,
    pub last: Identity,
    pub page: Reference,
    pub height: u8,
    pub pinned: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rows {
    Counts(#[serde(deserialize_with = "codec::bounded::<_, _, 128>")] Vec<(Identity, Count)>),
    Branch(#[serde(deserialize_with = "codec::bounded::<_, _, 128>")] Vec<RcChild>),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexPage {
    pub rows: Rows,
}
impl IndexPage {
    pub fn location(&self) -> RcLocation {
        match &self.rows {
            Rows::Counts(rows) => RcLocation {
                pinned: rows.first().is_some_and(|(_, c)| c.refs == 0),
                first: rows.first().map(|(k, _)| k.clone()),
            },
            Rows::Branch(children) => RcLocation {
                pinned: children.first().is_some_and(|c| c.pinned),
                first: children.first().map(|c| c.first.clone()),
            },
        }
    }

    pub fn height(&self) -> u8 {
        match &self.rows {
            Rows::Counts(_) => 0,
            Rows::Branch(children) => children.first().map_or(0, |c| c.height.saturating_add(1)),
        }
    }

    pub fn bounds(&self) -> Option<(&Identity, &Identity)> {
        match &self.rows {
            Rows::Counts(rows) => Some((&rows.first()?.0, &rows.last()?.0)),
            Rows::Branch(children) => Some((&children.first()?.first, &children.last()?.last)),
        }
    }

    fn validate(&self) -> Result<(), FormatError> {
        let invalid = FormatError::Invalid("RC B+Tree page");
        match &self.rows {
            Rows::Counts(rows) => {
                let pinned = self.location().pinned;
                if rows.len() > crate::btree::MAX_ITEMS
                    || rows.windows(2).any(|w| w[0].0 >= w[1].0)
                    || rows.iter().any(|(id, c)| {
                        (c.refs == 0) != pinned
                            || pinned != c.death.is_some()
                            || (!pinned && c.snapshot_rc != 0)
                            || c.death.is_some_and(|d| d < c.birth)
                            || (matches!(id, Identity::Pack(_)) && pinned) != c.retirement.is_some()
                    })
                {
                    return Err(invalid);
                }
            }
            Rows::Branch(children) => {
                let first = children
                    .first()
                    .ok_or(FormatError::Invalid("empty RC branch"))?;
                if children.len() > crate::btree::MAX_ITEMS
                    || first.height >= 64
                    || children.windows(2).any(|w| w[0].last >= w[1].first)
                    || children.iter().any(|c| {
                        c.height != first.height
                            || c.pinned != first.pinned
                            || c.first > c.last
                            || c.page.attempt.is_some()
                            || c.page.len == 0
                            || c.page.validate(crate::btree::MAX_BYTES).is_err()
                    })
                {
                    return Err(invalid);
                }
            }
        }
        Ok(())
    }
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        self.validate()?;
        codec::frame(b"SMTFSGCI", 2, crate::btree::MAX_BYTES, self)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let page: Self = codec::unframe(b"SMTFSGCI", 2, crate::btree::MAX_BYTES, bytes)?;
        page.validate()?;
        Ok(page)
    }
}

#[test]
fn mismatch_roundtrip_preserves_index_and_restores_v2_after_recovery() {
    let reference = Reference {
        attempt: None,
        epoch: 1,
        id: [1; 16],
        len: 7,
    };
    let delta = Some(DeltaChild {
        first: 0,
        last: 1,
        height: 0,
        page: reference.clone(),
        newest: reference,
        work: 5,
        drops: false,
    });
    let none = None::<Reference>;
    let v2 = codec::frame(
        b"SMTFSGRG",
        2,
        MAX_RECORD,
        &(7u64, 9u64, 0u64, 0u64, &none, &none, &none, &none, &delta),
    )
    .unwrap();
    let v3 = codec::frame(
        b"SMTFSGRG",
        3,
        MAX_RECORD,
        &(
            7u64,
            9u64,
            0u64,
            0u64,
            &none,
            &none,
            &none,
            &none,
            &delta,
            vec![2u64, 7],
        ),
    )
    .unwrap();
    let mismatch = |epoch| DeferredEpoch {
        epoch,
        reason: Deferral::Mismatch {
            failures: 0,
            retry_at: 0,
        },
    };
    let mut g = GcRoot::decode(&v3).unwrap();
    g.validate().unwrap();
    assert_eq!(g.deferred_epochs, [mismatch(2), mismatch(7)]);
    g.deferred_epochs[1].reason = Deferral::BudgetExceeded { min_members: 99 };
    let v4 = g.encode().unwrap();
    assert_eq!(&v4[8..10], &4u16.to_le_bytes());
    let mut restored = GcRoot::decode(&v4).unwrap();
    assert_eq!(restored.delta, delta);
    assert_eq!(restored.deferred_epochs, g.deferred_epochs);
    restored.deferred_epochs.clear();
    assert_eq!(restored.encode().unwrap(), v2);
    assert_eq!(GcRoot::decode(&v2).unwrap().encode().unwrap(), v2);
    for bad in [vec![0], vec![8], vec![3, 2], vec![1, 1]] {
        restored.deferred_epochs = bad.into_iter().map(mismatch).collect();
        assert!(restored.validate().is_err());
    }
}
