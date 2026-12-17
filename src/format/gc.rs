//! Encrypted root history, deferred pack deaths and collector state.
use super::{codec, header::FormatError, namespace::Reference};
use serde::{Deserialize, Serialize};

/// Initial online policy and default per-inventory offline scan budget.
pub const DEFAULT_MAX_OBJECTS: u32 = 1_000_000;
/// Bound release-chain cycle detection independently of the configured scan budget.
pub const MAX_RELEASE_PAGES: usize = 1_000_000;
pub const MAX_ITEMS: usize = 4096;
pub const MAX_PACK_DELTAS: usize = 24_576;
pub const MAX_RECORD: usize = 512 * 1024;
pub const MAX_RESERVATION: usize = 128;
pub const LEASE_SECONDS: u64 = 180;
/// Supported maximum wall-clock skew. Clients stop before the remote expiry.
pub const CLOCK_MARGIN: u64 = 30;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GcRoot {
    /// Last fully processed closed cohort. Late logs are still inventoried.
    pub cleaned_epoch: u64,
    pub revision: u64,
    pub applied: u64,
    pub cleaned: u64,
    /// Live and snapshot-only partitions are published in one CAS.
    pub rc: Option<Reference>,
    pub pinned: Option<Reference>,
    pub pending: Option<Reference>,
    pub installed: Option<Reference>,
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
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReservedObject {
    pub key: String,
    pub len: u64,
    /// SHA-256 of the exact ciphertext intended for this key. A failed
    /// create-only PUT cannot transfer ownership of conflicting bytes.
    pub hash: [u8; 32],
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
            control: 0,
            history: None,
            scanning: None,
            last_collection: 0,
            floor: 0,
        }
    }
}
impl State {
    pub const EPOCH_SECONDS: u64 = 3600;

    /// Rotate at most once per maintenance CAS. Never catch up by skipping
    /// epochs: an upload could have started just before this scan.
    pub(crate) fn rotate_if_due(&mut self, now: u64) -> Result<bool, FormatError> {
        if now.saturating_sub(self.epoch_started) < Self::EPOCH_SECONDS {
            return Ok(false);
        }
        let previous = self.current_epoch;
        self.advance_epoch(now)?;
        self.closed_epoch = previous - 1;
        Ok(true)
    }

    /// Exclusive offline inventory has no in-flight writers. It must close
    /// every existing cohort before removing their reservation logs.
    pub(crate) fn close_all_epochs(&mut self, now: u64) -> Result<(), FormatError> {
        self.advance_epoch(now)?;
        self.closed_epoch = self.current_epoch - 1;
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
            || self.current_epoch - self.closed_epoch > 2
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
        if self.cleaned > self.applied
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
record!(GcRoot, b"SMTFSGRG");
record!(History, b"SMTFSGCH");
record!(SharedPack, b"SMTFSGCS");
record!(Deletions, b"SMTFSGCD");
record!(ReleaseJob, b"SMTFSGCJ");
record!(Reservation, b"SMTFSGCR");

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
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rows {
    Counts(#[serde(deserialize_with = "codec::bounded::<_, _, 128>")] Vec<(Identity, Count)>),
    Branch(#[serde(deserialize_with = "codec::bounded::<_, _, 16>")] Vec<(u8, Reference)>),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexPage {
    pub rows: Rows,
}
record!(IndexPage, b"SMTFSGCI");
