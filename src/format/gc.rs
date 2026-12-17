//! Encrypted root history, deferred pack deaths and collector state.
use super::{codec, header::FormatError, namespace::Reference};
use serde::{Deserialize, Serialize};

pub const MAX_ITEMS: usize = 4096;
pub const MAX_PACK_DELTAS: usize = 24_576;
pub const MAX_RECORD: usize = 512 * 1024;
pub const MAX_RESERVATION: usize = 128;
pub const LEASE_SECONDS: u64 = 180;
/// Supported maximum wall-clock skew. Clients stop before the remote expiry.
pub const CLOCK_MARGIN: u64 = 30;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Worker {
    pub id: [u8; 16],
    pub expires: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct State {
    /// Orders control-register updates which do not create content generations.
    pub control: u64,
    /// Prefix folded into both indexes. Content commits append after this generation.
    pub applied: u64,
    pub rc: Option<Reference>,
    pub expiration: Option<Reference>,
    pub history: Option<Reference>,
    #[serde(deserialize_with = "codec::bounded::<_, _, 16>")]
    pub archives: Vec<Reference>,
    pub scanning: Option<Reference>,
    /// Legacy v10 wire slot. New collectors never acquire a worker lease.
    pub worker: Option<Worker>,
    pub last_collection: u64,
    pub pending: Option<Reference>,
    /// Oldest transaction generation allowed to publish after a GC capture.
    pub floor: u64,
    /// No object first published by a later CAS may use a reservation
    /// with a deadline at or before this Unix second.
    pub closed_epoch: u64,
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

impl State {
    pub fn validate(&self, generation: u64) -> Result<(), FormatError> {
        if self.applied > self.floor
            || self.rc.is_some() != self.expiration.is_some()
            || (self.applied > 0 && self.rc.is_none())
            || self.floor > generation
            || self.worker.as_ref().is_some_and(|w| w.id == [0; 16])
        {
            return Err(FormatError::Invalid("GC generation/worker"));
        }
        for r in [&self.history, &self.pending, &self.rc, &self.expiration]
            .into_iter()
            .flatten()
        {
            r.validate(MAX_RECORD)?;
        }
        if self.archives.len() > 16 {
            return Err(FormatError::TooLarge);
        }
        for r in self.archives.iter().chain(self.scanning.iter()) {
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
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Count {
    pub refs: u64,
    pub birth: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Event {
    Clock(u64),
    Snapshot(u64),
    Unlink(Unlinked),
    Release(Reference),
    Retired(Identity, Option<[u8; 16]>),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Rows {
    Counts(#[serde(deserialize_with = "codec::bounded::<_, _, 256>")] Vec<(Identity, Count)>),
    Expirations(#[serde(deserialize_with = "codec::bounded::<_, _, 256>")] Vec<(u64, Event)>),
    Branch(#[serde(deserialize_with = "codec::bounded::<_, _, 256>")] Vec<Reference>),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IndexPage {
    pub applied: u64,
    pub rows: Rows,
}
record!(IndexPage, b"SMTFSGCI");
