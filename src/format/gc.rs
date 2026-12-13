//! Encrypted root history, deferred pack deaths and reader fences.
use super::{codec, header::FormatError, namespace::Reference};
use serde::{Deserialize, Serialize};

pub const MAX_CLIENTS: usize = 128;
pub const MAX_ITEMS: usize = 4096;
pub const MAX_RECORD: usize = 512 * 1024;
pub const LEASE_SECONDS: u64 = 180;
/// Supported maximum wall-clock skew. Clients stop before the remote expiry.
pub const CLOCK_MARGIN: u64 = 30;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Client {
    pub id: [u8; 16],
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Pin {
    pub expires: u64,
    pub worker_expires: u64,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub roots: Vec<(u64, Option<Reference>)>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Worker {
    pub id: [u8; 16],
    pub expires: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct State {
    /// Orders control-register updates which do not create content generations.
    pub control: u64,
    pub history: Option<Reference>,
    #[serde(deserialize_with = "codec::bounded::<_, _, 16>")]
    pub archives: Vec<Reference>,
    pub scanning: Option<Reference>,
    pub worker: Option<Worker>,
    pub last_collection: u64,
    pub pending: Option<Reference>,
    /// Minimum generation for admitting a new pin. Existing pins can be older.
    pub floor: u64,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_CLIENTS>")]
    pub clients: Vec<Client>,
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
    pub tree: Option<Reference>,
    pub previous: Option<Reference>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub deaths: Vec<PackDeath>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub unlinked: Vec<Unlinked>,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_ITEMS>")]
    pub retired_snapshots: Vec<Reference>,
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
    /// Rotates for each live -> zero transition; sealing preserves this ID.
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
        if self.floor > generation || self.clients.len() > MAX_CLIENTS {
            return Err(FormatError::Invalid("GC generation/client limit"));
        }
        let mut ids = std::collections::BTreeSet::new();
        for c in &self.clients {
            if c.id == [0; 16] || !ids.insert(c.id) {
                return Err(FormatError::Invalid("GC client fence"));
            }
        }
        for r in [&self.history, &self.pending].into_iter().flatten() {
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
record!(Pin, b"SMTFSGPN");
