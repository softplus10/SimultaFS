//! Atomic namespace v14: shared COW metadata, retained roots and online GC fences.
use super::{
    codec,
    header::{Algorithm, FormatError, SealedRegion},
};
use serde::{Deserialize, Serialize};

pub const VERSION: u16 = 14;
// Only the inner root frame changes. Keep the existing envelope AAD and pages.
const ROOT_VERSION: u16 = 15;
pub const MAX_INLINE: usize = 4096;
pub const MAX_PAGE: usize = 64 * 1024;
pub const MAX_ROOT: usize = 16 * 1024;
pub const LEAF_ENTRIES: usize = crate::btree::MAX_ITEMS;
pub const FANOUT: usize = crate::btree::MAX_ITEMS;
pub const TARGET_PAGE: usize = crate::btree::TARGET_BYTES;
pub const RECENT_COMMITS: usize = 256;
pub const MAX_FLOCK_LEASES: usize = 256;
pub const MAX_DEPTH: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference {
    /// A retried WAL publication preserves its logical ETag while allocating
    /// a fresh external ciphertext address on each remote attempt.
    pub attempt: Option<[u8; 16]>,
    pub epoch: u64,
    pub id: [u8; 16],
    pub len: u32,
}
impl Reference {
    pub fn validate(&self, max: usize) -> Result<(), FormatError> {
        if self.attempt == Some([0; 16])
            || self.epoch == 0
            || self.id == [0; 16]
            || self.len as usize > max
        {
            return Err(FormatError::Invalid("namespace reference"));
        }
        Ok(())
    }
    pub fn etag(&self) -> String {
        format!("\"{}\"", uuid::Uuid::from_bytes(self.id).simple())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RootRecord<G> {
    pub generation: u64,
    pub tree: Option<Reference>,
    #[serde(deserialize_with = "codec::bounded::<_, _, RECENT_COMMITS>")]
    pub recent: Vec<(u64, [u8; 16])>,
    pub gc: G,
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_FLOCK_LEASES>")]
    pub flock_leases: Vec<FlockLease>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlockLease {
    pub session: [u8; 16],
    pub expires: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub key: String,
    pub value: Reference,
    /// Canonical embedded ciphertext for a small revision. Empty means external.
    #[serde(
        serialize_with = "codec::serialize_bytes",
        deserialize_with = "codec::bounded_bytes::<_, MAX_INLINE>"
    )]
    pub inline: Vec<u8>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Child {
    pub first: String,
    pub last: String,
    pub height: u8,
    pub page: Reference,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Page {
    Leaf(#[serde(deserialize_with = "codec::bounded::<_, _, LEAF_ENTRIES>")] Vec<Entry>),
    Branch(#[serde(deserialize_with = "codec::bounded::<_, _, FANOUT>")] Vec<Child>),
}
#[derive(Serialize, Deserialize)]
pub struct Envelope {
    pub region: SealedRegion,
}

impl Child {
    pub fn context(&self) -> Vec<u8> {
        // Validated child bounds are bounded by the page/key format limits.
        codec::encode_value(&(self.first.clone(), self.last.clone(), self.height), 4096).unwrap()
    }
}
pub fn aad(fs: &[u8; 16], key: &str, region: &SealedRegion) -> Result<Vec<u8>, FormatError> {
    let mut out = b"SimultaFS/namespace\0".to_vec();
    out.extend(codec::encode_value(
        &(VERSION, fs, key, &region.algorithm, &region.nonce),
        MAX_PAGE,
    )?);
    Ok(out)
}
pub fn seal(
    key: &crate::crypto::SecretKey,
    fs: &[u8; 16],
    name: &str,
    algorithm: &Algorithm,
    plain: &[u8],
    root: bool,
) -> crate::crypto::Result<Vec<u8>> {
    let mut region = crate::crypto::encryption::region(algorithm.clone())?;
    let associated = aad(fs, name, &region)?;
    crate::crypto::encryption::seal(&mut region, key, &associated, plain)?;
    Ok(codec::frame(
        if root { b"SMTFSNSE" } else { b"SMTFSNPE" },
        VERSION,
        MAX_PAGE + 256,
        &Envelope { region },
    )?)
}
pub fn open(
    key: &crate::crypto::SecretKey,
    fs: &[u8; 16],
    name: &str,
    bytes: &[u8],
    root: bool,
) -> crate::crypto::Result<zeroize::Zeroizing<Vec<u8>>> {
    let env: Envelope = codec::unframe(
        if root { b"SMTFSNSE" } else { b"SMTFSNPE" },
        VERSION,
        MAX_PAGE + 256,
        bytes,
    )?;
    crate::crypto::encryption::open(&env.region, key, &aad(fs, name, &env.region)?)
}
pub type Root = RootRecord<super::gc::State>;
type LegacyState = (
    u64,
    Option<Reference>,
    Option<Reference>,
    u64,
    u64,
    u64,
    u64,
    u64,
);
impl Root {
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        codec::frame(b"SMTFSNSR", ROOT_VERSION, MAX_ROOT, self)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let root: Self = if bytes.get(8..10) == Some(&VERSION.to_le_bytes()) {
            let old: RootRecord<LegacyState> =
                codec::unframe(b"SMTFSNSR", VERSION, MAX_ROOT, bytes)?;
            let (
                control,
                history,
                scanning,
                last_collection,
                floor,
                current_epoch,
                closed_epoch,
                epoch_started,
            ) = old.gc;
            let retired_at = match current_epoch.checked_sub(closed_epoch) {
                Some(1) => vec![],
                Some(2) => vec![epoch_started],
                _ => return Err(FormatError::Invalid("legacy epoch window")),
            };
            Self {
                generation: old.generation,
                tree: old.tree,
                recent: old.recent,
                flock_leases: old.flock_leases,
                gc: super::gc::State {
                    control,
                    history,
                    scanning,
                    last_collection,
                    floor,
                    current_epoch,
                    closed_epoch,
                    epoch_started,
                    retired_at,
                },
            }
        } else {
            codec::unframe(b"SMTFSNSR", ROOT_VERSION, MAX_ROOT, bytes)?
        };
        root.gc.validate(root.generation)?;
        if root
            .flock_leases
            .iter()
            .any(|lease| lease.session == [0; 16])
            || root
                .flock_leases
                .windows(2)
                .any(|pair| pair[0].session >= pair[1].session)
        {
            return Err(FormatError::Invalid("flock lease registry"));
        }
        if let Some(r) = &root.tree {
            r.validate(MAX_PAGE)?;
        }
        if root.recent.iter().any(|(e, id)| *e == 0 || *id == [0; 16])
            || root
                .recent
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != root.recent.len()
        {
            return Err(FormatError::Invalid("namespace commit history"));
        }
        if root.recent.len() as u64 != root.generation.min(RECENT_COMMITS as u64) {
            return Err(FormatError::Invalid("namespace generation/history"));
        }
        Ok(root)
    }
}
impl Page {
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        codec::frame(b"SMTFSNSP", VERSION, MAX_PAGE, self)
    }
    pub fn bounds(&self) -> (&str, &str, u8) {
        match self {
            Self::Leaf(entries) => (&entries[0].key, &entries.last().unwrap().key, 0),
            Self::Branch(children) => (
                &children[0].first,
                &children.last().unwrap().last,
                children[0].height + 1,
            ),
        }
    }
    pub fn validate_context(&self, context: &[u8]) -> Result<(), FormatError> {
        if !context.is_empty() {
            let (first, last, height): (String, String, u8) = codec::decode_value(context)?;
            if self.bounds() != (first.as_str(), last.as_str(), height) {
                return Err(FormatError::Invalid("metadata child range mismatch"));
            }
        }
        Ok(())
    }
    pub fn decode(bytes: &[u8], context: &[u8]) -> Result<Self, FormatError> {
        let page: Self = codec::unframe(b"SMTFSNSP", VERSION, MAX_PAGE, bytes)?;
        match &page {
            Self::Leaf(entries) => {
                if entries.is_empty() || entries.windows(2).any(|e| e[0].key >= e[1].key) {
                    return Err(FormatError::Invalid("metadata leaf order"));
                }
                for entry in entries {
                    if entry.key.is_empty() || entry.key.len() > 1024 {
                        return Err(FormatError::Invalid("metadata leaf key"));
                    }
                    entry.value.validate(
                        crate::format::inode::MAX_INODE_SIZE.max(super::header::MAX_SIZE),
                    )?;
                    if !entry.inline.is_empty() && entry.inline.len() != entry.value.len as usize {
                        return Err(FormatError::Invalid("metadata inline revision length"));
                    }
                }
            }
            Self::Branch(children) => {
                if children.is_empty()
                    || children.iter().any(|c| {
                        c.first.is_empty()
                            || c.first.len() > 1024
                            || c.last.len() > 1024
                            || c.first > c.last
                            || c.height as usize >= MAX_DEPTH
                            || c.height != children[0].height
                    })
                    || children.windows(2).any(|c| c[0].last >= c[1].first)
                {
                    return Err(FormatError::Invalid("metadata branch bounds/height"));
                }
                for child in children {
                    child.page.validate(MAX_PAGE)?;
                }
            }
        }
        page.validate_context(context)?;
        Ok(page)
    }
}

#[test]
fn migrate_legacy_open_epochs_without_shortening_grace() {
    let legacy = |closed| {
        let old = RootRecord::<LegacyState> {
            generation: 7,
            tree: None,
            recent: (1..=7).map(|i| (i, [i as u8; 16])).collect(),
            gc: (9, None, None, 111, 5, 8, closed, 1234),
            flock_leases: vec![],
        };
        codec::frame(b"SMTFSNSR", VERSION, MAX_ROOT, &old).unwrap()
    };
    assert!(Root::decode(&legacy(5)).is_err());
    assert!(Root::decode(&legacy(7)).unwrap().gc.retired_at.is_empty());
    let old = Root::decode(&legacy(6)).unwrap();
    let mut gc = Root::decode(&old.encode().unwrap()).unwrap().gc;
    assert_eq!((gc.control, gc.floor, gc.last_collection), (9, 5, 111));
    assert_eq!(gc.retired_at, [1234]);
    gc.maintain(1234 + 7199, false).unwrap();
    assert_eq!(gc.closed_epoch, 6);
    gc.maintain(1234 + 7200, false).unwrap();
    assert_eq!(gc.closed_epoch, 7);
}
