//! Atomic namespace v2: encrypted root and radix leaves with bundled revisions.
use super::{
    codec,
    header::{Algorithm, FormatError, SealedRegion},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const VERSION: u16 = 2;
pub const MAX_INLINE: usize = 2048;
pub const MAX_PAGE: usize = 64 * 1024;
pub const MAX_ROOT: usize = 16 * 1024;
pub const LEAF_ENTRIES: usize = 32;
pub const RECENT_COMMITS: usize = 256;
pub const MAX_DEPTH: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reference {
    pub id: [u8; 16],
    pub len: u32,
}
impl Reference {
    pub fn validate(&self, max: usize) -> Result<(), FormatError> {
        if self.id == [0; 16] || self.len as usize > max {
            return Err(FormatError::Invalid("namespace reference"));
        }
        Ok(())
    }
    pub fn etag(&self) -> String {
        format!("\"{}\"", uuid::Uuid::from_bytes(self.id).simple())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Root {
    pub generation: u64,
    pub tree: Option<Reference>,
    #[serde(deserialize_with = "codec::bounded::<_, _, RECENT_COMMITS>")]
    pub recent: Vec<[u8; 16]>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    pub key: String,
    pub value: Reference,
    /// An authenticated copy of a small immutable revision. Empty means external.
    #[serde(deserialize_with = "codec::bounded::<_, _, MAX_INLINE>")]
    pub inline: Vec<u8>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Child {
    pub slot: u8,
    pub page: Reference,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Page {
    Leaf(#[serde(deserialize_with = "codec::bounded::<_, _, LEAF_ENTRIES>")] Vec<Entry>),
    Branch(#[serde(deserialize_with = "codec::bounded::<_, _, 16>")] Vec<Child>),
}
#[derive(Serialize, Deserialize)]
pub struct Envelope {
    pub region: SealedRegion,
}

pub fn hash(key: &str) -> [u8; 32] {
    Sha256::digest(key.as_bytes()).into()
}
pub fn slot(hash: &[u8; 32], depth: usize) -> u8 {
    (hash[depth / 2] >> if depth.is_multiple_of(2) { 4 } else { 0 }) & 15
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
impl Root {
    pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
        codec::frame(b"SMTFSNSR", VERSION, MAX_ROOT, self)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let root: Self = codec::unframe(b"SMTFSNSR", VERSION, MAX_ROOT, bytes)?;
        if let Some(r) = &root.tree {
            r.validate(MAX_PAGE)?;
        }
        if root.recent.contains(&[0; 16])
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
    pub fn decode(bytes: &[u8], path: &[u8]) -> Result<Self, FormatError> {
        if path.len() > MAX_DEPTH || path.iter().any(|slot| *slot >= 16) {
            return Err(FormatError::Invalid("namespace path"));
        }
        let page: Self = codec::unframe(b"SMTFSNSP", VERSION, MAX_PAGE, bytes)?;
        match &page {
            Self::Leaf(entries) => {
                if entries.is_empty() || entries.windows(2).any(|e| e[0].key >= e[1].key) {
                    return Err(FormatError::Invalid("namespace leaf order"));
                }
                for entry in entries {
                    if entry.key.is_empty()
                        || entry.key.len() > 1024
                        || path
                            .iter()
                            .enumerate()
                            .any(|(d, s)| slot(&hash(&entry.key), d) != *s)
                    {
                        return Err(FormatError::Invalid("namespace leaf path/key"));
                    }
                    entry.value.validate(
                        crate::format::inode::MAX_INODE_SIZE.max(super::header::MAX_SIZE),
                    )?;
                    if !entry.inline.is_empty() && entry.inline.len() != entry.value.len as usize {
                        return Err(FormatError::Invalid("namespace inline revision length"));
                    }
                }
            }
            Self::Branch(children) => {
                if path.len() >= MAX_DEPTH
                    || children.is_empty()
                    || children.iter().any(|c| c.slot >= 16)
                    || children.windows(2).any(|c| c[0].slot >= c[1].slot)
                {
                    return Err(FormatError::Invalid("namespace branch"));
                }
                for child in children {
                    child.page.validate(MAX_PAGE)?;
                }
            }
        }
        Ok(page)
    }
}
