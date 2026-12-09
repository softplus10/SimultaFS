//! Authenticated snapshot catalog. Tree inodes/pages use their existing formats.
use super::{
    codec::{self, bounded},
    common::{object_aad, validate_extensions},
    header::{Extension, FormatError, MAX_EXTENSIONS, MAX_SIZE, SealedRegion},
    metadata::Timestamp,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const MAX_SNAPSHOTS: usize = 1024;
pub const VERSION: u16 = 4;
type Result<T> = std::result::Result<T, FormatError>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotInfo {
    pub id: [u8; 16],
    pub name: String,
    pub created: Timestamp,
    pub root: [u8; 16],
    pub tree: super::namespace::Reference,
    pub generation: u64,
    #[serde(deserialize_with = "bounded::<_, _, MAX_EXTENSIONS>")]
    pub extensions: Vec<Extension>,
}

pub fn validate_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name.len() > 255
        || name.contains(['/', '\0'])
        || matches!(name, "." | "..")
    {
        return Err(FormatError::Invalid("snapshot name"));
    }
    Ok(())
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    #[serde(deserialize_with = "bounded::<_, _, MAX_SNAPSHOTS>")]
    pub snapshots: Vec<SnapshotInfo>,
    #[serde(deserialize_with = "bounded::<_, _, MAX_EXTENSIONS>")]
    pub extensions: Vec<Extension>,
}
impl Catalog {
    fn validate(&self) -> Result<()> {
        if self.snapshots.len() > MAX_SNAPSHOTS {
            return Err(FormatError::TooLarge);
        }
        let mut ids = BTreeSet::new();
        let mut previous = None;
        for s in &self.snapshots {
            validate_name(&s.name)?;
            s.created.to_system_time()?;
            if s.id == [0; 16]
                || s.root == [0; 16]
                || !ids.insert(s.id)
                || previous.is_some_and(|p: &str| p >= s.name.as_str())
            {
                return Err(FormatError::Invalid("snapshot catalog entry"));
            }
            s.tree.validate(super::namespace::MAX_PAGE)?;
            validate_extensions(&s.extensions)?;
            previous = Some(s.name.as_str());
        }
        validate_extensions(&self.extensions)
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        codec::frame(b"SMTFSSCT", VERSION, MAX_SIZE - 256, self)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let value: Self = codec::unframe(b"SMTFSSCT", VERSION, MAX_SIZE - 256, bytes)?;
        value.validate()?;
        Ok(value)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogObject {
    pub protected: SealedRegion,
    #[serde(deserialize_with = "bounded::<_, _, MAX_EXTENSIONS>")]
    pub extensions: Vec<Extension>,
}
impl CatalogObject {
    fn validate(&self) -> Result<()> {
        self.protected.validate()?;
        validate_extensions(&self.extensions)
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        codec::frame(b"SMTFSSCO", VERSION, MAX_SIZE, self)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let value: Self = codec::unframe(b"SMTFSSCO", VERSION, MAX_SIZE, bytes)?;
        value.validate()?;
        Ok(value)
    }
    pub fn aad(&self, fs: &[u8; 16], key: &str) -> Result<Vec<u8>> {
        self.protected.validate_descriptor()?;
        validate_extensions(&self.extensions)?;
        object_aad(
            b"SimultaFS/snapshot-catalog\0",
            VERSION,
            fs,
            key,
            &(
                &self.protected.algorithm,
                &self.protected.nonce,
                &self.extensions,
            ),
        )
    }
}
