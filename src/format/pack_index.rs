//! Inode-private pack membership. The sum of all slice counts must equal
//! the number of records in the corresponding extent tree.
use super::{
    codec,
    file_index::{FANOUT, MAX_ENTRIES, MAX_HEIGHT},
    gc::PackStamp,
    header::FormatError,
    inode::MAX_INLINE_SIZE,
};
use serde::{Deserialize, Serialize};
type Result<T> = std::result::Result<T, FormatError>;
pub type Id = [u8; 16];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub pack: Id,
    pub stamp: PackStamp,
    pub slices: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Child {
    pub first: Id,
    pub last: Id,
    pub slices: u64,
    pub height: u8,
    pub id: Id,
    pub len: u32,
}

impl Child {
    pub fn validate(&self) -> Result<()> {
        if self.first == [0; 16]
            || self.first > self.last
            || self.id == [0; 16]
            || !(1..=MAX_ENTRIES).contains(&self.slices)
            || self.height > MAX_HEIGHT
            || !(16..=MAX_INLINE_SIZE as u32).contains(&self.len)
        {
            return Err(FormatError::Invalid("pack index summary"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Page {
    Leaf(#[serde(deserialize_with = "codec::bounded::<_, _, FANOUT>")] Vec<Entry>),
    Branch(#[serde(deserialize_with = "codec::bounded::<_, _, FANOUT>")] Vec<Child>),
}

impl Page {
    pub fn summary(&self, id: Id, len: u32) -> Result<Child> {
        let invalid = FormatError::Invalid("pack index page");
        let (first, last, height, slices) = match self {
            Self::Leaf(rows) => {
                if rows.is_empty()
                    || rows.len() > FANOUT
                    || rows.windows(2).any(|w| w[0].pack >= w[1].pack)
                    || rows
                        .iter()
                        .any(|e| e.stamp.owner == [0; 16] || !(1..=MAX_ENTRIES).contains(&e.slices))
                {
                    return Err(invalid);
                }
                (
                    rows[0].pack,
                    rows.last().unwrap().pack,
                    0,
                    rows.iter().map(|r| r.slices).sum(),
                )
            }
            Self::Branch(children) => {
                if children.is_empty()
                    || children.len() > FANOUT
                    || children
                        .windows(2)
                        .any(|w| w[0].last >= w[1].first || w[0].height != w[1].height)
                {
                    return Err(invalid);
                }
                for c in children {
                    c.validate()?;
                }
                (
                    children[0].first,
                    children.last().unwrap().last,
                    children[0].height + 1,
                    children.iter().map(|c| c.slices).sum(),
                )
            }
        };
        let child = Child {
            first,
            last,
            height,
            slices,
            id,
            len,
        };
        child.validate()?;
        Ok(child)
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.summary([1; 16], 16)?;
        codec::frame(b"SMTFSPRF", 1, MAX_INLINE_SIZE, self)
    }
    pub fn decode(bytes: &[u8], expected: &Child) -> Result<Self> {
        let p: Self = codec::unframe(b"SMTFSPRF", 1, MAX_INLINE_SIZE, bytes)?;
        if &p.summary(expected.id, bytes.len() as u32)? != expected {
            return Err(FormatError::Invalid("pack index child mismatch"));
        }
        Ok(p)
    }
}
