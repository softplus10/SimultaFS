//! File indexes: immutable offset-ordered extents and last-writer ranges.
use super::{codec, header::FormatError, inode::MAX_INLINE_SIZE};
use serde::{Deserialize, Serialize};
pub const FANOUT: usize = crate::btree::MAX_ITEMS;
pub const MAX_ENTRIES: u64 = 1 << 27;
pub const MAX_HEIGHT: u8 = 6;
type Result<T> = std::result::Result<T, FormatError>;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Child {
    pub first: u64,
    pub end: u64,
    pub count: u64,
    pub id: [u8; 16],
    pub len: u32,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Root {
    pub child: Child,
    pub height: u8,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Value {
    Extent {
        object: [u8; 16],
        record_offset: u64,
        chunk_offset: u32,
        chunk_len: u32,
        data: super::inode::DataContext,
        lifetime: super::gc::PackStamp,
    },
    Version(u64),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub start: u64,
    pub end: u64,
    pub value: Value,
}
impl Record {
    pub(crate) fn piece(&self) -> Result<super::inode::ChunkSlice> {
        let len = u32::try_from(
            self.end
                .checked_sub(self.start)
                .ok_or(FormatError::Invalid("extent range"))?,
        )
        .map_err(|_| FormatError::TooLarge)?;
        let piece = match &self.value {
            Value::Extent {
                object,
                record_offset,
                chunk_offset,
                chunk_len,
                data,
                lifetime,
            } => super::inode::ChunkSlice {
                offset: self.start,
                len,
                object: *object,
                record_offset: *record_offset,
                chunk_offset: *chunk_offset,
                chunk_len: *chunk_len,
                data: data.clone(),
                lifetime: lifetime.clone(),
            },
            Value::Version(_) => return Err(FormatError::Invalid("extent record type")),
        };
        piece.validate()?;
        Ok(piece)
    }
    pub(crate) fn extent(piece: &super::inode::ChunkSlice) -> Self {
        let value = Value::Extent {
            object: piece.object,
            record_offset: piece.record_offset,
            chunk_offset: piece.chunk_offset,
            chunk_len: piece.chunk_len,
            data: piece.data.clone(),
            lifetime: piece.lifetime.clone(),
        };
        Self {
            start: piece.offset,
            end: piece.offset + u64::from(piece.len),
            value,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Page {
    Leaf(#[serde(deserialize_with = "codec::bounded::<_, _, FANOUT>")] Vec<Record>),
    Branch(#[serde(deserialize_with = "codec::bounded::<_, _, FANOUT>")] Vec<Child>),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "WireRoot", into = "WireRoot")]
pub struct FileRoot {
    pub size: u64,
    pub allocated: u64,
    pub extents: Option<Root>,
    pub packs: Option<super::pack_index::Child>,
    pub versions: Option<Root>,
    pub flags: [u64; 6],
    pub inline: Vec<u8>,
}

// Postcard tags 0 and 1 exactly match the previous Option<Root>. Older
// clients reject tag 2, so they cannot silently drop the pack index.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
enum ExtentRoots {
    Empty,
    Extents(Root),
    Counted(Root, super::pack_index::Child),
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct WireRoot {
    pub size: u64,
    pub allocated: u64,
    pub extents: ExtentRoots,
    pub versions: Option<Root>,
    /// EOF and five explicitly changed attribute-field versions.
    pub flags: [u64; 6],
    #[serde(
        deserialize_with = "codec::bounded_bytes::<_, MAX_INLINE_SIZE>",
        serialize_with = "codec::serialize_bytes"
    )]
    pub inline: Vec<u8>,
}

impl From<WireRoot> for FileRoot {
    fn from(w: WireRoot) -> Self {
        let (extents, packs) = match w.extents {
            ExtentRoots::Empty => (None, None),
            ExtentRoots::Extents(r) => (Some(r), None),
            ExtentRoots::Counted(r, p) => (Some(r), Some(p)),
        };
        Self {
            size: w.size,
            allocated: w.allocated,
            extents,
            packs,
            versions: w.versions,
            flags: w.flags,
            inline: w.inline,
        }
    }
}
impl From<FileRoot> for WireRoot {
    fn from(r: FileRoot) -> Self {
        let extents = match (r.extents, r.packs) {
            (None, _) => ExtentRoots::Empty,
            (Some(root), None) => ExtentRoots::Extents(root),
            (Some(root), Some(p)) => ExtentRoots::Counted(root, p),
        };
        Self {
            size: r.size,
            allocated: r.allocated,
            extents,
            versions: r.versions,
            flags: r.flags,
            inline: r.inline,
        }
    }
}
impl std::fmt::Debug for FileRoot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileRoot")
            .field("size", &self.size)
            .field("allocated", &self.allocated)
            .field("extents", &self.extents)
            .field("packs", &self.packs)
            .field("versions", &self.versions)
            .field("flags", &self.flags)
            .field("inline_len", &self.inline.len())
            .finish()
    }
}
impl Child {
    pub fn validate(&self) -> Result<()> {
        if self.first >= self.end
            || self.end > i64::MAX as u64
            || self.count == 0
            || self.count > MAX_ENTRIES
            || self.id == [0; 16]
            || !(16..=MAX_INLINE_SIZE as u32).contains(&self.len)
        {
            return Err(FormatError::Invalid("file index child"));
        }
        Ok(())
    }
}
impl Root {
    pub fn validate(&self) -> Result<()> {
        self.child.validate()?;
        if self.height > MAX_HEIGHT {
            return Err(FormatError::Invalid("file index height"));
        }
        Ok(())
    }
}
impl FileRoot {
    pub fn validate(&self, generation: u64) -> Result<()> {
        if self.size > i64::MAX as u64
            || self.allocated > self.size
            || self.flags.iter().any(|v| *v > generation)
        {
            return Err(FormatError::Invalid("file index summary"));
        }
        if let Some(packs) = &self.packs {
            packs.validate()?;
            if self.extents.as_ref().map(|r| r.child.count) != Some(packs.slices) {
                return Err(FormatError::Invalid("pack index slice count"));
            }
        }
        if let Some(root) = &self.extents {
            root.validate()?;
            if root.child.end > self.size
                || self.size <= super::inode::FILE_INLINE_SIZE as u64
                || !self.inline.is_empty()
            {
                return Err(FormatError::Invalid("file extent summary"));
            }
        }
        if self.size > super::inode::FILE_INLINE_SIZE as u64
            && self.extents.is_none()
            && self.allocated != 0
        {
            return Err(FormatError::Invalid("missing allocated extents"));
        }
        if self.size <= super::inode::FILE_INLINE_SIZE as u64 {
            if self.inline.len() as u64 != self.size || self.allocated != self.size {
                return Err(FormatError::Invalid("indexed inline bytes"));
            }
        } else if !self.inline.is_empty() {
            return Err(FormatError::Invalid("large indexed inline bytes"));
        }
        if let Some(root) = &self.versions {
            root.validate()?;
        }
        Ok(())
    }
}
impl Page {
    pub fn bounds(&self) -> (u64, u64, u64) {
        match self {
            Self::Leaf(v) => (v[0].start, v.last().unwrap().end, v.len() as u64),
            Self::Branch(v) => (
                v[0].first,
                v.last().unwrap().end,
                v.iter().map(|c| c.count).sum(),
            ),
        }
    }
    fn validate(&self) -> Result<()> {
        match self {
            Self::Leaf(records) => {
                if records.is_empty() || records.len() > FANOUT {
                    return Err(FormatError::Invalid("file index leaf size"));
                }
                let mut previous = 0;
                for (i, r) in records.iter().enumerate() {
                    if r.start >= r.end || r.end > i64::MAX as u64 || (i > 0 && r.start < previous)
                    {
                        return Err(FormatError::Invalid("file index range order"));
                    }
                    match r.value {
                        Value::Extent { .. } => {
                            r.piece()?;
                        }
                        Value::Version(0) => {
                            return Err(FormatError::Invalid("file range generation"));
                        }
                        _ => {}
                    }
                    previous = r.end;
                }
            }
            Self::Branch(children) => {
                if children.is_empty() || children.len() > FANOUT {
                    return Err(FormatError::Invalid("file index branch size"));
                }
                let mut previous = 0;
                let mut count = 0u64;
                for (i, c) in children.iter().enumerate() {
                    c.validate()?;
                    if i > 0 && c.first < previous {
                        return Err(FormatError::Invalid("file index branch order"));
                    }
                    previous = c.end;
                    count = count.checked_add(c.count).ok_or(FormatError::TooLarge)?;
                }
                if count > MAX_ENTRIES {
                    return Err(FormatError::TooLarge);
                }
            }
        }
        Ok(())
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        codec::frame(b"SMTFSFPG", 5, MAX_INLINE_SIZE, self)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let p: Self = codec::unframe(b"SMTFSFPG", 5, MAX_INLINE_SIZE, bytes)?;
        p.validate()?;
        Ok(p)
    }
}
