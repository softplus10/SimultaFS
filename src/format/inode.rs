//! Inode envelope and minimal inline/extent body. No filesystem operations.

use super::{
    codec,
    common::{MAX_METADATA_SIZE, object_aad, validate_extensions, validate_extensions_allowing},
    header::{Extension, FormatError, MAX_EXTENSIONS, SealedRegion},
};
use codec::bounded;
use serde::{Deserialize, Serialize};
type Result<T> = std::result::Result<T, FormatError>;
use super::data_chunk::MAX_CHUNK_PLAINTEXT;
use codec::{bounded_bytes, serialize_bytes};
use std::fmt;
use zeroize::{Zeroize, ZeroizeOnDrop};

pub const VERSION: u16 = 14;
pub const FILE: u8 = 1;
pub const DIRECTORY: u8 = 2;
pub const SYMLINK: u8 = 3;
pub(crate) const ROLLBACK_EPOCH: u16 = 0xb003;
pub const MAX_MUTATIONS: usize = 4096;
pub const MAX_INLINE_SIZE: usize = 64 * 1024;
/// Only tiny file payloads share inode headers; directory/index page bounds stay 64 KiB.
pub const FILE_INLINE_SIZE: usize = 256;
pub const MAX_CHUNK_REFERENCES: usize = 4096;
pub const MAX_INODE_SIZE: usize = MAX_METADATA_SIZE;
const INODE_MAGIC: &[u8; 8] = b"SMTFSINO";
const BODY_MAGIC: &[u8; 8] = b"SMTFSINB";

/// Public S3 inode envelope: a wrapped per-inode key and a separately sealed body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeObject {
    pub wrapped_inode_key: SealedRegion,
    pub protected: SealedRegion,
    #[serde(deserialize_with = "bounded::<_, _, MAX_EXTENSIONS>")]
    pub extensions: Vec<Extension>,
}

/// Minimal plaintext inode. Its contents must be encrypted before upload.
/// Includes numeric ownership, permissions, timestamps and optional file index roots.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InodeBody {
    pub id: [u8; 16],
    pub kind: u8,
    pub generation: u64,
    pub content: InodeContent,
    pub metadata: super::metadata::Metadata,
    pub deleted: bool,
    pub nlink: u32,

    #[serde(deserialize_with = "bounded::<_, _, MAX_MUTATIONS>")]
    pub mutations: Vec<Mutation>,
    #[serde(deserialize_with = "bounded::<_, _, MAX_EXTENSIONS>")]
    pub extensions: Vec<Extension>,
}
impl fmt::Debug for InodeBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InodeBody")
            .field("id", &self.id)
            .field("kind", &self.kind)
            .field("generation", &self.generation)
            .field("content", &self.content)
            .field("metadata", &self.metadata)
            .field("extension_count", &self.extensions.len())
            .finish()
    }
}

/// One immutable record's identity/key. Store only in encrypted extent metadata.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Zeroize, ZeroizeOnDrop)]
pub struct DataContext {
    pub id: [u8; 16],
    pub key: [u8; 32],
}
impl fmt::Debug for DataContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataContext")
            .field("id", &self.id)
            .field("key", &"[REDACTED]")
            .finish()
    }
}

/// Recent committed byte mutations detect overlap even for equal-byte/ABA writes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mutation {
    pub generation: u64,
    pub size_changed: bool,
    pub attribute_fields: u8,
    #[serde(deserialize_with = "bounded::<_, _, 65536>")]
    pub ranges: Vec<(u64, u64)>,
}
/// Inline data, flat slice extents, or indexed slice extents.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum InodeContent {
    Inline(
        #[serde(
            serialize_with = "serialize_bytes",
            deserialize_with = "bounded_bytes::<_, MAX_INLINE_SIZE>"
        )]
        Vec<u8>,
    ),
    Chunks(ChunkedContent),
    Indexed(Box<super::file_index::FileRoot>),
}
impl fmt::Debug for InodeContent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inline(bytes) => f.debug_struct("Inline").field("len", &bytes.len()).finish(),
            Self::Indexed(root) => f.debug_tuple("Indexed").field(root).finish(),
            Self::Chunks(chunks) => f
                .debug_struct("Chunks")
                .field("extent_count", &chunks.extents.len())
                .finish(),
        }
    }
}

/// A logical file range backed by a slice of one independently authenticated record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkSlice {
    pub offset: u64,
    pub len: u32,
    pub object: [u8; 16],
    pub record_offset: u32,
    pub chunk_offset: u32,
    pub chunk_len: u32,
    pub data: DataContext,
    pub lifetime: super::gc::PackStamp,
}

impl ChunkSlice {
    pub fn whole(
        offset: u64,
        len: u32,
        object: [u8; 16],
        record_offset: u32,
        data: DataContext,
    ) -> Self {
        Self {
            offset,
            len,
            object,
            record_offset,
            chunk_offset: 0,
            chunk_len: len,
            data,
            lifetime: super::gc::PackStamp::default(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.object == [0; 16]
            || self.data.id == [0; 16]
            || self
                .record_offset
                .checked_add(self.chunk_len)
                .is_none_or(|end| u64::from(end) + 40 > super::data_chunk::MAX_PACK_BYTES)
            || self.len == 0
            || self.chunk_len == 0
            || self.chunk_len as usize > MAX_CHUNK_PLAINTEXT
            || self
                .chunk_offset
                .checked_add(self.len)
                .is_none_or(|end| end > self.chunk_len)
            || self
                .offset
                .checked_add(u64::from(self.len))
                .is_none_or(|end| end > i64::MAX as u64)
        {
            return Err(FormatError::Invalid("chunk slice bounds"));
        }
        Ok(())
    }

    pub(crate) fn clip(&self, start: u64, end: u64) -> Option<Self> {
        let start = start.max(self.offset);
        let end = end.min(self.offset + u64::from(self.len));
        (start < end).then(|| Self {
            offset: start,
            len: (end - start) as u32,
            chunk_offset: self.chunk_offset + (start - self.offset) as u32,
            ..self.clone()
        })
    }
}

/// Sparse gaps are implicit between ordered, non-overlapping extents.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkedContent {
    pub size: u64,
    #[serde(deserialize_with = "bounded::<_, _, MAX_CHUNK_REFERENCES>")]
    pub extents: Vec<ChunkSlice>,
}

impl ChunkedContent {
    pub fn validate(&self) -> Result<()> {
        if self.size > i64::MAX as u64
            || self.extents.len() > super::file_index::MAX_ENTRIES as usize
        {
            return Err(FormatError::TooLarge);
        }
        let mut cursor = 0;
        let mut objects = std::collections::BTreeMap::new();
        for extent in &self.extents {
            extent.validate()?;
            let end = extent.offset + u64::from(extent.len);
            if extent.offset < cursor || end > self.size {
                return Err(FormatError::Invalid("slice extent order"));
            }
            if objects
                .insert(
                    (extent.object, extent.record_offset),
                    (extent.chunk_len, &extent.data),
                )
                .is_some_and(|previous| previous != (extent.chunk_len, &extent.data))
            {
                return Err(FormatError::Invalid("inconsistent record context"));
            }
            cursor = end;
        }
        Ok(())
    }
}
impl InodeContent {
    pub fn size(&self) -> Result<u64> {
        match self {
            Self::Inline(bytes) => {
                if bytes.len() > MAX_INLINE_SIZE {
                    return Err(FormatError::TooLarge);
                }
                Ok(bytes.len() as u64)
            }
            Self::Chunks(chunks) => {
                chunks.validate()?;
                Ok(chunks.size)
            }
            Self::Indexed(root) => {
                root.validate(u64::MAX)?;
                Ok(root.size)
            }
        }
    }
}

impl InodeObject {
    fn validate(&self) -> Result<()> {
        self.wrapped_inode_key.validate()?;
        self.protected.validate()?;
        validate_extensions(&self.extensions)
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        codec::frame(INODE_MAGIC, VERSION, MAX_INODE_SIZE, self)
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let value: Self = codec::unframe(INODE_MAGIC, VERSION, MAX_INODE_SIZE, bytes)?;
        value.validate()?;
        Ok(value)
    }
    /// Bind to the caller's trusted filesystem and actual S3 key, including for root inodes.
    pub fn wrapping_aad(&self, filesystem_id: &[u8; 16], object_key: &str) -> Result<Vec<u8>> {
        self.wrapped_inode_key.validate_descriptor()?;
        validate_extensions(&self.extensions)?;
        object_aad(
            b"SimultaFS/inode-key\0",
            VERSION,
            filesystem_id,
            object_key,
            &(
                &self.wrapped_inode_key.algorithm,
                &self.wrapped_inode_key.nonce,
                &self.extensions,
            ),
        )
    }
    /// Wrapped-key ciphertext is bound to the body; the body's own ciphertext is excluded.
    pub fn protected_aad(&self, filesystem_id: &[u8; 16], object_key: &str) -> Result<Vec<u8>> {
        self.wrapped_inode_key.validate()?;
        self.protected.validate_descriptor()?;
        validate_extensions(&self.extensions)?;
        object_aad(
            b"SimultaFS/inode-body\0",
            VERSION,
            filesystem_id,
            object_key,
            &(
                &self.wrapped_inode_key,
                &self.protected.algorithm,
                &self.protected.nonce,
                &self.extensions,
            ),
        )
    }
}
impl InodeBody {
    fn validate(&self) -> Result<()> {
        if !matches!(self.kind, FILE | DIRECTORY | SYMLINK) {
            return Err(FormatError::Invalid("inode kind"));
        }

        if self.kind == FILE
            && matches!(&self.content, InodeContent::Inline(bytes) if bytes.len() > FILE_INLINE_SIZE)
        {
            return Err(FormatError::TooLarge);
        }
        if self.deleted && self.kind != DIRECTORY {
            return Err(FormatError::Invalid("deleted directory"));
        }
        if self.kind == SYMLINK
            && !matches!(&self.content, InodeContent::Inline(b) if !b.is_empty() && !b.contains(&0) && b.len() <= 4096)
        {
            return Err(FormatError::Invalid("symlink target"));
        }
        if self.mutations.len() > MAX_MUTATIONS {
            return Err(FormatError::TooLarge);
        }
        let mut previous = 0;
        for m in &self.mutations {
            if m.generation <= previous
                || m.generation > self.generation
                || m.attribute_fields & !31 != 0
                || m.ranges.len() > 65536
                || m.ranges.iter().any(|(a, b)| a >= b || *b > i64::MAX as u64)
            {
                return Err(FormatError::Invalid("mutation history"));
            }
            previous = m.generation;
        }
        let mut ranges = Vec::new();
        let mut fields = 0u8;
        let mut size_record = false;
        for m in &self.mutations {
            if fields & m.attribute_fields != 0 || (size_record && m.size_changed) {
                return Err(FormatError::Invalid("duplicate mutation fields"));
            }
            fields |= m.attribute_fields;
            size_record |= m.size_changed;
            ranges.extend(m.ranges.iter().copied());
            if ranges.len() > 65536 {
                return Err(FormatError::TooLarge);
            }
        }
        ranges.sort_unstable();
        if ranges.windows(2).any(|p| p[0].1 > p[1].0) {
            return Err(FormatError::Invalid("overlapping mutation ranges"));
        }
        if let InodeContent::Chunks(c) = &self.content {
            if self.kind != FILE {
                return Err(FormatError::Invalid("chunked inode kind"));
            }
            if c.extents.len() > MAX_CHUNK_REFERENCES {
                return Err(FormatError::TooLarge);
            }
        }
        if let InodeContent::Indexed(root) = &self.content {
            if self.kind != FILE || !self.mutations.is_empty() {
                return Err(FormatError::Invalid("indexed inode kind/history"));
            }
            root.validate(self.generation)?;
        }
        self.content.size()?;
        self.metadata.validate()?;
        validate_extensions_allowing(&self.extensions, &[ROLLBACK_EPOCH])?;
        self.rollback_epoch().map(|_| ())
    }
    pub(crate) fn rollback_epoch(&self) -> Result<Option<[u8; 16]>> {
        let Some(extension) = self
            .extensions
            .iter()
            .find(|e| e.kind == ROLLBACK_EPOCH && e.required)
        else {
            return Ok(None);
        };
        let epoch = <[u8; 16]>::try_from(extension.value.as_slice())
            .map_err(|_| FormatError::Invalid("rollback epoch"))?;
        if self.kind != DIRECTORY || self.deleted || epoch == [0; 16] {
            return Err(FormatError::Invalid("rollback epoch"));
        }
        Ok(Some(epoch))
    }
    pub fn size(&self) -> Result<u64> {
        self.content.size()
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        codec::frame(BODY_MAGIC, VERSION, MAX_INODE_SIZE, self)
    }
    /// Measure a plaintext body without leaving serialized data keys in freed memory.
    pub(crate) fn encoded_len(&self) -> Result<usize> {
        Ok(zeroize::Zeroizing::new(self.encode()?).len())
    }
    /// Parse only after authenticating/decrypting the inode's protected region.
    pub fn decode(plaintext: &[u8]) -> Result<Self> {
        let value: Self = codec::unframe(BODY_MAGIC, VERSION, MAX_INODE_SIZE, plaintext)?;
        value.validate()?;
        Ok(value)
    }
}
