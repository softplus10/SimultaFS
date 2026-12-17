//! Local write and I/O concurrency policy; never serialized into the volume.
use super::{Error, Result};
use crate::format::{
    data_chunk::{MAX_CHUNK_PLAINTEXT, MAX_PACK_PLAINTEXT},
    inode::MAX_INLINE_SIZE,
};

pub const DEFAULT_CHUNK_SIZE: usize = 8 * 1024 * 1024;
pub const DEFAULT_PACK_SIZE: usize = 32 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriterPolicy {
    /// Maximum plaintext bytes in one authenticated/readable record.
    pub chunk_size: usize,
    /// Plaintext target per data PUT, between chunk_size and the format bound.
    pub pack_size: usize,
    /// Per-file upload/download window; also bounds volume maintenance jobs.
    pub parallelism: usize,
}

impl Default for WriterPolicy {
    fn default() -> Self {
        Self {
            chunk_size: DEFAULT_CHUNK_SIZE,
            pack_size: DEFAULT_PACK_SIZE,
            parallelism: 8,
        }
    }
}

impl WriterPolicy {
    /// The CLI checks sizes before prompting or accessing storage. Concurrency
    /// is checked with the remaining volume policy when opening/formatting.
    pub fn validate_sizes(self) -> Result<()> {
        if !(MAX_INLINE_SIZE..=MAX_CHUNK_PLAINTEXT).contains(&self.chunk_size) {
            return Err(Error::Invalid);
        }
        if self.pack_size < self.chunk_size {
            return Err(Error::Other(
                "pack size (--pack-size) must be at least record size (--chunk-size)".into(),
            ));
        }
        if self.pack_size as u64 > MAX_PACK_PLAINTEXT {
            return Err(Error::Other(
                "pack size (--pack-size) must not exceed 8 GiB plaintext".into(),
            ));
        }
        Ok(())
    }

    pub fn validate(self) -> Result<()> {
        self.validate_sizes()?;
        if !(1..=32).contains(&self.parallelism) {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}
