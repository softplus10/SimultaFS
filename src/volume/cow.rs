//! Whole-file clones share immutable data, with private inodes and index pages.
use super::{Error, Loaded, Result, Volume, namespace::validate_name};
use crate::{
    crypto::SecretKey,
    format::{directory::Entry, inode, metadata::Timestamp},
};
use std::{path::Path, sync::Arc};
use zeroize::Zeroizing;

impl Volume {
    /// Prepare a sharing copy by materializing only currently visible bytes into
    /// fresh records/keys. No source record capabilities or mutation history are
    /// persisted in the copy. The source itself is never rewritten.
    pub async fn clone_file_for_share(
        self: &Arc<Self>,
        source: [u8; 16],
        parent: [u8; 16],
        name: &str,
        cache_dir: &Path,
    ) -> Result<Loaded> {
        self.transaction_once(|v| async move {
            v.clone_file_for_share_inner(source, parent, name, cache_dir)
                .await
        })
        .await
    }
    async fn clone_file_for_share_inner(
        self: &Arc<Self>,
        source: [u8; 16],
        parent: [u8; 16],
        name: &str,
        cache_dir: &Path,
    ) -> Result<Loaded> {
        validate_name(name)?;
        if self.lookup(parent, name).await?.is_some() {
            return Err(Error::Exists);
        }
        let loaded = self
            .read_consistent(source, |mut l| async move {
                match l.body.kind {
                    inode::FILE => {}
                    inode::DIRECTORY => return Err(Error::IsDirectory),
                    _ => return Err(Error::Unsupported),
                }
                self.hydrate_file(&mut l).await?;
                Ok(l)
            })
            .await?;
        let etag = loaded.etag.clone();
        let size = loaded.body.size()?;
        let metadata = loaded.body.metadata.clone();
        let count = match &loaded.body.content {
            inode::InodeContent::Chunks(c) => c.extents.len(),
            _ => 1,
        };
        let _ranges_memory = self.resources.memory(count as u64 * 32 + 4096)?;
        let ranges = match &loaded.body.content {
            inode::InodeContent::Chunks(c) => super::intervals::IntervalSet::from_ranges(
                c.extents
                    .iter()
                    .map(|p| (p.offset, p.offset + u64::from(p.len))),
            ),
            _ => super::intervals::IntervalSet::from_ranges([(0, size)]),
        };
        let mut input = self.file(loaded, cache_dir)?;
        let output = self
            .create_inode(self.allocate_inode(&parent)?, inode::FILE, metadata.clone())
            .await?;
        let mut output = self.file(output, cache_dir)?;
        output.resize(size)?;
        let _buffer_memory = self
            .resources
            .work_memory(self.writer.chunk_size as u64 + 4096)?;
        // Commit one pack's worth of copied bytes (at most 64 MiB, plus one
        // record when sizes do not divide evenly), rather than every record.
        let commit_threshold = self.writer.pack_size as u64;
        let mut staged_bytes = 0;
        for &(start, end) in ranges.iter() {
            let mut offset = start;
            while offset < end {
                let count = (end - offset).min(self.writer.chunk_size as u64) as usize;
                let bytes = Zeroizing::new(input.read(offset, count).await?);
                if bytes.len() != count {
                    return Err(Error::Conflict);
                }
                output.write(offset, &bytes).await?;
                staged_bytes += count as u64;
                if staged_bytes >= commit_threshold {
                    output.commit().await?;
                    // Copied ranges are never read again. Release the clean
                    // target spool before accepting the next dirty batch.
                    output.evict_clean_spool()?;
                    staged_bytes = 0;
                }
                offset += count as u64;
            }
        }
        output.commit().await?;
        if self.inode_etag(source).await? != etag {
            return Err(Error::Conflict);
        }
        let base = output.base.clone();
        drop(output);
        let mut body = base.body.clone();
        // These private build generations were never exposed as a file history.
        body.generation = 0;
        body.mutations.clear();
        body.writeback_receipt = None;
        body.metadata = metadata;
        body.metadata.ctime = Timestamp::now();
        body.metadata.created = body.metadata.ctime;
        let loaded = self.publish_file(&base, body).await?;
        self.edit_entry(
            parent,
            name,
            None,
            Some(Entry {
                name: name.into(),
                id: loaded.body.id,
                kind: inode::FILE,
            }),
        )
        .await?;
        Ok(loaded)
    }

    /// Clone one committed regular-file version into a new directory entry.
    /// Local uncommitted writes are excluded. Data records are never fetched or
    /// rewritten; indexed extent metadata is copied into privately keyed pages.
    /// Like create, failed publication can leave unreachable objects for offline GC.
    pub async fn clone_file(
        &self,
        source: [u8; 16],
        parent: [u8; 16],
        name: &str,
    ) -> Result<Loaded> {
        self.transaction(|v| async move { v.clone_file_inner(source, parent, name).await })
            .await
    }
    async fn clone_file_inner(
        &self,
        source: [u8; 16],
        parent: [u8; 16],
        name: &str,
    ) -> Result<Loaded> {
        validate_name(name)?;
        if self.lookup(parent, name).await?.is_some() {
            return Err(Error::Exists);
        }
        let source = self
            .read_consistent(source, |mut loaded| async move {
                match loaded.body.kind {
                    inode::FILE => {}
                    inode::DIRECTORY => return Err(Error::IsDirectory),
                    _ => return Err(Error::Unsupported),
                }
                self.hydrate_file(&mut loaded).await?;
                Ok(loaded)
            })
            .await?;
        let bytes = match &source.body.content {
            inode::InodeContent::Inline(bytes) => bytes.len() as u64,
            inode::InodeContent::Chunks(chunks) => chunks.extents.len() as u64 * 512,
            inode::InodeContent::Indexed(_) => return Err(Error::Invalid),
        };
        let memory = Arc::new(self.resources.memory(bytes + 4096)?);
        let mut body = source.body;
        body.id = self.allocate_inode(&parent)?;
        body.generation = 0;
        body.mutations.clear();
        body.writeback_receipt = None;
        body.nlink = 1;
        body.metadata.ctime = Timestamp::now();
        body.metadata.created = body.metadata.ctime;
        let loaded = Loaded {
            body,
            object_extensions: vec![],
            key: Arc::new(SecretKey::generate()?),
            suite: source.suite,
            etag: String::new(),
            index: None,
            _memory: memory,
            _pin: self.store.reader_pin(),
            _reader: None,
        };
        // No source index state is carried across: its pages remain private and
        // may be retired by source writers immediately after this call.
        let loaded = self
            .publish_file_expected(&loaded, loaded.body.clone(), None)
            .await?;
        self.edit_entry(
            parent,
            name,
            None,
            Some(Entry {
                name: name.into(),
                id: loaded.body.id,
                kind: inode::FILE,
            }),
        )
        .await?;
        Ok(loaded)
    }
}
