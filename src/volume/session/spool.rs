//! Local anonymous plaintext spool and bounded read-ahead chunk caching.
use super::super::{
    Error, Loaded, Piece, Result, Volume, intervals::IntervalSet, pieces, resources,
};
use crate::{
    crypto::objects,
    format::inode::{self, InodeContent},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    os::{fd::AsRawFd, unix::fs::FileExt},
    sync::Arc,
};
use tokio::task::JoinSet;
use zeroize::Zeroizing;

type ReadTasks = JoinSet<Result<(Vec<Piece>, Zeroizing<Vec<u8>>, resources::Memory)>>;

pub(super) struct SpoolStore {
    file: File,
    accounting: resources::Spool,
    cached: IntervalSet,
    visible_size: u64,
}

impl SpoolStore {
    pub fn new(
        resources: Arc<resources::Resources>,
        file: File,
        size: u64,
        inline: bool,
    ) -> Result<Self> {
        let mut accounting = resources::Spool::new(resources);
        if inline {
            accounting.charge(0, size)?;
        }
        Ok(Self {
            file,
            accounting,
            cached: IntervalSet::from_ranges(if inline { vec![(0, size)] } else { vec![] }),
            visible_size: size,
        })
    }

    pub fn visible_size(&self) -> u64 {
        self.visible_size
    }

    pub fn cached_len(&self) -> usize {
        self.cached.len()
    }

    #[cfg(test)]
    pub fn is_cache_empty(&self) -> bool {
        self.cached.is_empty()
    }

    pub fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        self.file.read_exact_at(buf, offset)?;
        Ok(())
    }

    pub fn write_all_at(&mut self, bytes: &[u8], offset: u64) -> Result<()> {
        self.file.write_all_at(bytes, offset)?;
        self.cached.insert(offset, offset + bytes.len() as u64);
        Ok(())
    }

    pub fn charge(&mut self, start: u64, end: u64) -> Result<()> {
        self.accounting.charge(start, end)
    }

    pub fn set_len(&mut self, size: u64) -> Result<()> {
        self.file.set_len(size)?;
        self.accounting.truncate(size);
        self.cached.truncate(size);
        self.visible_size = self.visible_size.min(size);
        Ok(())
    }

    pub fn reset_after_commit(&mut self, size: u64) {
        self.visible_size = size;
        self.cached.truncate(size);
    }

    /// Punch holes in the local spool when the session is clean.
    /// Returns true if holes were actually punched and cache entries evicted.
    pub fn evict_clean(&mut self, size: u64) -> bool {
        if size <= inode::FILE_INLINE_SIZE as u64 {
            return false;
        }
        // Failure to punch leaves the accounting intact; it must not turn a
        // confirmed remote commit into a failed barrier.
        let result = unsafe {
            libc::fallocate(
                self.file.as_raw_fd(),
                libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
                0,
                size as i64,
            )
        };
        if result == 0 {
            self.accounting.clear();
            self.cached.clear();
            true
        } else {
            false
        }
    }

    pub async fn ensure_range(
        &mut self,
        volume: &Arc<Volume>,
        base: &Loaded,
        start: u64,
        end: u64,
        working_memory: &mut resources::Memory,
        other_meta_count: usize,
    ) -> Result<()> {
        let mut needed = IntervalSet::from_ranges([(start, end.min(self.visible_size))]);
        needed.subtract(&self.cached);
        if needed.is_empty() {
            return Ok(());
        }
        let (all, _index_memory) = match &base.body.content {
            InodeContent::Chunks(_) => (pieces(&base.body), vec![]),
            InodeContent::Indexed(root) if root.size > inode::FILE_INLINE_SIZE as u64 => {
                let (pieces, memory) = volume.indexed_read_pieces(base, start, end).await?;
                (pieces, memory)
            }
            _ => return Ok(()),
        };
        let prefetch = if matches!(base.body.content, InodeContent::Indexed(_)) {
            1
        } else {
            4
        };
        let mut wanted = BTreeSet::new();
        for (i, piece) in all.iter().enumerate() {
            if !needed
                .iter()
                .any(|&(a, b)| piece.offset < b && piece.offset + u64::from(piece.len) > a)
            {
                continue;
            }
            for p in all.iter().skip(i).take(prefetch) {
                if p.offset >= self.visible_size {
                    continue;
                }
                let mut missing = IntervalSet::from_ranges([(
                    p.offset,
                    (p.offset + u64::from(p.len)).min(self.visible_size),
                )]);
                missing.subtract(&self.cached);
                if !missing.is_empty() {
                    wanted.insert((p.object, p.record_offset));
                }
            }
        }
        // Authenticate each physical object once, then scatter its slices into
        // their logical positions. Never overwrite dirty or already cached bytes.
        let mut groups: BTreeMap<_, Vec<Piece>> = BTreeMap::new();
        for p in all {
            if wanted.contains(&(p.object, p.record_offset)) && p.offset < self.visible_size {
                let group = groups.entry((p.object, p.record_offset)).or_default();
                if group
                    .first()
                    .is_some_and(|q: &Piece| q.chunk_len != p.chunk_len || q.data != p.data)
                {
                    return Err(Error::Invalid);
                }
                group.push(p);
            }
        }
        let reservation: Vec<_> = groups
            .values()
            .flatten()
            .map(|p| {
                (
                    p.offset,
                    (p.offset + u64::from(p.len)).min(self.visible_size),
                )
            })
            .collect();
        self.accounting.charge_many(&reservation)?;
        let mut tasks = JoinSet::new();
        for group in groups.into_values() {
            let piece = &group[0];
            let chunk_len = piece.chunk_len;
            let name = volume.data_name(&piece.object);
            let record_offset = piece.record_offset;
            let data = piece.data.clone();
            let suite = base.suite.clone();
            let task_volume = volume.clone();
            tasks.spawn(async move {
                let memory = task_volume
                    .resources
                    .work_memory(resources::record_buffer_bytes(chunk_len))?;
                let bytes = task_volume
                    .store
                    .get_data_range(
                        &name,
                        u64::from(record_offset),
                        chunk_len as usize
                            + crate::crypto::encryption::nonce_size(&suite)?
                            + crate::crypto::encryption::TAG_SIZE,
                    )
                    .await?
                    .ok_or(Error::ChunkMissing)?
                    .bytes;
                let context = crate::format::data_chunk::RecordContext {
                    filesystem_id: &task_volume.fs_id,
                    data_id: &data.id,
                    object_key: &name,
                    offset: record_offset,
                };
                let key = crate::crypto::SecretKey::from_bytes(data.key);
                let plaintext = objects::open_record(&key, &context, &suite, chunk_len, &bytes)?;
                Ok::<_, Error>((group, plaintext, memory))
            });
            if tasks.len() >= volume.writer.parallelism {
                self.receive_read(&mut tasks, working_memory, other_meta_count)
                    .await?;
            }
        }
        while !tasks.is_empty() {
            self.receive_read(&mut tasks, working_memory, other_meta_count)
                .await?;
        }
        Ok(())
    }

    async fn receive_read(
        &mut self,
        tasks: &mut ReadTasks,
        working_memory: &mut resources::Memory,
        other_meta_count: usize,
    ) -> Result<()> {
        let (pieces, bytes, _memory) = tasks.join_next().await.ok_or(Error::Invalid)???;
        for piece in pieces {
            let mut missing = IntervalSet::from_ranges([(
                piece.offset,
                (piece.offset + u64::from(piece.len)).min(self.visible_size),
            )]);
            missing.subtract(&self.cached);
            for &(start, end) in missing.iter() {
                let source = (u64::from(piece.chunk_offset) + start - piece.offset) as usize;
                let count = self.cached.len() + other_meta_count + 2;
                working_memory.resize((count as u64).checked_mul(128).ok_or(Error::TooLarge)?)?;
                self.file
                    .write_all_at(&bytes[source..source + (end - start) as usize], start)?;
                self.cached.insert(start, end);
            }
        }
        Ok(())
    }
}
