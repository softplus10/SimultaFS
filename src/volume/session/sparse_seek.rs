use super::{CAS_ATTEMPTS, Error, FileSession, InodeContent, Result};
use std::ops::ControlFlow::{Break, Continue};

#[derive(Clone, Copy)]
pub enum SparseSeek {
    Data,
    Hole,
}

impl FileSession {
    /// Find the next data or hole byte in the working view of the open file.
    /// None means the search starts at or beyond EOF, or no more data exists.
    pub async fn seek_sparse(&mut self, offset: u64, seek: SparseSeek) -> Result<Option<u64>> {
        if let Some(pin) = &self.open_pin {
            pin.check()?;
        }
        self.volume.ensure_usable(self.base.body.id)?;
        for _ in 0..CAS_ATTEMPTS {
            match self.seek_sparse_once(offset, seek).await {
                Err(Error::ChunkMissing) => self.refresh(true).await?,
                result => {
                    if let Some(pin) = &self.open_pin {
                        pin.check()?;
                    }
                    return result;
                }
            }
        }
        Err(Error::Conflict)
    }

    async fn seek_sparse_once(&self, offset: u64, seek: SparseSeek) -> Result<Option<u64>> {
        if offset >= self.size {
            return Ok(None);
        }
        let dirty = self.edits.ranges.as_slice();
        let mut dirty = dirty[dirty.partition_point(|&(_, end)| end <= offset)..]
            .iter()
            .copied()
            .peekable();
        let mut limit = self.spool.visible_size().min(self.size);
        if let SparseSeek::Data = seek
            && let Some(&(start, _)) = dirty.peek()
        {
            // An explicit write supplies the answer at or after its start.
            if start <= offset {
                return Ok(Some(offset));
            }
            limit = limit.min(start);
        }

        let mut cursor = offset;
        let mut consider = |start, end| {
            if end <= cursor {
                return Continue(());
            }
            match seek {
                SparseSeek::Data => Break(cursor.max(start)),
                SparseSeek::Hole if start > cursor => Break(cursor),
                SparseSeek::Hole => {
                    cursor = end;
                    Continue(())
                }
            }
        };
        // Dirty ranges describe all accepted local bytes, including writes
        // already staged for upload. Cached reads never add a data range.
        let mut visit_present = |start, end| {
            while let Some((a, b)) = dirty.next_if(|&(a, _)| a <= start) {
                consider(a, b)?;
            }
            consider(start, end)
        };
        let mut visit_stored = |start: u64, end: u64| {
            let end = end.min(limit);
            let mut next = start;
            for &(a, b) in self.edits.holes.overlapping(start, end) {
                if next < a {
                    visit_present(next, a)?;
                }
                next = b;
            }
            if next < end {
                visit_present(next, end)?;
            }
            Continue(())
        };
        let found = match &self.base.body.content {
            _ if offset >= limit => Continue(()),
            InodeContent::Inline(_) => visit_stored(0, limit),
            InodeContent::Indexed(root) if root.allocated == root.size => visit_stored(0, limit),
            InodeContent::Indexed(_) => {
                self.volume
                    .visit_indexed_extent_ranges(&self.base, offset, limit, visit_stored)
                    .await?
            }
            InodeContent::Chunks(chunks) => {
                let first = chunks
                    .extents
                    .partition_point(|p| p.offset + u64::from(p.len) <= offset);
                chunks.extents[first..]
                    .iter()
                    .take_while(|p| p.offset < limit)
                    .try_for_each(|p| visit_stored(p.offset, p.offset + u64::from(p.len)))
            }
        };
        if let Break(found) = found {
            return Ok(Some(found));
        }
        for (start, end) in dirty {
            if let Break(found) = consider(start, end) {
                return Ok(Some(found));
            }
        }
        Ok(match seek {
            SparseSeek::Data => None,
            SparseSeek::Hole => Some(cursor),
        })
    }
}
