//! Bounded reads for range copies that distinguish file data from sparse holes.
use super::*;

pub enum CopySegment {
    Data(Vec<u8>),
    Hole(usize),
}

impl FileSession {
    /// Read one contiguous data or hole prefix of the requested range.
    pub async fn read_copy_segment(&mut self, offset: u64, len: usize) -> Result<CopySegment> {
        if let Some(pin) = &self.open_pin {
            pin.check()?;
        }
        self.volume.ensure_usable(self.base.body.id)?;
        for _ in 0..CAS_ATTEMPTS {
            match self.read_copy_segment_once(offset, len).await {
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

    async fn read_copy_segment_once(&mut self, offset: u64, len: usize) -> Result<CopySegment> {
        let len = self.size.saturating_sub(offset).min(len as u64);
        if len == 0 {
            return Ok(CopySegment::Data(Vec::new()));
        }
        let end = offset + len;
        let visible = self.spool.visible_size().min(end);
        let mut data = IntervalSet::new();
        if offset < visible {
            match &self.base.body.content {
                InodeContent::Inline(bytes) => data.insert(offset, visible.min(bytes.len() as u64)),
                InodeContent::Indexed(root) if root.size <= inode::FILE_INLINE_SIZE as u64 => {
                    data.insert(offset, visible.min(root.inline.len() as u64));
                }
                InodeContent::Indexed(_) => {
                    let (pieces, _memory) = self
                        .volume
                        .indexed_read_pieces(&self.base, offset, visible)
                        .await?;
                    data.extend(pieces.iter().map(|piece| {
                        (
                            piece.offset.max(offset),
                            (piece.offset + u64::from(piece.len)).min(visible),
                        )
                    }));
                }
                InodeContent::Chunks(chunks) => data.extend(chunks.extents.iter().map(|piece| {
                    (
                        piece.offset.max(offset),
                        (piece.offset + u64::from(piece.len)).min(visible),
                    )
                })),
            }
        }
        // Dirty ranges still describe data after some of them have been staged
        // for upload. A prior shrink clips the old baseline at visible_size.
        let dirty = self.edits.ranges.as_slice();
        let first = dirty.partition_point(|&(_, stop)| stop <= offset);
        data.extend(
            dirty[first..]
                .iter()
                .take_while(|&&(start, _)| start < end)
                .map(|&(start, stop)| (start.max(offset), stop.min(end))),
        );
        match data.as_slice().first() {
            Some(&(start, stop)) if start == offset => Ok(CopySegment::Data(
                self.read_once(offset, (stop - offset) as usize).await?,
            )),
            Some(&(start, _)) => Ok(CopySegment::Hole((start - offset) as usize)),
            None => Ok(CopySegment::Hole(len as usize)),
        }
    }
}
