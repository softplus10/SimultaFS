//! Mounted range copies through the existing file sessions and writeback.
use super::state::{S3Filesystem, reply_write};
use fuser::{CopyFileRangeFlags, FileHandle, INodeNo, ReplyWrite, Request};
use simultafs::volume::{CopySegment, Error};

const COPY_BUFFER: usize = 1024 * 1024;

impl S3Filesystem {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn handle_copy_file_range(
        &self,
        req: &Request,
        ino_in: INodeNo,
        fh_in: FileHandle,
        offset_in: u64,
        ino_out: INodeNo,
        fh_out: FileHandle,
        offset_out: u64,
        len: u64,
        flags: CopyFileRangeFlags,
        reply: ReplyWrite,
    ) {
        reply_write(reply, || {
            if !flags.is_empty() {
                return Err(Error::Invalid);
            }
            let (source, source_flags) = self.copy_handle(ino_in, fh_in)?;
            let (destination, destination_flags) = self.copy_handle(ino_out, fh_out)?;
            if source_flags.0 & libc::O_ACCMODE == libc::O_WRONLY
                || destination_flags.0 & libc::O_ACCMODE == libc::O_RDONLY
            {
                return Err(std::io::Error::from_raw_os_error(libc::EBADF).into());
            }
            let check_end = |offset: u64| {
                offset
                    .checked_add(len)
                    .filter(|end| *end <= i64::MAX as u64)
                    .ok_or(Error::TooLarge)
            };
            let end_in = check_end(offset_in)?;
            let end_out = check_end(offset_out)?;
            if len == 0 {
                return Ok(0);
            }
            if ino_in == ino_out && offset_in < end_out && offset_out < end_in {
                return Err(Error::Invalid);
            }
            let limit = len.min(COPY_BUFFER as u64) as usize;
            let _memory = self.volume.resources.work_memory(limit as u64 + 256)?;
            // Work on one session at a time, including for same-inode copies.
            // Ranges that overlap are rejected above using the whole request.
            let segment = self
                .runtime
                .block_on(source.lock().unwrap().read_copy_segment(offset_in, limit))?;
            if matches!(&segment, CopySegment::Data(bytes) if bytes.is_empty()) {
                return Ok(0);
            }
            let clear_setid = req.uid() != Some(0);
            loop {
                let mut target = destination.lock().unwrap();
                if clear_setid && self.volume.persistent_writeback_enabled() {
                    target.clear_setid()?;
                }
                let copied = match &segment {
                    CopySegment::Data(bytes) => {
                        self.runtime.block_on(target.write(offset_out, bytes))
                    }
                    CopySegment::Hole(size) if offset_out >= target.size => self
                        .runtime
                        .block_on(target.prepare())
                        .and_then(|()| target.resize(offset_out + *size as u64))
                        .map(|()| *size),
                    // Copying a hole over existing bytes still must zero them.
                    CopySegment::Hole(size) => self
                        .runtime
                        .block_on(target.write(offset_out, &vec![0; *size])),
                };
                let copied = match copied {
                    Err(error @ (Error::NoSpace | Error::NoMemory)) => {
                        drop(target);
                        if self.runtime.block_on(self.writeback.wait_for_progress()) {
                            continue;
                        }
                        return Err(error);
                    }
                    other => other?,
                };
                if clear_setid {
                    target.clear_setid()?;
                }
                drop(target);
                if destination_flags.0 & (libc::O_SYNC | libc::O_DSYNC) != 0 {
                    self.commit(fh_out)?;
                }
                return Ok(copied);
            }
        });
    }
}
