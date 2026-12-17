//! FUSE trait wiring; operation bodies and adapter state live in sibling modules.
pub mod development;
mod directory;
mod file;
mod flock;
mod handles;
mod inodes;
mod permissions;
mod state;
mod xattrs;
use fuser::*;
pub(crate) use inodes::inode_number;
pub use state::S3Filesystem;
use std::{ffi::OsStr, time::SystemTime};

pub(crate) const STATFS_BLOCK_SIZE: u32 = 4096;

// The count of 4 KiB blocks fits in statfs even when the byte count is 2^64.
pub(crate) fn capacity_blocks(gib: u64) -> Option<u64> {
    gib.checked_mul((1 << 30) / u64::from(STATFS_BLOCK_SIZE))
}

#[test]
fn display_capacity_uses_blocks_without_overflowing_bytes() {
    assert_eq!(capacity_blocks(1 << 20), Some(1 << 38));
    assert_eq!(capacity_blocks(1 << 34), Some(1 << 52));
    assert_eq!(capacity_blocks(1 << 46), None);
}

impl Filesystem for S3Filesystem {
    fn flock(
        &self,
        req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        typ: i32,
        wait: bool,
        reply: ReplyEmpty,
    ) {
        self.handle_flock(req.unique(), fh, typ, wait, reply);
    }

    fn interrupt(&self, unique: RequestId) {
        self.flock.interrupt(unique)
    }
    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyStatfs) {
        let _trace = simultafs::request_trace::operation("statfs");
        // Virtual display capacity only; no usage requests or remote quota.
        let blocks = self.capacity_blocks;
        reply.statfs(
            blocks,
            blocks,
            blocks,
            0,
            u64::MAX,
            STATFS_BLOCK_SIZE,
            255,
            STATFS_BLOCK_SIZE,
        );
    }
    fn destroy(&mut self) {
        let _trace = simultafs::request_trace::operation("destroy");
        self.shutdown();
    }
    fn syncfs(&self, _req: &Request, _ino: INodeNo, reply: ReplyEmpty) {
        let _trace = simultafs::request_trace::operation("syncfs");
        match self.runtime.block_on(self.writeback.sync_all()) {
            Ok(()) => reply.ok(),
            Err(error) => reply.error(state::errno(error)),
        }
    }
    fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> std::io::Result<()> {
        let _trace = simultafs::request_trace::operation("init");
        let _ = config.set_max_write(1024 * 1024);
        // Combine directory enumeration and attribute lookup when the kernel
        // requests it. Plain name-only enumeration remains available.
        let _ = config
            .add_capabilities(InitFlags::FUSE_DO_READDIRPLUS | InitFlags::FUSE_READDIRPLUS_AUTO);
        // Keep normal I/O direct, but let the kernel manage mapped pages.
        // The high capability bit is carried in the extended INIT reply.
        config
            .add_capabilities(
                InitFlags::FUSE_INIT_EXT
                    | InitFlags::FUSE_DIRECT_IO_ALLOW_MMAP
                    | InitFlags::FUSE_FLOCK_LOCKS,
            )
            .map_err(|_| {
                log::error!(
                    "S3 mounts require Linux FUSE DIRECT_IO_ALLOW_MMAP and FLOCK_LOCKS support"
                );
                std::io::Error::from_raw_os_error(libc::EOPNOTSUPP)
            })?;
        config
            .add_capabilities(InitFlags::FUSE_POSIX_ACL | InitFlags::FUSE_DONT_MASK)
            .map_err(|_| std::io::Error::from_raw_os_error(libc::EOPNOTSUPP))?;
        Ok(())
    }
    fn forget(&self, _req: &Request, ino: INodeNo, nlookup: u64) {
        let _trace = simultafs::request_trace::operation("forget");
        self.forget_node(ino, nlookup);
    }
    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let _trace = simultafs::request_trace::operation("lookup");
        self.handle_lookup(_req, parent, name, reply)
    }
    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let _trace = simultafs::request_trace::operation("getattr");
        self.handle_getattr(_req, ino, _fh, reply)
    }
    fn getxattr(&self, _req: &Request, ino: INodeNo, name: &OsStr, size: u32, reply: ReplyXattr) {
        let _trace = simultafs::request_trace::operation("getxattr");
        self.handle_getxattr(ino, name, size, reply);
    }
    fn listxattr(&self, _req: &Request, ino: INodeNo, size: u32, reply: ReplyXattr) {
        let _trace = simultafs::request_trace::operation("listxattr");
        self.handle_listxattr(ino, size, reply);
    }
    fn setxattr(
        &self,
        req: &Request,
        ino: INodeNo,
        name: &OsStr,
        value: &[u8],
        flags: i32,
        position: u32,
        reply: ReplyEmpty,
    ) {
        let _trace = simultafs::request_trace::operation("setxattr");
        if position != 0 {
            return reply.error(Errno::EINVAL);
        }
        self.handle_setxattr(req, ino, name, value, flags, reply);
    }
    fn removexattr(&self, req: &Request, ino: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let _trace = simultafs::request_trace::operation("removexattr");
        self.handle_removexattr(req, ino, name, reply);
    }
    fn create(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        _flags: i32,
        _kill_suid_gid: bool,
        _owner: Owner,
        reply: ReplyCreate,
    ) {
        let _trace = simultafs::request_trace::operation("create");
        self.handle_create(
            _req,
            parent,
            name,
            _mode,
            _umask,
            _flags,
            _kill_suid_gid,
            _owner,
            reply,
        )
    }
    fn mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        _mode: u32,
        _umask: u32,
        _owner: Owner,
        reply: ReplyEntry,
    ) {
        let _trace = simultafs::request_trace::operation("mkdir");
        self.handle_mkdir(_req, parent, name, _mode, _umask, _owner, reply)
    }
    fn open(
        &self,
        _req: &Request,
        ino: INodeNo,
        _flags: OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let _trace = simultafs::request_trace::operation("open");
        self.handle_open(_req, ino, _flags, _kill_suid_gid, reply)
    }
    fn read(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let _trace = simultafs::request_trace::operation("read");
        self.handle_read(_req, _ino, fh, offset, size, _flags, _lock_owner, reply)
    }
    fn write(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: WriteFlags,
        flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let _trace = simultafs::request_trace::operation("write");
        self.handle_write(
            _req,
            _ino,
            fh,
            offset,
            data,
            _write_flags,
            flags,
            _lock_owner,
            reply,
        )
    }
    fn flush(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        let _trace = simultafs::request_trace::operation("flush");
        self.handle_flush(_req, _ino, fh, _owner, reply)
    }
    fn fsync(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let _trace = simultafs::request_trace::operation("fsync");
        self.handle_fsync(_req, _ino, fh, _datasync, reply)
    }
    fn release(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        _owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let _trace = simultafs::request_trace::operation("release");
        self.handle_release(_req, _ino, fh, _flags, _owner, _flush, reply)
    }
    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<BsdFileFlags>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let _trace = simultafs::request_trace::operation("setattr");
        self.handle_setattr(
            _req,
            ino,
            mode,
            uid,
            gid,
            size,
            atime,
            mtime,
            _ctime,
            fh,
            _crtime,
            _chgtime,
            _bkuptime,
            _flags,
            _kill_suid_gid,
            reply,
        )
    }
    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let _trace = simultafs::request_trace::operation("unlink");
        self.handle_unlink(_req, parent, name, reply)
    }
    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let _trace = simultafs::request_trace::operation("rmdir");
        self.handle_rmdir(parent, name, reply)
    }
    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        _owner: Option<Owner>,
        reply: ReplyEmpty,
    ) {
        let _trace = simultafs::request_trace::operation("rename");
        self.handle_rename(parent, name, newparent, newname, flags, reply)
    }
    fn link(
        &self,
        _req: &Request,
        ino: INodeNo,
        newparent: INodeNo,
        newname: &OsStr,
        reply: ReplyEntry,
    ) {
        let _trace = simultafs::request_trace::operation("link");
        self.handle_link(ino, newparent, newname, reply)
    }
    fn symlink(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        target: &std::path::Path,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        let _trace = simultafs::request_trace::operation("symlink");
        self.handle_symlink(parent, name, target, owner, reply)
    }
    fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
        let _trace = simultafs::request_trace::operation("readlink");
        self.handle_readlink(ino, reply)
    }
    fn opendir(&self, _req: &Request, ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        let _trace = simultafs::request_trace::operation("opendir");
        self.handle_opendir(_req, ino, _flags, reply)
    }
    fn readdir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: ReplyDirectory,
    ) {
        let _trace = simultafs::request_trace::operation("readdir");
        self.handle_readdir(_req, _ino, fh, offset, reply)
    }
    fn readdirplus(
        &self,
        req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: ReplyDirectoryPlus,
    ) {
        let _trace = simultafs::request_trace::operation("readdirplus");
        self.handle_readdirplus(req, ino, fh, offset, reply)
    }
    fn releasedir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        reply: ReplyEmpty,
    ) {
        let _trace = simultafs::request_trace::operation("releasedir");
        self.handle_releasedir(_req, _ino, fh, _flags, reply)
    }
    fn fsyncdir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let _trace = simultafs::request_trace::operation("fsyncdir");
        self.handle_fsyncdir(_req, _ino, _fh, _datasync, reply)
    }
}
