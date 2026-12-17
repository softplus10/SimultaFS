//! Writable adapter. Close queues writeback; fsync acknowledges S3 persistence.
pub(super) use super::{
    handles::{DirCursor, HandleTable, Session},
    inodes::{InodeTable, Node},
};
use fuser::*;
use simultafs::{
    format::{directory::Entry, inode, metadata::Metadata},
    volume::{
        Error, FileSession, Loaded, Volume, inode_cache::InodeCache, resources::Memory,
        writeback::Writeback,
    },
};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

pub(super) const TTL: Duration = Duration::ZERO;
pub(super) const DIRECTORY_TTL: Duration = Duration::from_secs(1);
const DEFAULT_MAX_NODES: usize = 65_536;

pub struct S3Filesystem {
    pub(super) volume: Arc<Volume>,
    pub(super) runtime: tokio::runtime::Runtime,
    inodes: Mutex<InodeTable>,
    handles: Mutex<HandleTable>,
    pub(super) cache: PathBuf,
    pub(super) inode_cache: Arc<InodeCache>,
    pub(super) writeback: Arc<Writeback>,
    control: Option<crate::writeback_control::Control>,
    pub(super) capacity_blocks: u64,
    poller: tokio::task::JoinHandle<()>,
    writer: tokio::task::JoinHandle<()>,
    committer: tokio::task::JoinHandle<()>,
    pub(super) flock: Arc<super::flock::Flock>,
    heartbeat: tokio::task::JoinHandle<()>,
    pub(super) commits: Arc<simultafs::volume::commit_queue::CommitQueue>,
    shutdown: Arc<crate::shutdown::Shutdown>,
}

impl S3Filesystem {
    pub fn new(
        volume: Arc<Volume>,
        runtime: tokio::runtime::Runtime,
        cache: PathBuf,
        poll_interval: Duration,
        shutdown: Arc<crate::shutdown::Shutdown>,
    ) -> Result<Self, Error> {
        let commits = volume.enable_commit_queue()?;
        let root_id = volume.root;
        let inode_cache = Arc::new(InodeCache::new(volume.clone()));
        let writeback = Writeback::new(volume.resources.clone(), inode_cache.clone());
        commits.attach_writeback(&writeback);
        let committer = runtime.spawn(commits.clone().run());
        let writer = runtime.spawn(
            writeback
                .clone()
                .run(runtime.handle().clone(), volume.writer.parallelism),
        );
        let polling = inode_cache.clone();
        let poller = runtime.spawn(async move {
            let mut interval = tokio::time::interval(poll_interval);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                interval.tick().await;
                polling.poll_once().await;
            }
        });
        if volume.local_namespace_enabled() {
            let recovered = runtime.block_on(volume.recover_persistent_writeback(&cache))?;
            log::info!(
                "recovered {recovered} encrypted pending file generations; conflicts remain isolated"
            );
        }
        let flock = Arc::new(super::flock::Flock::new(volume.clone()));
        let heartbeat = runtime.spawn({
            let flock = flock.clone();
            async move { flock.heartbeat().await }
        });
        Ok(Self {
            volume,
            runtime,
            control: None,
            capacity_blocks: (1 << 50) / u64::from(super::STATFS_BLOCK_SIZE), // 1 PiB, display only.
            inodes: Mutex::new(InodeTable::new(root_id, DEFAULT_MAX_NODES)),
            handles: Mutex::new(HandleTable::new(DEFAULT_MAX_NODES)),
            cache,
            inode_cache,
            writeback,
            poller,
            writer,
            committer,
            flock,
            heartbeat,
            commits,
            shutdown,
        })
    }

    pub(super) fn creation_metadata(
        &self,
        parent: [u8; 16],
        owner: Owner,
        mode: u32,
        umask: u32,
        kind: u8,
    ) -> Result<Metadata, Error> {
        let parent = self.runtime.block_on(self.volume.load(parent))?;
        let inherit = parent.body.metadata.mode & 0o2000 != 0;
        let mut mode = (mode & !umask & 0o7777) as u16;
        if inherit && kind == inode::DIRECTORY {
            mode |= 0o2000;
        }
        Ok(Metadata::new(
            owner.uid,
            if inherit {
                parent.body.metadata.gid
            } else {
                owner.gid
            },
            mode,
        ))
    }

    pub(super) fn node(&self, ino: INodeNo) -> Result<Node, Error> {
        self.inodes.lock().unwrap().get(ino)
    }

    pub fn set_capacity_blocks(&mut self, blocks: u64) {
        self.capacity_blocks = blocks;
    }

    pub fn set_node_limit(&self, limit: usize) -> Result<(), Error> {
        if limit < 2 {
            return Err(Error::Invalid);
        }
        self.writeback.set_limit(limit)?;
        self.inodes.lock().unwrap().set_limit(limit);
        self.handles.lock().unwrap().set_limit(limit);
        Ok(())
    }

    pub(super) fn register(&self, parent: INodeNo, entry: &Entry) -> Result<INodeNo, Error> {
        self.register_node(parent, entry, true)
    }

    pub(super) fn register_node(
        &self,
        parent: INodeNo,
        entry: &Entry,
        lookup: bool,
    ) -> Result<INodeNo, Error> {
        self.inodes.lock().unwrap().register(parent, entry, lookup)
    }

    pub(super) fn forget_node(&self, ino: INodeNo, count: u64) {
        self.inodes.lock().unwrap().forget(ino, count);
    }

    pub(super) fn pin_node(&self, ino: INodeNo) -> Result<(), Error> {
        self.inodes.lock().unwrap().pin(ino)
    }

    pub(super) fn unpin_node(&self, ino: INodeNo) {
        self.inodes.lock().unwrap().unpin(ino);
    }

    pub(super) fn reparent_node(&self, id: [u8; 16], parent: INodeNo) {
        self.inodes.lock().unwrap().reparent(id, parent);
    }

    pub(super) fn open_dir_handle(
        &self,
        ino: INodeNo,
        node: &Node,
        memory: Arc<Memory>,
    ) -> Result<FileHandle, Error> {
        self.pin_node(ino)?;
        Ok(self.handles.lock().unwrap().insert_dir(DirCursor {
            id: node.id,
            ino,
            offset: 0,
            after: None,
            _memory: memory,
        }))
    }

    /// Resolve `..` at READDIR time: a directory handle opened before a
    /// rename must report the directory's current parent, not the one
    /// observed at OPENDIR (which may since have been removed and forgotten).
    pub(super) fn current_parent(&self, ino: INodeNo) -> Result<INodeNo, Error> {
        Ok(INodeNo(self.node(ino)?.parent))
    }

    pub(super) fn dir_cursor(&self, fh: FileHandle) -> Result<DirCursor, Error> {
        self.handles.lock().unwrap().dir_cursor(fh)
    }

    pub(super) fn save_dir_cursor(&self, fh: FileHandle, cursor: DirCursor) {
        self.handles.lock().unwrap().save_dir_cursor(fh, cursor);
    }

    pub(super) fn release_dir_handle(&self, fh: FileHandle) {
        let cursor = self.handles.lock().unwrap().remove_dir(fh);
        if let Some(cursor) = cursor {
            self.unpin_node(cursor.ino);
        }
    }

    pub(super) fn session(&self, ino: INodeNo) -> Result<Session, Error> {
        Ok(self.shared_session(ino, None)?.0)
    }

    pub(super) fn active_session(&self, id: &[u8; 16]) -> Option<Session> {
        self.handles.lock().unwrap().active_session(id)
    }

    /// Backend I/O happens outside the global map lock. Recheck after loading
    /// so two concurrent first opens never install independent working states.
    fn shared_session(
        &self,
        ino: INodeNo,
        loaded: Option<Loaded>,
    ) -> Result<(Session, bool), Error> {
        let node = self.node(ino)?;
        if let Some(session) = self.active_session(&node.id) {
            return Ok((session, true));
        }
        let loaded = match loaded {
            Some(loaded) => loaded,
            None => self.runtime.block_on(self.inode_cache.open(node.id))?,
        };
        let candidate = match self
            .runtime
            .block_on(self.volume.open_file(loaded, &self.cache))
        {
            Ok(candidate) => Arc::new(Mutex::new(candidate)),
            Err(error) => {
                // Another first opener may have installed and dirtied the
                // shared session while this opener loaded its baseline.
                if let Some(session) = self.active_session(&node.id) {
                    return Ok((session, true));
                }
                return Err(error);
            }
        };
        loop {
            let mut handles = self.handles.lock().unwrap();
            if let Some(session) = handles.active_session(&node.id) {
                return Ok((session, true));
            }
            if !handles.ensure_file_capacity() {
                drop(handles);
                if self.runtime.block_on(self.writeback.wait_for_progress()) {
                    continue;
                }
                return Err(Error::NoMemory);
            }
            let tracked = match self.writeback.track(node.id, &candidate) {
                Err(Error::NoMemory) => {
                    drop(handles);
                    if self.runtime.block_on(self.writeback.wait_for_progress()) {
                        continue;
                    }
                    return Err(Error::NoMemory);
                }
                other => other?,
            };
            let reused = !Arc::ptr_eq(&tracked, &candidate);
            handles.register_local_file(node.id, &tracked);
            return Ok((tracked, reused));
        }
    }

    pub(super) fn handle(&self, fh: FileHandle) -> Result<Session, Error> {
        self.handles.lock().unwrap().file_session(fh)
    }

    pub(super) fn cache_handle(&self, fh: FileHandle) -> Result<(Session, u64), Error> {
        self.handles.lock().unwrap().cache_handle(fh)
    }

    pub(super) fn lock_handle(
        &self,
        fh: FileHandle,
    ) -> Result<([u8; 16], Session, super::flock::HandleLock), Error> {
        self.handles.lock().unwrap().lock_handle(fh)
    }

    pub(super) fn release_handle(&self, fh: FileHandle) {
        let Some((handle, last)) = self.handles.lock().unwrap().remove_file_handle(fh) else {
            return;
        };
        self.runtime.block_on(self.flock.close(
            &handle.lock,
            &self.writeback,
            &self.commits,
            handle.id,
        ));
        if last {
            // Mapped writes can arrive after the descriptor's earlier FLUSH.
            // Retain and enqueue without waiting on an in-flight inode commit.
            if let Err(error) = self.writeback.submit(handle.id, &handle.session) {
                log::error!("final release writeback remains pending: {error}");
            }
        }
        self.inode_cache.unpin(handle.id);
        self.unpin_node(INodeNo(handle.ino));
        self.handles
            .lock()
            .unwrap()
            .prune_local_file_if_last(handle.id, &handle.session);
        let id = handle.id;
        drop(handle);
        self.writeback.forget_closed(id);
    }

    pub(super) fn add_handle(
        &self,
        ino: INodeNo,
        loaded: Option<Loaded>,
        // The kernel retains per-open-description flags and supplies them to
        // write callbacks; sharing inode data does not share O_APPEND/O_SYNC.
        flags: OpenFlags,
    ) -> Result<FileHandle, Error> {
        let memory = self.volume.resources.memory(1024)?;
        let (session, reused) = self.shared_session(ino, loaded)?;
        let (id, generation) = {
            let mut working = session.lock().unwrap();
            if reused {
                self.runtime.block_on(working.validate_open())?;
            }
            self.inode_cache.pin(&working.base);
            (
                working.base.body.id,
                (flags.0 & libc::O_ACCMODE == libc::O_RDWR).then_some(working.base.body.generation),
            )
        };
        if let Err(error) = self.pin_node(ino) {
            self.inode_cache.unpin(id);
            return Err(error);
        }
        Ok(self
            .handles
            .lock()
            .unwrap()
            .insert_file_handle(id, ino, session, generation, memory))
    }

    pub(super) fn attr(
        &self,
        ino: INodeNo,
        kind: u8,
        size: u64,
        m: &Metadata,
        nlink: u32,
        allocated: u64,
    ) -> Result<FileAttr, Error> {
        Ok(FileAttr {
            ino,
            size,
            blocks: allocated.div_ceil(512),
            atime: m.atime.to_system_time()?,
            mtime: m.mtime.to_system_time()?,
            ctime: m.ctime.to_system_time()?,
            crtime: m.created.to_system_time()?,
            kind: file_type(kind),
            perm: m.mode,
            nlink,
            uid: m.uid,
            gid: m.gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        })
    }

    pub(super) fn getattr_inner(&self, ino: INodeNo) -> Result<FileAttr, Error> {
        let node = self.node(ino)?;
        if node.kind == inode::FILE
            && let Some(session) = self.active_session(&node.id)
        {
            return self.session_attr(ino, &session);
        }
        let loaded = self.runtime.block_on(self.volume.load(node.id))?;
        let size = if node.kind == inode::DIRECTORY {
            0
        } else {
            loaded.body.size()?
        };
        self.attr(
            ino,
            node.kind,
            size,
            &loaded.body.metadata,
            loaded.body.nlink,
            allocation_size(&loaded.body),
        )
    }

    pub(super) fn getattr_handle(&self, ino: INodeNo, fh: FileHandle) -> Result<FileAttr, Error> {
        let s = self.handle(fh)?;
        self.session_attr(ino, &s)
    }

    pub(super) fn loaded_attr(&self, ino: INodeNo, loaded: &Loaded) -> Result<FileAttr, Error> {
        if loaded.body.kind == inode::FILE
            && let Some(session) = self.active_session(&loaded.body.id)
        {
            let s = session.lock().unwrap();
            return self.current_session_attr(ino, &s, loaded);
        }
        self.attr(
            ino,
            loaded.body.kind,
            if loaded.body.kind == inode::DIRECTORY {
                0
            } else {
                loaded.body.size()?
            },
            &loaded.body.metadata,
            loaded.body.nlink,
            allocation_size(&loaded.body),
        )
    }

    fn session_attr(&self, ino: INodeNo, session: &Session) -> Result<FileAttr, Error> {
        let s = session.lock().unwrap();
        let loaded = self.runtime.block_on(self.volume.load(s.base.body.id))?;
        self.current_session_attr(ino, &s, &loaded)
    }

    fn current_session_attr(
        &self,
        ino: INodeNo,
        session: &FileSession,
        loaded: &Loaded,
    ) -> Result<FileAttr, Error> {
        let baseline = &session.base.body.metadata;
        let committed = &loaded.body.metadata;
        let mut metadata = session.metadata.clone();
        if loaded.body.access_acl.is_some() || session.base.body.access_acl.is_some() {
            // The kernel combines ACL entries with the inode's owner, group and
            // mode. All authorization fields must describe the same revision.
            let retained_special = committed.mode & metadata.mode & 0o7000;
            metadata.mode = (committed.mode & 0o777) | retained_special;
            metadata.uid = committed.uid;
            metadata.gid = committed.gid;
        } else if metadata.mode == baseline.mode {
            metadata.mode = committed.mode;
        }
        self.attr(
            ino,
            inode::FILE,
            session.size,
            &metadata,
            loaded.body.nlink,
            self.runtime.block_on(session.stat_allocation())?,
        )
    }

    pub(super) fn commit(&self, fh: FileHandle) -> Result<(), Error> {
        let (id, _session) = self.writeback_handle(fh)?;
        self.volume.check_file_usable(id)?;
        self.runtime.block_on(self.writeback.sync(id))?;
        if self.volume.local_namespace_enabled() {
            self.runtime.block_on(self.commits.barrier())?;
        }
        self.volume.check_file_usable(id)
    }

    fn writeback_handle(&self, fh: FileHandle) -> Result<([u8; 16], Session), Error> {
        self.handles.lock().unwrap().writeback_handle(fh)
    }

    pub(super) fn flush(&self, fh: FileHandle) -> Result<(), Error> {
        let (id, session) = self.writeback_handle(fh)?;
        // Eligible writes/truncates/attributes already checkpoint before their
        // replies. Close must not wait on an inode mutex held by network I/O.
        self.writeback.submit(id, &session)
    }

    pub fn writeback_status(&self) -> Arc<Writeback> {
        self.writeback.clone()
    }

    pub fn enable_writeback_export(&mut self, dir: PathBuf) -> std::io::Result<()> {
        self.control = Some(crate::writeback_control::Control::start(
            dir,
            self.writeback.clone(),
            self.runtime.handle().clone(),
        )?);
        Ok(())
    }

    pub(super) fn shutdown(&mut self) {
        self.flock.stop();
        self.shutdown.begin(crate::shutdown::Phase::Writeback);
        self.poller.abort();
        let drained = match self.runtime.block_on(self.writeback.shutdown()) {
            Ok(()) => true,
            Err(error) => {
                log::error!("mount shutdown has uncommitted data: {error}");
                false
            }
        };
        if let Some(control) = self.control.take() {
            control.finish(&self.writeback, self.runtime.handle());
        }
        self.runtime.block_on(self.commits.shutdown());
        self.heartbeat.abort();
        self.runtime.block_on(self.flock.release_session());
        if drained && let Err(error) = self.runtime.block_on(self.volume.retire_writeback_ledger())
        {
            log::warn!("could not retire empty writeback receipt; retained safely: {error}");
        }
    }
}

pub(super) fn attr_ttl(attr: &FileAttr) -> &'static Duration {
    if attr.kind == FileType::Directory {
        &DIRECTORY_TTL
    } else {
        &TTL
    }
}

pub(super) fn reply_empty(reply: ReplyEmpty, f: impl FnOnce() -> Result<(), Error>) {
    match f() {
        Ok(()) => reply.ok(),
        Err(e) => reply.error(errno(e)),
    }
}

pub(super) fn reply_entry(
    reply: ReplyEntry,
    ttl: Option<&Duration>,
    f: impl FnOnce() -> Result<FileAttr, Error>,
) {
    match f() {
        Ok(attr) => reply.entry(ttl.unwrap_or_else(|| attr_ttl(&attr)), &attr, Generation(0)),
        Err(e) => reply.error(errno(e)),
    }
}

pub(super) fn reply_attr(
    reply: ReplyAttr,
    ttl: Option<&Duration>,
    f: impl FnOnce() -> Result<FileAttr, Error>,
) {
    match f() {
        Ok(attr) => reply.attr(ttl.unwrap_or_else(|| attr_ttl(&attr)), &attr),
        Err(e) => reply.error(errno(e)),
    }
}

pub(super) fn reply_data(reply: ReplyData, f: impl FnOnce() -> Result<Vec<u8>, Error>) {
    match f() {
        Ok(bytes) => reply.data(&bytes),
        Err(e) => reply.error(errno(e)),
    }
}

pub(super) fn reply_open(
    reply: ReplyOpen,
    flags: FopenFlags,
    f: impl FnOnce() -> Result<FileHandle, Error>,
) {
    match f() {
        Ok(fh) => reply.opened(fh, flags),
        Err(e) => reply.error(errno(e)),
    }
}

pub(super) fn reply_write(reply: ReplyWrite, f: impl FnOnce() -> Result<usize, Error>) {
    match f() {
        Ok(n) => reply.written(n as u32),
        Err(e) => reply.error(errno(e)),
    }
}

pub(super) fn errno(error: Error) -> Errno {
    log::debug!("S3 filesystem operation failed: {error}");
    match error {
        Error::Unsupported => Errno::EOPNOTSUPP,
        Error::NoSpace => Errno::ENOSPC,
        Error::NoMemory => Errno::ENOMEM,
        Error::IsDirectory => Errno::EISDIR,
        Error::Permission => Errno::EPERM,
        Error::Conflict => Errno::EAGAIN,
        Error::LockLost => Errno::from_i32(libc::ESTALE),
        Error::Exists => Errno::EEXIST,
        Error::Missing => Errno::ENOENT,
        Error::ChunkMissing => Errno::EIO,
        Error::NotDirectory => Errno::ENOTDIR,
        Error::Invalid => Errno::EINVAL,
        Error::TooLarge => Errno::EFBIG,
        Error::NotEmpty => Errno::ENOTEMPTY,
        Error::Other(e) => {
            if let Some(code) = e
                .downcast_ref::<std::io::Error>()
                .and_then(|e| e.raw_os_error())
            {
                return Errno::from_i32(code);
            }
            log::error!("S3 filesystem I/O failed: {e}");
            Errno::EIO
        }
    }
}

impl Drop for S3Filesystem {
    fn drop(&mut self) {
        self.shutdown();
        self.writer.abort();
        self.committer.abort();
        self.shutdown.begin(crate::shutdown::Phase::Runtime);
    }
}

pub(super) fn file_type(kind: u8) -> FileType {
    match kind {
        inode::DIRECTORY => FileType::Directory,
        inode::SYMLINK => FileType::Symlink,
        _ => FileType::RegularFile,
    }
}

pub(super) fn allocation_size(body: &inode::InodeBody) -> u64 {
    match &body.content {
        inode::InodeContent::Inline(b) => b.len() as u64,
        inode::InodeContent::Indexed(root) => root.allocated,
        inode::InodeContent::Chunks(c) => c.extents.iter().map(|p| u64::from(p.len)).sum(),
    }
}
