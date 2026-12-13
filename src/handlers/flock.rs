//! FUSE flock dispatch and mount lease renewal.
use super::state::{S3Filesystem, Session, errno};
use fuser::{Errno, FileHandle, ReplyEmpty, RequestId};
use simultafs::volume::{
    Error,
    commit_queue::CommitQueue,
    flock::{Grant, HEARTBEAT_INTERVAL, LockMode, LockSession},
    writeback::Writeback,
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

pub(super) type HandleLock = Arc<tokio::sync::Mutex<Option<Grant>>>;

pub(super) struct Flock {
    pub lease: LockSession,
    active: AtomicBool,
    stopping: AtomicBool,
    pending: Mutex<HashMap<RequestId, Arc<AtomicBool>>>,
    changed: Notify,
}

impl Flock {
    pub fn new(lease: LockSession) -> Self {
        Self {
            lease,
            active: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            pending: Mutex::default(),
            changed: Notify::new(),
        }
    }

    pub async fn heartbeat(&self) {
        let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            if self.active.load(Ordering::Acquire)
                && let Err(error) = self.lease.heartbeat().await
            {
                log::warn!("flock lease renewal failed: {error}");
                if matches!(error, Error::LockLost) {
                    break;
                }
            }
        }
    }

    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }

    pub async fn release_session(&self) {
        if self.active.swap(false, Ordering::AcqRel)
            && let Err(error) = self.lease.close().await
        {
            log::warn!("flock lease cleanup deferred to expiry: {error}");
        }
    }

    pub fn interrupt(&self, request: RequestId) -> bool {
        let pending = self.pending.lock().unwrap();
        let Some(cancelled) = pending.get(&request) else {
            return false;
        };
        cancelled.store(true, Ordering::Release);
        self.changed.notify_waiters();
        true
    }

    async fn drain(
        &self,
        writeback: &Arc<Writeback>,
        commits: &CommitQueue,
        inode: [u8; 16],
    ) -> Result<(), Error> {
        writeback.sync(inode).await?;
        commits.barrier().await?;
        self.lease.check_file_usable(inode)
    }

    pub async fn close(
        &self,
        lock: &HandleLock,
        writeback: &Arc<Writeback>,
        commits: &CommitQueue,
        inode: [u8; 16],
    ) {
        let mut held = lock.lock().await;
        if let Some(grant) = held.take() {
            if let Err(error) = self.drain(writeback, commits, inode).await {
                log::error!("flock final release could not publish pending writes: {error}");
            }
            if let Err(error) = self.lease.release(grant).await {
                log::warn!("flock final release failed: {error}");
            }
            self.changed.notify_waiters();
        }
    }

    async fn request(
        &self,
        request: LockRequest,
        writeback: &Arc<Writeback>,
        commits: &CommitQueue,
    ) -> Result<(), Errno> {
        loop {
            if request.cancelled.load(Ordering::Acquire) || self.stopping.load(Ordering::Acquire) {
                return Err(Errno::EINTR);
            }
            // A blocked request must leave both the handle and FUSE worker free.
            let mut held = request.lock.lock().await;
            if let Some(grant) = *held {
                if request.mode == Some(grant.mode) {
                    self.lease.validate(grant).await.map_err(errno)?;
                    return Ok(());
                }
                self.drain(writeback, commits, request.inode)
                    .await
                    .map_err(errno)?;
                self.lease.release(grant).await.map_err(errno)?;
                *held = None;
                self.changed.notify_waiters();
            }
            let Some(mode) = request.mode else {
                return Ok(());
            };
            match self.lease.try_acquire(request.inode, mode).await {
                Ok(Some(grant)) => {
                    self.active.store(true, Ordering::Release);
                    let refreshed = tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current()
                            .block_on(request.session.lock().unwrap().refresh_after_flock())
                    });
                    if let Err(error) = refreshed {
                        if let Err(release) = self.lease.release(grant).await {
                            log::warn!(
                                "flock failed to release after read refresh failed: {release}"
                            );
                        }
                        self.changed.notify_waiters();
                        return Err(errno(error));
                    }
                    *held = Some(grant);
                    return Ok(());
                }
                Ok(None) | Err(Error::Conflict) => {}
                Err(error) => return Err(errno(error)),
            }
            if !request.wait {
                return Err(Errno::EAGAIN);
            }
            drop(held);
            tokio::select! {
                _ = self.changed.notified() => {},
                _ = tokio::time::sleep(Duration::from_millis(200)) => {},
            }
        }
    }
}

struct LockRequest {
    lock: HandleLock,
    session: Session,
    inode: [u8; 16],
    mode: Option<LockMode>,
    wait: bool,
    cancelled: Arc<AtomicBool>,
}

impl S3Filesystem {
    pub(super) fn handle_flock(
        &self,
        request: RequestId,
        fh: FileHandle,
        typ: i32,
        wait: bool,
        reply: ReplyEmpty,
    ) {
        let mode = match typ {
            libc::F_RDLCK => Some(LockMode::Shared),
            libc::F_WRLCK => Some(LockMode::Exclusive),
            libc::F_UNLCK => None,
            _ => return reply.error(Errno::EINVAL),
        };
        let (inode, session, lock) = match self.lock_handle(fh) {
            Ok(handle) => handle,
            Err(error) => return reply.error(errno(error)),
        };
        let cancelled = Arc::new(AtomicBool::new(false));
        let flock = self.flock.clone();
        flock
            .pending
            .lock()
            .unwrap()
            .insert(request, cancelled.clone());
        let writeback = self.writeback.clone();
        let commits = self.commits.clone();
        self.runtime.spawn(async move {
            let result = flock
                .request(
                    LockRequest {
                        lock,
                        session,
                        inode,
                        mode,
                        wait,
                        cancelled,
                    },
                    &writeback,
                    &commits,
                )
                .await;
            flock.pending.lock().unwrap().remove(&request);
            match result {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(error),
            }
        });
    }
}
