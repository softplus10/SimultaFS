//! FUSE flock dispatch and mount lease renewal.
use super::state::{S3Filesystem, Session, errno};
use fuser::{Errno, FileHandle, ReplyEmpty, RequestId};
use simultafs::volume::{
    Error, Volume,
    commit_queue::CommitQueue,
    flock::{Grant, HEARTBEAT_INTERVAL, LockMode, LockSession},
    writeback::Writeback,
};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

pub(super) type HandleLock = Arc<tokio::sync::Mutex<Option<Grant>>>;

#[derive(Default)]
struct Interrupts {
    pending: HashMap<RequestId, Arc<AtomicBool>>,
    early: VecDeque<RequestId>,
}

impl Interrupts {
    fn register(&mut self, request: RequestId) -> Arc<AtomicBool> {
        let early = self
            .early
            .iter()
            .position(|id| *id == request)
            .and_then(|index| self.early.remove(index))
            .is_some();
        let cancelled = Arc::new(AtomicBool::new(early));
        self.pending.insert(request, cancelled.clone());
        cancelled
    }

    fn interrupt(&mut self, request: RequestId) -> bool {
        if let Some(cancelled) = self.pending.get(&request) {
            cancelled.store(true, Ordering::Release);
            return true;
        }
        // The opcode is unavailable when the interrupt arrives first.
        // Bound the backlog for interrupts of ordinary and completed requests.
        const MAX_EARLY: usize = 1024;
        if !self.early.contains(&request) {
            if self.early.len() == MAX_EARLY {
                self.early.pop_front();
            }
            self.early.push_back(request);
        }
        false
    }
}

struct MountLease {
    session: Arc<LockSession>,
    grants: usize,
}

pub(super) struct Flock {
    volume: Arc<Volume>,
    lease: tokio::sync::Mutex<Option<MountLease>>,
    stopping: AtomicBool,
    interrupts: Mutex<Interrupts>,
    changed: Notify,
}

impl Flock {
    pub fn new(volume: Arc<Volume>) -> Self {
        Self {
            volume,
            lease: tokio::sync::Mutex::default(),
            stopping: AtomicBool::new(false),
            interrupts: Mutex::default(),
            changed: Notify::new(),
        }
    }

    pub async fn heartbeat(&self) {
        let mut interval = tokio::time::interval(HEARTBEAT_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let session = self
                .lease
                .lock()
                .await
                .as_ref()
                .map(|lease| lease.session.clone());
            if let Some(session) = session
                && let Err(error) = session.heartbeat().await
                && !matches!(error, Error::LockLost)
            {
                log::warn!("flock lease renewal failed: {error}");
            }
        }
    }

    pub fn stop(&self) {
        self.stopping.store(true, Ordering::Release);
        self.changed.notify_waiters();
    }

    pub async fn release_session(&self) {
        let lease = self.lease.lock().await.take();
        if let Some(lease) = lease
            && let Err(error) = lease.session.close().await
        {
            log::warn!("flock lease cleanup deferred to expiry: {error}");
        }
    }

    pub fn interrupt(&self, request: RequestId) {
        if self.interrupts.lock().unwrap().interrupt(request) {
            self.changed.notify_waiters();
        }
    }

    async fn acquire(&self, inode: [u8; 16], mode: LockMode) -> Result<Option<Grant>, Error> {
        let mut mount = self.lease.lock().await;
        if self.stopping.load(Ordering::Acquire) {
            return Err(std::io::Error::from_raw_os_error(libc::EINTR).into());
        }
        if let Some(lease) = mount.as_mut() {
            let grant = lease.session.try_acquire(inode, mode).await?;
            lease.grants += usize::from(grant.is_some());
            return Ok(grant);
        }
        let session = Arc::new(LockSession::new(self.volume.clone())?);
        let grant = session.try_acquire(inode, mode).await?;
        if grant.is_some() {
            *mount = Some(MountLease { session, grants: 1 });
        }
        Ok(grant)
    }

    async fn validate(&self, grant: Grant) -> Result<(), Error> {
        let session = self
            .lease
            .lock()
            .await
            .as_ref()
            .map(|lease| lease.session.clone())
            .ok_or(Error::LockLost)?;
        session.validate(grant).await
    }

    async fn release(&self, grant: Grant, final_close: bool) -> Result<(), Error> {
        let mut mount = self.lease.lock().await;
        let lease = mount.as_mut().ok_or(Error::LockLost)?;
        if lease.grants == 1 {
            // Revoking the only remaining lease invalidates the last grant.
            // The next acquisition prunes its inode row in the normal CAS.
            let result = lease.session.close().await;
            if result.is_ok() || final_close {
                *mount = None;
            }
            return result;
        }
        let result = lease.session.release(grant).await;
        if result.is_ok() || final_close {
            lease.grants -= 1;
        }
        result
    }

    async fn drain(
        &self,
        writeback: &Arc<Writeback>,
        commits: &CommitQueue,
        inode: [u8; 16],
    ) -> Result<(), Error> {
        writeback.sync(inode).await?;
        commits.barrier().await?;
        self.volume.check_file_usable(inode)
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
            if let Err(error) = self.release(grant, true).await {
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
                    self.validate(grant).await.map_err(errno)?;
                    return Ok(());
                }
                self.drain(writeback, commits, request.inode)
                    .await
                    .map_err(errno)?;
                self.release(grant, false).await.map_err(errno)?;
                *held = None;
                self.changed.notify_waiters();
            }
            let Some(mode) = request.mode else {
                return Ok(());
            };
            match self.acquire(request.inode, mode).await {
                Ok(Some(grant)) => {
                    let refreshed = tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current()
                            .block_on(request.session.lock().unwrap().refresh_after_flock())
                    });
                    if let Err(error) = refreshed {
                        if let Err(release) = self.release(grant, true).await {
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
        let flock = self.flock.clone();
        let cancelled = flock.interrupts.lock().unwrap().register(request);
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
            flock.interrupts.lock().unwrap().pending.remove(&request);
            match result {
                Ok(()) => reply.ok(),
                Err(error) => reply.error(error),
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{Interrupts, RequestId};
    use std::sync::atomic::Ordering;

    #[test]
    fn flock_interrupt_handles_arrival_before_or_after_registration() {
        let mut interrupts = Interrupts::default();
        assert!(!interrupts.interrupt(RequestId(1)));
        assert!(interrupts.register(RequestId(1)).load(Ordering::Acquire));
        assert!(interrupts.early.is_empty());

        let pending = interrupts.register(RequestId(2));
        assert!(!pending.load(Ordering::Acquire));
        assert!(interrupts.interrupt(RequestId(2)));
        assert!(pending.load(Ordering::Acquire));

        for id in 3..1100 {
            assert!(!interrupts.interrupt(RequestId(id)));
        }
        assert_eq!(interrupts.early.len(), 1024);
        assert!(!interrupts.register(RequestId(3)).load(Ordering::Acquire));
    }
}
