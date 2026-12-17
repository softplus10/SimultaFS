//! Mount-local, bounded close writeback. No on-disk format or recovery journal.
use super::{
    ConflictInfo, Error, FileSession, Result,
    inode_cache::InodeCache,
    resources::{Memory, Resources},
};
use std::{
    collections::{HashMap, VecDeque},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, TryLockError, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{runtime::Handle, sync::Notify, task::JoinSet};

pub type Session = Arc<Mutex<FileSession>>;
type Id = [u8; 16];

#[derive(Clone, Copy, PartialEq, Eq)]
enum RunState {
    Idle,
    Queued,
    Running,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Lifecycle {
    Active,
    Stopping,
    Stopped,
}

struct LatchedError {
    error: Arc<Error>,
    observed: bool,
}

impl LatchedError {
    fn new(error: Error) -> Self {
        Self {
            error: Arc::new(error),
            observed: false,
        }
    }

    fn clone_error(&self) -> Error {
        self.error.clone_preserving_errno("background writeback")
    }
}

struct Entry {
    session: Weak<Mutex<FileSession>>,
    pending: Option<Session>,
    requested: u64,
    finished: u64,
    run: RunState,
    explicit: bool,
    waiters: usize,
    failure: Option<LatchedError>,
    queued_at: tokio::time::Instant,
    submitted_at: tokio::time::Instant,
    _memory: Memory,
}

impl Entry {
    fn is_active_or_referenced(&self) -> bool {
        self.pending.is_some()
            || self.run == RunState::Running
            || self.waiters != 0
            || self.session.strong_count() != 0
    }

    fn conflict(&self) -> Option<&Session> {
        match self.failure.as_ref()?.error.as_ref() {
            Error::Conflict => self.pending.as_ref(),
            _ => None,
        }
    }

    fn can_prune(&self) -> bool {
        self.pending.is_none()
            && self.run == RunState::Idle
            && self.waiters == 0
            && self.session.strong_count() == 0
    }

    fn has_progress_pending(&self) -> bool {
        self.run == RunState::Running || (self.failure.is_none() && self.requested > self.finished)
    }

    fn enqueue_if_idle(&mut self, id: Id, ready: &mut VecDeque<Id>) {
        if self.run == RunState::Idle {
            self.run = RunState::Queued;
            self.queued_at = tokio::time::Instant::now();
            ready.push_back(id);
        }
    }
}

struct State {
    entries: HashMap<Id, Entry>,
    limit: usize,
    lifecycle: Lifecycle,
    fatal: Option<Arc<Error>>,
    ready: VecDeque<Id>,
    delay: Duration,
    batch_files: usize,
    force: bool,
    completed: u64,
}

impl State {
    fn fatal_error(&self) -> Option<Error> {
        self.fatal
            .as_ref()
            .map(|e| e.clone_preserving_errno("background writeback"))
    }
}

pub struct Writeback {
    state: Mutex<State>,
    changed: Notify,
    resources: Arc<Resources>,
    inode_cache: Arc<InodeCache>,
}

struct Waiter {
    queue: Arc<Writeback>,
    id: Id,
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = state.entries.get_mut(&self.id) {
            entry.waiters = entry.waiters.saturating_sub(1);
        }
        Writeback::prune_one(&mut state, self.id);
    }
}

impl Writeback {
    pub(crate) fn batch_policy(&self) -> (Duration, usize) {
        let state = self.state.lock().unwrap();
        (state.delay, state.batch_files)
    }
    pub(crate) fn fail_shutdown(&self, error: Error) {
        self.state.lock().unwrap().fatal = Some(Arc::new(error));
        self.changed.notify_waiters();
    }
    /// Metadata already queued for publication also drains ready close writes.
    pub(crate) fn request_flush(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        if !state.ready.is_empty() {
            state.force = true;
            drop(state);
            self.changed.notify_waiters();
            true
        } else {
            false
        }
    }

    pub fn new(resources: Arc<Resources>, inode_cache: Arc<InodeCache>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                entries: HashMap::new(),
                limit: 65_536,
                lifecycle: Lifecycle::Active,
                fatal: None,
                ready: VecDeque::new(),
                delay: Duration::from_secs(2),
                batch_files: 32,
                force: false,
                completed: 0,
            }),
            changed: Notify::new(),
            resources,
            inode_cache,
        })
    }

    /// Bound close-writeback coalescing. Explicit fsync, shutdown and memory/
    /// spool pressure bypass the delay. Coalescing eligibility is capped at
    /// three windows; network I/O and an occupied worker can take longer.
    pub fn set_batch_policy(&self, delay: Duration, files: usize) -> Result<()> {
        if delay > Duration::from_secs(5) || !(1..=64).contains(&files) {
            return Err(Error::Invalid);
        }
        let mut state = self.state.lock().unwrap();
        state.delay = delay;
        state.batch_files = files;
        drop(state);
        self.changed.notify_waiters();
        Ok(())
    }

    pub fn set_limit(&self, limit: usize) -> Result<()> {
        if limit < 2 {
            return Err(Error::Invalid);
        }
        let mut state = self.state.lock().unwrap();
        Self::prune(&mut state);
        if state.entries.len() > limit {
            return Err(Error::NoMemory);
        }
        state.limit = limit;
        Ok(())
    }

    fn prune(state: &mut State) {
        state.entries.retain(|_, e| e.is_active_or_referenced());
    }

    fn prune_one(state: &mut State, id: Id) {
        if state.entries.get(&id).is_some_and(Entry::can_prune) {
            state.entries.remove(&id);
        }
    }

    /// Pair with dropping the last external session reference. Either this or
    /// worker completion removes clean bookkeeping, regardless of the race.
    pub fn forget_closed(&self, id: Id) {
        Self::prune_one(&mut self.state.lock().unwrap(), id);
    }

    /// Reserve queue bookkeeping before an open can accept writes. Only weak
    /// ownership is needed until a flush/release schedules the inode.
    pub fn track(&self, id: Id, session: &Session) -> Result<Session> {
        let mut state = self.state.lock().unwrap();
        if state.lifecycle != Lifecycle::Active {
            return Err(Error::Other("mount is shutting down".into()));
        }
        Self::prune_one(&mut state, id);
        if let Some(session) = state.entries.get(&id).and_then(|e| e.session.upgrade()) {
            return Ok(session);
        }
        if state.entries.len() >= state.limit {
            Self::prune(&mut state);
            if state.entries.len() >= state.limit {
                return Err(Error::NoMemory);
            }
        }
        let memory = match self.resources.memory(1024) {
            Err(Error::NoMemory) => {
                Self::prune(&mut state);
                self.resources.memory(1024)?
            }
            other => other?,
        };
        state.entries.insert(
            id,
            Entry {
                session: Arc::downgrade(session),
                pending: None,
                requested: 0,
                finished: 0,
                run: RunState::Idle,
                explicit: false,
                waiters: 0,
                failure: None,
                queued_at: tokio::time::Instant::now(),
                submitted_at: tokio::time::Instant::now(),
                _memory: memory,
            },
        );
        Ok(session.clone())
    }

    /// Does not acquire the inode mutex or wait for network I/O. Known failures
    /// stay latched; another close must not silently retry a failed generation.
    pub fn submit(&self, id: Id, session: &Session) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if let Some(error) = state.fatal_error() {
            return Err(error);
        }
        if state.lifecycle != Lifecycle::Active {
            return Err(Error::Other("mount is shutting down".into()));
        }
        let State { entries, ready, .. } = &mut *state;
        let entry = entries.get_mut(&id).ok_or(Error::Missing)?;
        entry.pending = Some(session.clone());
        entry.submitted_at = tokio::time::Instant::now();
        if let Some(failure) = &entry.failure {
            return Err(failure.clone_error());
        }
        entry.requested = entry.requested.checked_add(1).ok_or(Error::TooLarge)?;
        entry.enqueue_if_idle(id, ready);
        drop(state);
        self.changed.notify_waiters();
        Ok(())
    }

    pub async fn sync(self: &Arc<Self>, id: Id) -> Result<()> {
        let target = {
            let mut state = self.state.lock().unwrap();
            if state.lifecycle != Lifecycle::Active {
                return Err(Error::Other("mount is shutting down".into()));
            }
            if let Some(error) = state.fatal_error() {
                return Err(error);
            }
            let State { entries, ready, .. } = &mut *state;
            let entry = entries.get_mut(&id).ok_or(Error::Missing)?;
            if let Some(failure) = &mut entry.failure
                && !failure.observed
            {
                failure.observed = true;
                return Err(failure.clone_error());
            }
            entry.failure = None;
            entry.pending = Some(entry.session.upgrade().ok_or(Error::Missing)?);
            entry.requested = entry.requested.checked_add(1).ok_or(Error::TooLarge)?;
            entry.explicit = true;
            entry.waiters += 1;
            let target = entry.requested;
            entry.enqueue_if_idle(id, ready);
            target
        };
        let _waiter = Waiter {
            queue: self.clone(),
            id,
        };
        self.changed.notify_waiters();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap();
                if let Some(error) = state.fatal_error() {
                    return Err(error);
                }
                let entry = state.entries.get_mut(&id).ok_or(Error::Missing)?;
                if let Some(failure) = &mut entry.failure {
                    failure.observed = true;
                    return Err(failure.clone_error());
                }
                if entry.finished >= target {
                    return Ok(());
                }
            }
            changed.await;
        }
    }

    /// Snapshot IDs only. Never wait for an inode lock or disk/network I/O
    /// while holding the queue mutex.
    pub fn conflicts(&self) -> Vec<Id> {
        let mut ids: Vec<_> = self
            .state
            .lock()
            .unwrap()
            .entries
            .iter()
            .filter_map(|(&id, entry)| entry.conflict().map(|_| id))
            .collect();
        ids.sort_unstable();
        ids
    }

    fn with_conflict<T>(
        &self,
        id: Id,
        action: impl FnOnce(&FileSession) -> Result<T>,
    ) -> Result<T> {
        let lookup = || {
            self.state
                .lock()
                .unwrap()
                .entries
                .get(&id)
                .and_then(Entry::conflict)
                .cloned()
                .ok_or(Error::Missing)
        };
        let session = lookup()?;
        let guard = session
            .lock()
            .map_err(|_| Error::Other("inode state poisoned".into()))?;
        // An explicit retry may have cleared the failure while we waited.
        if !Arc::ptr_eq(&session, &lookup()?) || !guard.is_dirty() {
            return Err(Error::Missing);
        }
        action(&guard)
    }

    pub fn conflict_info(&self, id: Id) -> Result<ConflictInfo> {
        self.with_conflict(id, |session| Ok(session.conflict_info()))
    }

    /// Called from a blocking control thread or after shutdown has drained.
    pub fn export_conflict(&self, runtime: &Handle, id: Id, dir: &Path) -> Result<PathBuf> {
        self.with_conflict(id, |session| session.export_conflict(runtime, dir))
    }

    /// Mount-wide explicit barrier, including closed inodes retained by errors.
    pub async fn sync_all(self: &Arc<Self>) -> Result<()> {
        let sessions: Vec<_> = self
            .state
            .lock()
            .unwrap()
            .entries
            .iter()
            .filter_map(|(id, entry)| entry.session.upgrade().map(|session| (*id, session)))
            .collect();
        let mut first = None;
        for (id, _session) in sessions {
            if let Err(error) = self.sync(id).await {
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// Used only after a resource reservation rejected a write before accepting
    /// bytes. Callers release their inode mutex before waiting on other work.
    pub async fn wait_for_progress(&self) -> bool {
        let before = {
            let mut state = self.state.lock().unwrap();
            if state.fatal.is_some()
                || state.lifecycle == Lifecycle::Stopped
                || !state.entries.values().any(Entry::has_progress_pending)
            {
                return false;
            }
            state.force = true;
            state.completed
        };
        self.changed.notify_waiters();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.state.lock().unwrap();
                if state.completed != before {
                    return true;
                }
                if state.fatal.is_some() || state.lifecycle == Lifecycle::Stopped {
                    return false;
                }
            }
            changed.await;
        }
    }

    /// Stop admission and drain queued work. Failed entries are reported without
    /// automatic retry. The mount process can inspect shutdown_result afterward.
    pub async fn shutdown(&self) -> Result<()> {
        {
            let mut state = self.state.lock().unwrap();
            if state.lifecycle == Lifecycle::Active {
                state.lifecycle = Lifecycle::Stopping;
                let State { entries, ready, .. } = &mut *state;
                for (&id, entry) in entries.iter_mut() {
                    if entry.failure.is_none()
                        && let Some(session) = entry.session.upgrade()
                    {
                        entry.pending = Some(session);
                        entry.requested = entry.requested.checked_add(1).ok_or(Error::TooLarge)?;
                        entry.enqueue_if_idle(id, ready);
                    }
                }
            }
        }
        self.changed.notify_waiters();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.state.lock().unwrap().lifecycle == Lifecycle::Stopped {
                return self.shutdown_result();
            }
            changed.await;
        }
    }

    pub fn shutdown_result(&self) -> Result<()> {
        let state = self.state.lock().unwrap();
        if state.lifecycle != Lifecycle::Stopped {
            return Err(Error::Other("writeback was not drained".into()));
        }
        if let Some(error) = state.fatal_error() {
            return Err(error);
        }
        if let Some(failure) = state.entries.values().find_map(|e| e.failure.as_ref()) {
            return Err(failure.clone_error());
        }
        Ok(())
    }

    /// One coordinator and bounded blocking jobs. Busy and large inodes never
    /// hold a whole small-file batch hostage; each inode has at most one worker.
    pub async fn run(self: Arc<Self>, runtime: Handle, parallelism: usize) {
        let mut jobs = JoinSet::new();
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let mut deadline = None;
            while jobs.len() < parallelism.max(1) {
                let next = {
                    let mut state = self.state.lock().unwrap();
                    let now = tokio::time::Instant::now();
                    let due = state
                        .ready
                        .iter()
                        .filter_map(|id| state.entries.get(id))
                        .map(|e| (e.submitted_at + state.delay).min(e.queued_at + state.delay * 3))
                        .min();
                    let urgent = state.force
                        || state.lifecycle == Lifecycle::Stopping
                        || state
                            .ready
                            .iter()
                            .any(|id| state.entries.get(id).is_some_and(|e| e.explicit));
                    if !urgent && due.is_some_and(|due| due > now) {
                        deadline = due;
                        vec![]
                    } else {
                        let mut selected = Vec::new();
                        for _ in 0..state.batch_files {
                            let Some(id) = state.ready.pop_front() else {
                                break;
                            };
                            let Some(e) = state.entries.get_mut(&id) else {
                                continue;
                            };
                            let Some(session) = e.pending.clone() else {
                                continue;
                            };
                            e.run = RunState::Running;
                            selected.push(Job {
                                id,
                                target: e.requested,
                                explicit: std::mem::take(&mut e.explicit),
                                session,
                                requeued: AtomicBool::new(false),
                            });
                        }
                        if !selected.is_empty() {
                            state.force = false;
                        }
                        selected
                    }
                };
                if next.is_empty() {
                    break;
                }
                let runtime = runtime.clone();
                let inode_cache = self.inode_cache.clone();
                let coordinator = self.clone();
                jobs.spawn_blocking(move || {
                    let results = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        execute_batch(&next, &runtime, &inode_cache, &coordinator)
                    }))
                    .unwrap_or_else(|_| {
                        (0..next.len())
                            .map(|_| Some(Err(Error::Other("writeback worker panicked".into()))))
                            .collect()
                    });
                    next.into_iter().zip(results).collect::<Vec<_>>()
                });
            }
            {
                let mut state = self.state.lock().unwrap();
                if state.lifecycle == Lifecycle::Stopping
                    && jobs.is_empty()
                    && state.ready.is_empty()
                {
                    state.lifecycle = Lifecycle::Stopped;
                    drop(state);
                    self.changed.notify_waiters();
                    return;
                }
            }
            tokio::select! {
                _ = changed => {},
                _ = tokio::time::sleep_until(deadline.unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(86400))), if deadline.is_some() => {},
                result = jobs.join_next(), if !jobs.is_empty() => {
                    let mut state = self.state.lock().unwrap();
                    match result {
                        Some(Ok(results)) => {
                            for (job, result) in results {
                                if job.requeued.load(Ordering::Relaxed) {
                                    let id = job.id;
                                    drop(job);
                                    Self::prune_one(&mut state, id);
                                    continue;
                                }
                                if result.is_some() { state.completed = state.completed.wrapping_add(1); }
                                let State { entries, ready, .. } = &mut *state;
                                if let Some(entry) = entries.get_mut(&job.id) {
                                    entry.run = RunState::Idle;
                                    if let Some(result) = result {
                                        entry.finished = job.target;
                                        if let Err(error) = result {
                                            log::error!("background inode commit failed ({:02x?}): {error:?}", job.id);
                                            entry.failure = Some(LatchedError::new(error));
                                        } else if entry.finished >= entry.requested {
                                            entry.pending = None;
                                        } else { entry.enqueue_if_idle(job.id, ready); }
                                    } else {
                                        entry.explicit |= job.explicit;
                                        entry.enqueue_if_idle(job.id, ready);
                                    }
                                }
                                let id = job.id;
                                drop(job);
                                Self::prune_one(&mut state, id);
                            }
                        },
                        _ => {
                            state.fatal = Some(Arc::new(Error::Other("writeback coordinator lost a worker".into())));
                            state.lifecycle = Lifecycle::Stopped;
                            drop(state);
                            self.changed.notify_waiters();
                            return;
                        }
                    }
                    drop(state);
                    self.changed.notify_waiters();
                }
            }
        }
    }
}

struct Job {
    id: Id,
    target: u64,
    explicit: bool,
    session: Session,
    requeued: AtomicBool,
}

fn execute_batch(
    jobs: &[Job],
    runtime: &Handle,
    cache: &InodeCache,
    queue: &Writeback,
) -> Vec<Option<Result<()>>> {
    let mut results: Vec<Option<Result<()>>> = (0..jobs.len()).map(|_| None).collect();
    let mut small = Vec::new();
    let mut large = None;
    for (i, job) in jobs.iter().enumerate() {
        match job.session.try_lock() {
            Ok(guard) if guard.batchable() => small.push((i, guard)),
            Ok(guard) => {
                if large.is_none() {
                    large = Some((i, guard));
                }
            }
            Err(TryLockError::WouldBlock) => {}
            Err(TryLockError::Poisoned(_)) => {
                results[i] = Some(Err(Error::Other("inode state poisoned".into())))
            }
        }
    }
    let fallback = if small.is_empty() {
        large
            .as_ref()
            .map(|(i, _)| *i)
            .or_else(|| results.iter().position(Option::is_none))
    } else {
        None
    };
    // Release reservations before any network wait or blocking mutex acquire.
    // Other workers can then service an explicit barrier on these inodes.
    {
        let mut state = queue.state.lock().unwrap();
        let State { entries, ready, .. } = &mut *state;
        for (i, job) in jobs.iter().enumerate() {
            if results[i].is_none()
                && !small.iter().any(|(selected, _)| *selected == i)
                && fallback != Some(i)
            {
                if let Some(entry) = entries.get_mut(&job.id) {
                    entry.run = RunState::Idle;
                    entry.explicit |= job.explicit;
                    entry.enqueue_if_idle(job.id, ready);
                }
                job.requeued.store(true, Ordering::Relaxed);
            }
        }
    }
    queue.changed.notify_waiters();
    if !small.is_empty() {
        drop(large);
        let explicit: Vec<_> = small.iter().map(|(i, _)| jobs[*i].explicit).collect();
        let mut working: Vec<_> = small.iter_mut().map(|(_, guard)| &mut **guard).collect();
        let completed = runtime.block_on(FileSession::commit_small_batch(&mut working, &explicit));
        for ((i, guard), result) in small.iter().zip(completed) {
            if result.is_ok() {
                cache.published(&guard.base);
            }
            results[*i] = Some(result);
        }
    } else {
        let next = large.or_else(|| fallback.map(|i| (i, jobs[i].session.lock().unwrap())));
        if let Some((i, mut working)) = next {
            let result = runtime.block_on(async {
                if jobs[i].explicit {
                    working.commit().await
                } else {
                    working.commit_background().await
                }
            });
            if result.is_ok() {
                cache.published(&working.base);
            }
            results[i] = Some(result);
        }
    }
    results
}
