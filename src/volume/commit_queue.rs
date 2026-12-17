//! One publication lane. Default replies follow root CAS; opt-in durable local
//! records acknowledge their WAL commit and publish through the same lane.
use super::*;
use crate::format::metadata::Metadata;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Weak,
};
use tokio::sync::{Notify, oneshot};

type Id = [u8; 16];
/// Admission bound. Full queues make callers wait for space instead of failing:
/// a rejected background publication would otherwise latch a writeback error.
const PENDING_LIMIT: usize = 256;
#[derive(Clone)]
pub(crate) enum Mutation {
    Create {
        parent: Id,
        name: String,
        kind: u8,
        metadata: Metadata,
        inherit: Option<u16>,
    },
    Symlink {
        parent: Id,
        name: String,
        target: Vec<u8>,
        metadata: Metadata,
    },
    Link {
        id: Id,
        parent: Id,
        name: String,
    },
    Unlink {
        parent: Id,
        name: String,
    },
    Rmdir {
        parent: Id,
        name: String,
    },
    Rename {
        parent: Id,
        name: String,
        new_parent: Id,
        new_name: String,
        no_replace: bool,
    },
    Metadata {
        id: Id,
        update: MetadataUpdate,
        actor: (u32, u32),
    },
    UserXattr {
        id: Id,
        name: Vec<u8>,
        edit: super::xattrs::XattrEdit,
        changed: crate::format::metadata::Timestamp,
    },
    /// Built by `Volume::prepare_publish`; its revisions are already uploaded.
    Publish(Box<PreparedPublish>),
    Local(Arc<super::local_namespace::Record>),
    Barrier,
}
#[derive(Clone)]
pub(crate) struct PreparedPublish {
    pub(super) fence: Option<super::flock::WriteFence>,
    pub(super) loaded: Loaded,
    pub(super) writes: Vec<crate::storage::namespace::PreparedWrite>,
    pub(super) before: std::collections::BTreeMap<[u8; 16], crate::format::gc::PackStamp>,
    pub(super) after: std::collections::BTreeMap<[u8; 16], crate::format::gc::PackStamp>,
    pub(super) release: Option<crate::format::namespace::Reference>,
}
pub(crate) enum Reply {
    Loaded(Box<Loaded>),
    Entry(Entry),
    Done,
}
impl Reply {
    fn inode(loaded: Loaded) -> Self {
        Self::Loaded(Box::new(loaded))
    }
    pub(crate) fn loaded(self) -> Result<Loaded> {
        if let Self::Loaded(v) = self {
            Ok(*v)
        } else {
            Err(Error::Invalid)
        }
    }
    pub(crate) fn entry(self) -> Result<Entry> {
        if let Self::Entry(v) = self {
            Ok(v)
        } else {
            Err(Error::Invalid)
        }
    }
    pub(crate) fn done(self) -> Result<()> {
        if matches!(self, Self::Done) {
            Ok(())
        } else {
            Err(Error::Invalid)
        }
    }
}
struct Ticket {
    operation: Mutation,
    sender: oneshot::Sender<Result<Reply>>,
    baseline: Option<(Loaded, Metadata)>,
    failure: Option<Error>,
    flush_pending: bool,
}
#[derive(Default)]
struct State {
    pending: VecDeque<Ticket>,
    closing: bool,
    stopped: bool,
    local_queued_at: Option<tokio::time::Instant>,
}
pub struct CommitQueue {
    volume: Weak<Volume>,
    state: Mutex<State>,
    changed: Notify,
    /// Signalled when pending tickets leave the queue or admission closes.
    space: Notify,
    writeback: Mutex<Weak<writeback::Writeback>>,
}
impl Volume {
    pub(crate) fn commit_queue(&self) -> Option<Arc<CommitQueue>> {
        if self.store.is_transaction_view() {
            None
        } else {
            self.commits.lock().unwrap().clone()
        }
    }
    pub fn enable_commit_queue(self: &Arc<Self>) -> Result<Arc<CommitQueue>> {
        let mut slot = self.commits.lock().unwrap();
        if slot
            .as_ref()
            .is_some_and(|q| !q.state.lock().unwrap().stopped)
        {
            return Err(Error::Invalid);
        }
        let queue = Arc::new(CommitQueue {
            volume: Arc::downgrade(self),
            state: Mutex::new(State::default()),
            changed: Notify::new(),
            space: Notify::new(),
            writeback: Mutex::new(Weak::new()),
        });
        if let Some(local) = self.local_namespace() {
            for record in local.pending() {
                let (sender, _) = oneshot::channel();
                let mut state = queue.state.lock().unwrap();
                state
                    .local_queued_at
                    .get_or_insert_with(tokio::time::Instant::now);
                state.pending.push_back(Ticket {
                    operation: Mutation::Local(record),
                    sender,
                    baseline: None,
                    failure: None,
                    flush_pending: false,
                });
            }
        }
        *slot = Some(queue.clone());
        Ok(queue)
    }
}
impl CommitQueue {
    pub fn attach_writeback(&self, writeback: &Arc<writeback::Writeback>) {
        *self.writeback.lock().unwrap() = Arc::downgrade(writeback);
    }
    /// Waits while the queue is full. The worker never waits for enqueuers, so
    /// admission always makes progress; closing wakes waiters with an error.
    pub(crate) async fn enqueue(
        &self,
        operation: Mutation,
    ) -> Result<oneshot::Receiver<Result<Reply>>> {
        let (sender, receiver) = oneshot::channel();
        if let Some(volume) = self.volume.upgrade()
            && let Some(local) = volume.local_namespace()
            && !matches!(operation, Mutation::Barrier)
        {
            loop {
                let changed = local.busy_changed.notified();
                if let Mutation::Publish(p) = &operation
                    && p.loaded.body.size()? > super::persistent_writeback::SMALL_FILE_LIMIT as u64
                {
                    let _admission = local.admission.lock().await;
                    if self.state.lock().unwrap().closing {
                        return Err(Error::Other("commit queue stopped".into()));
                    }
                    if local.busy([p.loaded.body.id]) {
                        drop(_admission);
                        changed.await;
                        continue;
                    }
                    local.begin_direct(p.loaded.body.id);
                    self.state.lock().unwrap().pending.push_back(Ticket {
                        operation,
                        sender,
                        baseline: None,
                        failure: None,
                        flush_pending: false,
                    });
                    self.changed.notify_one();
                    return Ok(receiver);
                }
                let (version, prepared) = local.prepare(&volume, operation.clone()).await;
                let _admission = local.admission.lock().await;
                if self.state.lock().unwrap().closing {
                    return Err(Error::Other("commit queue stopped".into()));
                }
                if !local.version_matches(version) {
                    continue;
                }
                let prepared = prepared?;
                if local.prepared_busy(&prepared) {
                    drop(_admission);
                    changed.await;
                    continue;
                }
                let (reply, record) = local.admit(prepared).await?;
                let (dummy, _) = oneshot::channel();
                let mut state = self.state.lock().unwrap();
                state
                    .local_queued_at
                    .get_or_insert_with(tokio::time::Instant::now);
                state.pending.push_back(Ticket {
                    operation: Mutation::Local(record),
                    sender: dummy,
                    baseline: None,
                    failure: None,
                    flush_pending: false,
                });
                drop(state);
                let _ = sender.send(Ok(reply));
                self.changed.notify_one();
                return Ok(receiver);
            }
        }
        let metadata = !matches!(operation, Mutation::Publish(_) | Mutation::Barrier);
        // A new name does not depend on another file's pending data. With a
        // durable local queue, let those closes reach the normal pack batch
        // deadline instead of forcing one tiny pack at every sequential CREATE.
        let independent_create = matches!(
            operation,
            Mutation::Create { .. } | Mutation::Symlink { .. }
        ) && self
            .volume
            .upgrade()
            .is_some_and(|v| v.persistent_writeback_enabled());
        let flush_pending = metadata
            && !independent_create
            && self
                .writeback
                .lock()
                .unwrap()
                .upgrade()
                .is_some_and(|w| w.request_flush());
        let mut ticket = Some(Ticket {
            operation,
            sender,
            baseline: None,
            failure: None,
            flush_pending,
        });
        loop {
            let space = self.space.notified();
            tokio::pin!(space);
            space.as_mut().enable();
            {
                let mut state = self.state.lock().unwrap();
                if state.closing {
                    return Err(Error::Other("commit queue stopped".into()));
                }
                if state.pending.len() < PENDING_LIMIT {
                    state.pending.push_back(ticket.take().unwrap());
                    break;
                }
            }
            space.await;
        }
        self.changed.notify_one();
        Ok(receiver)
    }
    pub(crate) async fn submit(&self, operation: Mutation) -> Result<Reply> {
        Self::receive(self.enqueue(operation).await?).await
    }
    pub(crate) async fn receive(receiver: oneshot::Receiver<Result<Reply>>) -> Result<Reply> {
        receiver
            .await
            .map_err(|_| Error::Other("commit worker stopped before acknowledgement".into()))?
    }
    pub async fn barrier(&self) -> Result<()> {
        self.submit(Mutation::Barrier).await?.done()
    }
    pub(super) fn is_stopped(&self) -> bool {
        self.state.lock().unwrap().stopped
    }
    pub async fn shutdown(&self) {
        {
            let volume = self.volume.upgrade();
            let local = volume.as_ref().and_then(|v| v.local_namespace());
            let _admission = match &local {
                Some(l) => Some(l.admission.lock().await),
                None => None,
            };
            self.state.lock().unwrap().closing = true;
        }
        self.changed.notify_one();
        self.space.notify_waiters();
        loop {
            let notified = self.changed.notified();
            if self.state.lock().unwrap().stopped {
                return;
            }
            notified.await;
        }
    }
    pub async fn run(self: Arc<Self>) {
        loop {
            let notified = self.changed.notified();
            if self
                .volume
                .upgrade()
                .is_some_and(|v| v.local_namespace().is_some())
            {
                let delay = self
                    .writeback
                    .lock()
                    .unwrap()
                    .upgrade()
                    .map(|w| w.batch_policy().0)
                    .unwrap_or(std::time::Duration::from_secs(2));
                let deadline = {
                    let state = self.state.lock().unwrap();
                    if !state.closing
                        && state.pending.len() < 32
                        && state
                            .pending
                            .iter()
                            .all(|t| matches!(t.operation, Mutation::Local(_)))
                    {
                        state.local_queued_at.map(|at| at + delay)
                    } else {
                        None
                    }
                };
                if let Some(deadline) = deadline
                    && deadline > tokio::time::Instant::now()
                {
                    let _ = tokio::time::timeout_at(deadline, self.changed.notified()).await;
                    continue;
                }
            }
            let mut batch = {
                let mut state = self.state.lock().unwrap();
                if state.pending.is_empty() && state.closing {
                    state.stopped = true;
                    self.changed.notify_waiters();
                    return;
                }
                let count = state.pending.len().min(32);
                if count == state.pending.len() {
                    state.local_queued_at = None;
                }
                state.pending.drain(..count).collect::<Vec<_>>()
            };
            if !batch.is_empty() {
                self.space.notify_waiters();
            }
            if batch.is_empty() {
                notified.await;
                continue;
            }
            let result = match self.volume.upgrade() {
                Some(volume) => self.commit(&volume, &mut batch).await,
                None => Err(Error::Other("volume dropped".into())),
            };
            match result {
                Ok(results) => {
                    if let Some(volume) = self.volume.upgrade()
                        && let Some(local) = volume.local_namespace()
                    {
                        for ticket in &batch {
                            if let Mutation::Publish(p) = &ticket.operation {
                                local.end_direct(p.loaded.body.id);
                            }
                        }
                    }
                    for (ticket, result) in batch.into_iter().zip(results) {
                        let _ = ticket.sender.send(result);
                    }
                }
                Err(error) => {
                    if let Some(volume) = self.volume.upgrade()
                        && let Some(local) = volume.local_namespace()
                    {
                        let _ = local.rebuild(&volume, true).await;
                        let closing =
                            {
                                let mut state = self.state.lock().unwrap();
                                let closing = state.closing;
                                for ticket in batch.into_iter().rev() {
                                    match &ticket.operation {
                                        Mutation::Local(_) if !closing => {
                                            state.pending.push_front(ticket)
                                        }
                                        Mutation::Publish(p) => {
                                            local.end_direct(p.loaded.body.id);
                                            let _ = ticket.sender.send(Err(error
                                                .clone_preserving_errno("namespace publication")));
                                        }
                                        _ => {
                                            let _ = ticket.sender.send(Err(error
                                                .clone_preserving_errno("namespace publication")));
                                        }
                                    }
                                }
                                state.local_queued_at = Some(tokio::time::Instant::now());
                                if closing {
                                    state.stopped = true;
                                    if let Some(w) = self.writeback.lock().unwrap().upgrade() {
                                        w.fail_shutdown(error);
                                    }
                                }
                                closing
                            };
                        if closing {
                            self.changed.notify_waiters();
                            return;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                        continue;
                    }
                    for ticket in batch {
                        let _ = ticket
                            .sender
                            .send(Err(error.clone_preserving_errno("common commit")));
                    }
                }
            }
        }
    }
    async fn commit(&self, volume: &Volume, batch: &mut Vec<Ticket>) -> Result<Vec<Result<Reply>>> {
        // This single worker has already completed every earlier publication.
        // A clean local barrier proves ordering, not that no foreign client has
        // subsequently committed; it does not need another remote root GET.
        if volume.local_namespace().is_some()
            && batch
                .iter()
                .all(|t| matches!(t.operation, Mutation::Barrier))
        {
            return Ok(batch.iter().map(|_| Ok(Reply::Done)).collect());
        }
        let namespace = volume.store.namespace_store().ok_or(Error::Invalid)?;
        for attempt in 0..NAMESPACE_ATTEMPTS {
            if attempt == 0 && batch.iter().any(|ticket| ticket.flush_pending) {
                // A fresh root GET used to provide this preparation interval.
                // Wait only for ready close writes, with a bounded deadline;
                // metadata arriving later stays in the next invocation batch.
                let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(100);
                loop {
                    let notified = self.changed.notified();
                    if !self.state.lock().unwrap().pending.is_empty() {
                        break;
                    }
                    if tokio::time::timeout_at(deadline, notified).await.is_err() {
                        break;
                    }
                }
            }
            let optimistic = attempt == 0
                && !batch.iter().any(|t| {
                    matches!(
                        t.operation,
                        Mutation::Metadata { .. } | Mutation::UserXattr { .. }
                    )
                });
            let transaction = if optimistic {
                namespace.begin_optimistic().await?
            } else {
                namespace.begin().await?
            };
            // Only already-prepared publications may join a root captured before
            // their arrival. Metadata baselines must be inside their invocation.
            if attempt == 0 {
                let mut state = self.state.lock().unwrap();
                while batch.len() < 32
                    && state
                        .pending
                        .front()
                        .is_some_and(|t| matches!(t.operation, Mutation::Publish(_)))
                {
                    batch.push(state.pending.pop_front().unwrap());
                }
                drop(state);
                self.space.notify_waiters();
            }
            let view = volume.view(transaction.clone());
            let local = volume.local_namespace();
            let ledger = if let Some(local) = &local {
                local.read_ledger(&view).await?
            } else {
                0
            };
            let mut results = Vec::new();
            let mut owners: BTreeMap<String, Vec<usize>> = BTreeMap::new();
            let mut split = None;
            for (i, ticket) in batch.iter_mut().enumerate() {
                if let Some(error) = &ticket.failure {
                    results.push(Err(error.clone_preserving_errno("rejected batch member")));
                    continue;
                }
                let point = transaction.savepoint();
                let result = apply(&view, &transaction, ticket).await;
                if let Err(error) = &result {
                    let limit = matches!(error, Error::NoMemory)
                        || matches!(error,Error::Other(e) if e.downcast_ref::<crate::storage::namespace::TransactionLimit>().is_some());
                    transaction.restore(point);
                    if limit && i > 0 && transaction.has_changes() {
                        split = Some(i);
                        break;
                    }
                } else {
                    for key in transaction.changes_since(&point) {
                        owners.entry(key).or_default().push(i);
                    }
                }
                results.push(result);
            }
            if let Some(local) = &local {
                if optimistic && results.iter().any(Result::is_err) {
                    continue;
                }
                for (ticket, result) in batch.iter().zip(&results) {
                    if let (Mutation::Local(record), Err(error)) = (&ticket.operation, result) {
                        local.reject(&view, record, error).await?;
                    }
                }
                if let Some(sequence) = batch
                    .iter()
                    .take(results.len())
                    .filter_map(|t| {
                        if let Mutation::Local(r) = &t.operation {
                            Some(r.sequence)
                        } else {
                            None
                        }
                    })
                    .max()
                    && sequence > ledger
                {
                    local.write_ledger(&view, sequence).await?;
                }
            }
            // Return a final staged inode, including later link/attribute edits.
            for result in &mut results {
                if let Ok(Reply::Loaded(loaded)) = result {
                    let mut current = view.load(loaded.body.id).await?;
                    if current.etag != loaded.etag {
                        view.hydrate_file(&mut current).await?;
                        **loaded = current;
                    }
                }
            }
            // Cached-root errors may predate the call (EEXIST/ENOENT, permissions,
            // etc.). Validate the complete root before returning any such error.
            if !transaction.has_changes() || (optimistic && results.iter().any(Result::is_err)) {
                transaction.require_unchanged_root();
            }
            match namespace.commit(&transaction).await {
                Ok(true) => {
                    if let Some(local) = &local {
                        let records = batch
                            .iter()
                            .take(results.len())
                            .filter_map(|t| {
                                if let Mutation::Local(r) = &t.operation {
                                    Some(r.clone())
                                } else {
                                    None
                                }
                            })
                            .collect::<Vec<_>>();
                        local.acknowledged(&records).await?;
                        local.rebuild(volume, false).await?;
                    }
                    if let Some(index) = split {
                        let tail = batch.split_off(index);
                        let mut state = self.state.lock().unwrap();
                        for ticket in tail.into_iter().rev() {
                            state.pending.push_front(ticket);
                        }
                    }
                    return Ok(results);
                }
                Ok(false) => {
                    if attempt > 0 {
                        super::cas_backoff(attempt).await;
                    }
                }
                Err(error) => {
                    // A closed upload rejects the entire CAS. Return prepared
                    // publications to their sessions for resealing, while
                    // unrelated namespace operations get a fresh transaction.
                    if let Some(expired) =
                        error.downcast_ref::<crate::storage::namespace::UploadEpochExpired>()
                        && (split.is_some()
                            || results.iter().zip(batch.iter()).any(|(r, t)| {
                                r.is_err() || !matches!(t.operation, Mutation::Publish(_))
                            }))
                    {
                        for (ticket, result) in batch.iter_mut().zip(&results) {
                            if result.is_ok() && matches!(ticket.operation, Mutation::Publish(_)) {
                                ticket.failure = Some(Error::Other((*expired).into()));
                            }
                        }
                        continue;
                    }
                    if local.is_none()
                        && let Some(failure) =
                            error.downcast_ref::<crate::storage::namespace::RevisionUploadFailure>()
                        && let Some(indices) = owners.get(&failure.key)
                    {
                        for &i in indices {
                            batch[i].failure = Some(Error::Other(error.to_string().into()));
                        }
                        continue;
                    }
                    return Err(error.into());
                }
            }
        }
        Err(Error::Conflict)
    }
}
async fn apply(
    view: &Volume,
    transaction: &crate::storage::namespace::Transaction,
    ticket: &mut Ticket,
) -> Result<Reply> {
    use Mutation::*;
    Ok(match &ticket.operation {
        Create {
            parent,
            name,
            kind,
            metadata,
            inherit,
        } => Reply::inode(if let Some(umask) = inherit {
            view.create_inheriting_metadata_inner(*parent, name, *kind, metadata.clone(), *umask)
                .await?
        } else {
            view.create_with_metadata_inner(*parent, name, *kind, metadata.clone())
                .await?
        }),
        Symlink {
            parent,
            name,
            target,
            metadata,
        } => Reply::inode(
            view.symlink_inner(*parent, name, target, metadata.clone())
                .await?,
        ),
        Link { id, parent, name } => Reply::inode(view.link_inner(*id, *parent, name).await?),
        Unlink { parent, name } => {
            view.unlink_inner(*parent, name).await?;
            Reply::Done
        }
        Rmdir { parent, name } => {
            view.rmdir_inner(*parent, name).await?;
            Reply::Done
        }
        Rename {
            parent,
            name,
            new_parent,
            new_name,
            no_replace,
        } => Reply::Entry(
            view.rename_entry_inner(*parent, name, *new_parent, new_name, *no_replace)
                .await?,
        ),
        Metadata { id, update, actor } => {
            if ticket.baseline.is_none() {
                let loaded = view.load(*id).await?;
                let desired = update.apply(&loaded.body.metadata, *actor)?;
                ticket.baseline = Some((loaded, desired));
            }
            let (baseline, desired) = ticket.baseline.as_ref().unwrap();
            Reply::inode(
                view.update_metadata_inner(*id, update, *actor, baseline, desired)
                    .await?,
            )
        }
        UserXattr {
            id,
            name,
            edit,
            changed,
        } => {
            view.edit_user_xattr_inner(*id, name, edit, *changed)
                .await?;
            Reply::Done
        }
        // Revisions were uploaded outside the lane; stage their references only.
        Publish(prepared) => {
            if !transaction.is_workspace() {
                view.check_write_fence(prepared.loaded.body.id, prepared.fence)
                    .await?;
            }
            if !transaction.stage_prepared(&prepared.writes).await? {
                return Err(Error::Conflict);
            }
            view.reconcile_pack_maps(
                prepared.loaded.body.id,
                &prepared.before,
                &prepared.after,
                prepared.release.as_ref(),
            )
            .await?;
            view.record_inode_refs(&prepared.loaded.body, &prepared.loaded.etag)?;
            let mut published = prepared.loaded.clone();
            // The preupload context cannot resolve unchanged pages. Keep the
            // exact transaction overlay for reads of this pinned generation.
            if published.index.is_some()
                || matches!(
                    published.body.content,
                    crate::format::inode::InodeContent::Indexed(_)
                )
            {
                published._reader = Some(view.store.clone());
            }
            Reply::inode(published)
        }
        Local(record) => {
            let local = view.local.as_ref().ok_or(Error::Invalid)?;
            if local.read_ledger(view).await? >= record.sequence {
                Reply::Done
            } else {
                local.replay_remote(view, transaction, record).await?
            }
        }
        Barrier => Reply::Done,
    })
}

pub(super) async fn apply_local(
    view: &Volume,
    transaction: &crate::storage::namespace::Transaction,
    operation: Mutation,
) -> Result<Reply> {
    let (sender, _) = oneshot::channel();
    Box::pin(apply(
        view,
        transaction,
        &mut Ticket {
            operation,
            sender,
            baseline: None,
            failure: None,
            flush_pending: false,
        },
    ))
    .await
}
