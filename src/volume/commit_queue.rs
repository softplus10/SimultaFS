//! One mount-local publication lane. Replies follow the root CAS, never staging.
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
pub(crate) enum Mutation {
    Create {
        parent: Id,
        name: String,
        kind: u8,
        metadata: Metadata,
        inherit: bool,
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
    /// Built by `Volume::prepare_publish`; its revisions are already uploaded.
    Publish(Box<PreparedPublish>),
    Barrier,
}
pub(crate) struct PreparedPublish {
    pub(super) loaded: Loaded,
    pub(super) writes: Vec<crate::storage::namespace::PreparedWrite>,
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
    pub async fn shutdown(&self) {
        self.state.lock().unwrap().closing = true;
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
            let mut batch = {
                let mut state = self.state.lock().unwrap();
                if state.pending.is_empty() && state.closing {
                    state.stopped = true;
                    self.changed.notify_waiters();
                    return;
                }
                let count = state.pending.len().min(32);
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
                    for (ticket, result) in batch.into_iter().zip(results) {
                        let _ = ticket.sender.send(result);
                    }
                }
                Err(error) => {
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
                && !batch
                    .iter()
                    .any(|t| matches!(t.operation, Mutation::Metadata { .. }));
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
                    if let Some(failure) =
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
        } => Reply::inode(if *inherit {
            view.create_inheriting_metadata_inner(*parent, name, *kind, metadata.clone())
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
        // Revisions were uploaded outside the lane; stage their references only.
        Publish(prepared) => {
            if !transaction.stage_prepared(&prepared.writes).await? {
                return Err(Error::Conflict);
            }
            Reply::inode(prepared.loaded.clone())
        }
        Barrier => Reply::Done,
    })
}
