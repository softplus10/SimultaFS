//! Durable mount-local namespace overlay. Metadata replies follow local WAL;
//! visibility to other devices and explicit barriers still follow root CAS.
use super::commit_queue::{Mutation, Reply};
use super::persistent_writeback::{Journal, Receipt};
use super::*;
use crate::format::metadata::Metadata;
use crate::storage::{
    BoxFuture,
    namespace::{NamespaceStore, PreparedWrite, Transaction},
    s3::{ObjectPage, StoredObject},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
type Id = [u8; 16];

#[derive(Clone, Serialize, Deserialize)]
pub(super) enum Kind {
    Create {
        parent: Id,
        name: String,
        id: Id,
        kind: u8,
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
    Publish {
        id: Id,
        before: BTreeMap<Id, crate::format::gc::PackStamp>,
        after: BTreeMap<Id, crate::format::gc::PackStamp>,
        release: Option<crate::format::namespace::Reference>,
    },
    // Append to preserve the on-disk discriminants of existing journal records.
    UserXattr {
        id: Id,
        name: Vec<u8>,
        edit: super::xattrs::XattrEdit,
        changed: crate::format::metadata::Timestamp,
        previous: Option<Vec<u8>>,
    },
    AclCreate {
        parent: Id,
        name: String,
        id: Id,
        kind: u8,
        parent_access: Option<crate::format::acl::Acl>,
        parent_default: Option<crate::format::acl::Acl>,
    },
}
impl Kind {
    async fn prepare_create(view: &Volume, parent: Id, name: &str, kind: u8) -> Result<Self> {
        let body = view.load(parent).await?.body;
        let parent_access = body.access_acl;
        let parent_default = body.default_acl;
        let name = name.to_owned();
        if parent_access.is_some() || parent_default.is_some() {
            Ok(Self::AclCreate {
                parent,
                name,
                id: [0; 16],
                kind,
                parent_access,
                parent_default,
            })
        } else {
            Ok(Self::Create {
                parent,
                name,
                id: [0; 16],
                kind,
            })
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct NameGuard {
    parent: Id,
    name: String,
    entry: Option<Entry>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Guard {
    id: Id,
    etag: Option<String>,
    metadata: Metadata,
    generation: u64,
    fields: u8,
    deleted: bool,
}
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Record {
    pub sequence: u64,
    kind: Kind,
    guards: Vec<Guard>,
    names: Vec<NameGuard>,
    pub affected: Vec<Id>,
    dependencies: Vec<Id>,
    writes: Vec<PreparedWrite>,
    pub owner: Option<Receipt>,
    objects: Vec<Id>,
    fence: Option<super::flock::WriteFence>,
    /// Recreate deferred release pages with fresh IDs on every remote attempt.
    release_pages: Vec<crate::format::gc::ReleaseJob>,
}
pub(super) struct Prepared {
    transaction: Arc<Transaction>,
    reply: Reply,
    record: Record,
}
struct State {
    view: Arc<Transaction>,
    records: BTreeMap<u64, Arc<Record>>,
    sequence: u64,
    version: u64,
}
pub(super) struct LocalNamespace {
    pub admission: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    journal: Arc<Journal>,
    namespace: NamespaceStore,
    busy: Mutex<BTreeSet<Id>>,
    pub busy_changed: tokio::sync::Notify,
    refresh: tokio::sync::Mutex<()>,
    refreshed_at: Mutex<std::time::Instant>,
    volume: std::sync::OnceLock<std::sync::Weak<Volume>>,
    retired_at: std::sync::atomic::AtomicU64,
}

impl Volume {
    pub fn local_namespace_enabled(&self) -> bool {
        self.local_namespace().is_some()
    }
    pub fn check_file_usable(&self, id: Id) -> Result<()> {
        self.ensure_usable(id)
    }
    pub(super) fn local_namespace(&self) -> Option<Arc<LocalNamespace>> {
        self.store
            .is_local_store()
            .then(|| self.local.clone())
            .flatten()
    }
    /// Best-effort receipt reclamation after the publication lane has stopped.
    /// Pending or failed records deliberately retain their remote receipt.
    pub async fn retire_writeback_ledger(&self) -> Result<bool> {
        let Some(local) = self.local_namespace() else {
            return Ok(false);
        };
        if !self.commit_queue().is_some_and(|q| q.is_stopped()) {
            return Err(Error::Invalid);
        }
        local.retire_ledger(self).await
    }
    /// Configure after the encrypted journal and before opening FUSE sessions.
    pub async fn with_local_namespace(self: &Arc<Self>) -> Result<Arc<Self>> {
        if self.local_namespace().is_some() {
            return Err(Error::Invalid);
        }
        let journal = self.journal().ok_or(Error::Invalid)?;
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let transaction = namespace.begin().await?.fork_workspace()?;
        let (records, sequence) = journal.blocking(|j| j.namespace_records()).await?;
        // This client exclusively owns the queue and admission has not begun.
        // Keep all packs named by a recoverable record, even without an owner.
        let pending: BTreeSet<_> = records
            .iter()
            .flat_map(|r| r.objects.iter().copied())
            .collect();
        for id in journal.blocking(|j| j.unadmitted_packs()).await? {
            if !pending.contains(&id) {
                namespace.release_wal(id, &self.data_name(&id)).await?;
                journal.blocking(move |j| j.forget_unadmitted(id)).await?;
            }
        }
        let local = Arc::new(LocalNamespace {
            admission: tokio::sync::Mutex::new(()),
            state: Mutex::new(State {
                view: transaction,
                records: records
                    .into_iter()
                    .map(|r| (r.sequence, Arc::new(r)))
                    .collect(),
                sequence,
                version: 0,
            }),
            journal,
            namespace,
            busy: Mutex::default(),
            busy_changed: tokio::sync::Notify::new(),
            refresh: tokio::sync::Mutex::new(()),
            refreshed_at: Mutex::new(std::time::Instant::now()),
            volume: std::sync::OnceLock::new(),
            retired_at: std::sync::atomic::AtomicU64::new(u64::MAX),
        });
        let mut volume = self.view(Arc::new(LocalStore {
            local: local.clone(),
            base: self.store.clone(),
        }));
        volume.local = Some(local.clone());
        let volume = Arc::new(volume);
        let _ = local.volume.set(Arc::downgrade(&volume));
        local.rebuild(&volume, true).await?;
        Ok(volume)
    }
}
impl LocalNamespace {
    pub fn busy(&self, ids: impl IntoIterator<Item = Id>) -> bool {
        let busy = self.busy.lock().unwrap();
        ids.into_iter().any(|id| busy.contains(&id))
    }
    pub fn version_matches(&self, version: u64) -> bool {
        self.state.lock().unwrap().version == version
    }
    pub fn prepared_busy(&self, prepared: &Prepared) -> bool {
        self.busy(
            prepared
                .record
                .dependencies
                .iter()
                .chain(&prepared.record.affected)
                .copied(),
        )
    }
    pub fn begin_direct(&self, id: Id) {
        self.busy.lock().unwrap().insert(id);
    }
    pub fn end_direct(&self, id: Id) {
        self.busy.lock().unwrap().remove(&id);
        self.busy_changed.notify_waiters();
    }
    pub fn read_view(&self) -> Arc<dyn ObjectStore> {
        self.state.lock().unwrap().view.clone()
    }
    pub fn pending(&self) -> Vec<Arc<Record>> {
        self.state
            .lock()
            .unwrap()
            .records
            .values()
            .cloned()
            .collect()
    }
    pub fn ledger_key(&self, prefix: &str) -> String {
        format!(
            "{prefix}writeback/{}",
            uuid::Uuid::from_bytes(self.journal.client_id()).simple()
        )
    }
    /// Speculate against one immutable workspace without holding admission.
    /// Errors are versioned too: callers retry them if the workspace changed.
    pub async fn prepare(&self, volume: &Volume, operation: Mutation) -> (u64, Result<Prepared>) {
        let (version, transaction) = {
            let state = self.state.lock().unwrap();
            (state.version, state.view.fork_workspace())
        };
        let result = match transaction {
            Ok(transaction) => self.prepare_view(volume, operation, transaction).await,
            Err(error) => Err(error.into()),
        };
        (version, result)
    }
    async fn prepare_view(
        &self,
        volume: &Volume,
        operation: Mutation,
        transaction: Arc<Transaction>,
    ) -> Result<Prepared> {
        let view = volume.view(transaction.clone());
        let mut guards = vec![];
        let mut names = vec![];
        let mut parents = BTreeSet::new();
        let mut affected = vec![];
        let mut kind = match &operation {
            Mutation::Create {
                parent, name, kind, ..
            } => {
                parents.insert(*parent);
                names.push((*parent, name.clone()));
                Kind::prepare_create(&view, *parent, name, *kind).await?
            }
            Mutation::Symlink { parent, name, .. } => {
                parents.insert(*parent);
                names.push((*parent, name.clone()));
                Kind::prepare_create(&view, *parent, name, inode::SYMLINK).await?
            }
            Mutation::Link { id, parent, name } => {
                parents.insert(*parent);
                names.push((*parent, name.clone()));
                affected.push(*id);
                Kind::Link {
                    id: *id,
                    parent: *parent,
                    name: name.clone(),
                }
            }
            Mutation::Unlink { parent, name } => {
                parents.insert(*parent);
                names.push((*parent, name.clone()));
                Kind::Unlink {
                    parent: *parent,
                    name: name.clone(),
                }
            }
            Mutation::Rmdir { parent, name } => {
                parents.insert(*parent);
                names.push((*parent, name.clone()));
                Kind::Rmdir {
                    parent: *parent,
                    name: name.clone(),
                }
            }
            Mutation::Rename {
                parent,
                name,
                new_parent,
                new_name,
                no_replace,
            } => {
                parents.extend([*parent, *new_parent]);
                names.extend([(*parent, name.clone()), (*new_parent, new_name.clone())]);
                Kind::Rename {
                    parent: *parent,
                    name: name.clone(),
                    new_parent: *new_parent,
                    new_name: new_name.clone(),
                    no_replace: *no_replace,
                }
            }
            Mutation::Metadata { id, update, actor } => {
                affected.push(*id);
                Kind::Metadata {
                    id: *id,
                    update: update.clone(),
                    actor: *actor,
                }
            }
            Mutation::UserXattr {
                id,
                name,
                edit,
                changed,
            } => {
                affected.push(*id);
                Kind::UserXattr {
                    id: *id,
                    name: name.clone(),
                    edit: edit.clone(),
                    changed: *changed,
                    previous: view.load(*id).await?.body.xattr(name),
                }
            }
            Mutation::Publish(p) => {
                affected.push(p.loaded.body.id);
                Kind::Publish {
                    id: p.loaded.body.id,
                    before: p.before.clone(),
                    after: p.after.clone(),
                    release: p.release.clone(),
                }
            }
            _ => return Err(Error::Invalid),
        };
        let mut name_guards = vec![];
        for (parent, name) in names {
            let entry = view.lookup(parent, &name).await?;
            if let Some(entry) = &entry {
                affected.push(entry.id);
            }
            name_guards.push(NameGuard {
                parent,
                name,
                entry,
            });
        }
        let mut guarded = parents.clone();
        guarded.extend(affected.iter().copied());
        for id in guarded {
            volume.ensure_usable(id)?;
            let loaded = view.load(id).await?;
            let fields = match &kind {
                Kind::Metadata {
                    id: target, update, ..
                } if *target == id => update.fields(),
                _ => 0,
            };
            guards.push(Guard {
                id,
                etag: (loaded.body.kind != inode::DIRECTORY).then(|| loaded.etag.clone()),
                metadata: loaded.body.metadata.clone(),
                generation: loaded.body.generation,
                fields,
                deleted: loaded.body.deleted,
            });
        }
        let fence = match &operation {
            Mutation::Publish(p) => p.fence,
            _ => None,
        };
        let point = transaction.savepoint();
        let reply = Box::pin(super::commit_queue::apply_local(
            &view,
            &transaction,
            operation,
        ))
        .await?;
        if let (Kind::Create { id, .. } | Kind::AclCreate { id, .. }, Reply::Loaded(loaded)) =
            (&mut kind, &reply)
        {
            *id = loaded.body.id;
            affected.clear();
            affected.push(*id);
        }
        affected.sort();
        affected.dedup();
        let mut keep = BTreeSet::new();
        for id in &affected {
            if let Ok(loaded) = view.load(*id).await
                && loaded.body.kind != inode::DIRECTORY
            {
                keep.insert(volume.inode_name(id)?);
            }
        }
        if let Kind::Create { id, .. } | Kind::AclCreate { id, .. } = &kind {
            keep.insert(volume.inode_name(id)?);
        }
        let writes = transaction
            .export_since(&point)
            .into_iter()
            .filter(|w| {
                matches!(kind, Kind::Publish { .. })
                    || keep.contains(match w {
                        PreparedWrite::Put { key, .. } | PreparedWrite::Delete { key, .. } => key,
                    })
            })
            .collect::<Vec<_>>();
        let owner = if let Reply::Loaded(loaded) = &reply
            && matches!(kind, Kind::Publish { .. })
        {
            match loaded.body.writeback_receipt {
                Some(intent) => {
                    self.journal
                        .blocking(move |j| j.find_receipt(intent))
                        .await?
                }
                None => None,
            }
        } else {
            None
        };
        let objects = match &kind {
            Kind::Publish {
                id, before, after, ..
            } => after
                .iter()
                .filter(|(pack, stamp)| stamp.owner == *id && !before.contains_key(*pack))
                .map(|(pack, _)| *pack)
                .collect(),
            _ => Vec::new(),
        };
        let mut dependencies = parents.into_iter().collect::<Vec<_>>();
        dependencies.extend(
            affected
                .iter()
                .copied()
                .filter(|_| !matches!(kind, Kind::Create { .. } | Kind::AclCreate { .. })),
        );
        let mut release_pages = Vec::new();
        if let Kind::Publish { release, .. } = &kind {
            let mut next = release.clone();
            let mut seen = BTreeSet::new();
            while let Some(r) = next {
                if !seen.insert(r.id) || seen.len() > 100_000 {
                    return Err(Error::Invalid);
                }
                let mut page = crate::format::gc::ReleaseJob::decode(
                    &self.namespace.get_gc("releases", &r).await?,
                )?;
                next = page.next.take();
                release_pages.push(page);
            }
        }
        let record = Record {
            sequence: 0,
            kind,
            guards,
            names: name_guards,
            affected,
            dependencies,
            writes,
            owner,
            objects,
            fence,
            release_pages,
        };
        Ok(Prepared {
            transaction,
            reply,
            record,
        })
    }
    /// Caller holds admission and checked the preparation version. No remote I/O.
    pub async fn admit(&self, mut prepared: Prepared) -> Result<(Reply, Arc<Record>)> {
        let sequence = self
            .state
            .lock()
            .unwrap()
            .sequence
            .checked_add(1)
            .ok_or(Error::TooLarge)?;
        prepared.record.sequence = sequence;
        let record = Arc::new(prepared.record);
        let durable = record.as_ref().clone();
        self.journal
            .blocking(move |j| j.save_namespace(durable))
            .await?;
        let mut state = self.state.lock().unwrap();
        state.sequence = sequence;
        state.version += 1;
        state.view = prepared.transaction;
        state.records.insert(sequence, record.clone());
        Ok((prepared.reply, record))
    }
    async fn replay(&self, volume: &Volume, tx: &Transaction, record: &Record) -> Result<Reply> {
        for id in &record.dependencies {
            volume.ensure_usable(*id)?;
        }
        for guard in &record.guards {
            let loaded = volume.load(guard.id).await?;
            if loaded.body.deleted != guard.deleted {
                return Err(Error::Conflict);
            }
            if let Some(etag) = &guard.etag {
                if loaded.etag != *etag {
                    return Err(Error::Conflict);
                }
            } else if loaded.body.metadata.uid != guard.metadata.uid
                || loaded.body.metadata.gid != guard.metadata.gid
                || loaded.body.metadata.mode != guard.metadata.mode
                || loaded.body.mutations.iter().any(|m| {
                    m.generation > guard.generation && m.attribute_fields & guard.fields != 0
                })
            {
                return Err(Error::Conflict);
            }
        }
        for guard in &record.names {
            if volume.lookup(guard.parent, &guard.name).await? != guard.entry {
                return Err(Error::Conflict);
            }
        }
        match &record.kind {
            Kind::AclCreate {
                parent,
                parent_access,
                parent_default,
                ..
            } => {
                let body = volume.load(*parent).await?.body;
                if body.access_acl.as_ref() != parent_access.as_ref()
                    || body.default_acl.as_ref() != parent_default.as_ref()
                {
                    return Err(Error::Conflict);
                }
            }
            Kind::Create { parent, .. } => {
                let body = volume.load(*parent).await?.body;
                if body.access_acl.is_some() || body.default_acl.is_some() {
                    return Err(Error::Conflict);
                }
            }
            _ => {}
        }
        use Kind::*;
        let reply = match &record.kind {
            Create {
                parent,
                name,
                id,
                kind,
            }
            | AclCreate {
                parent,
                name,
                id,
                kind,
                ..
            } => {
                if !tx.stage_journaled(&record.writes).await? {
                    return Err(Error::Conflict);
                }
                volume
                    .edit_entry(
                        *parent,
                        name,
                        None,
                        Some(Entry {
                            name: name.clone(),
                            id: *id,
                            kind: *kind,
                        }),
                    )
                    .await?;
                Reply::Loaded(Box::new(volume.load(*id).await?))
            }
            Publish {
                id,
                before,
                after: packs,
                release,
            } => {
                if !tx.stage_journaled(&record.writes).await? {
                    return Err(Error::Conflict);
                }
                let after = volume.load(*id).await?;
                let mut fresh = None;
                if !tx.is_workspace() {
                    for job in record.release_pages.iter().rev() {
                        let mut page = job.clone();
                        page.next = fresh;
                        fresh = Some(self.namespace.put_gc("releases", page.encode()?).await?);
                    }
                    if fresh.is_some() != release.is_some() {
                        return Err(Error::Invalid);
                    }
                }
                let release = if tx.is_workspace() { release } else { &fresh };
                volume
                    .reconcile_pack_maps(*id, before, packs, release.as_ref())
                    .await?;
                Reply::Loaded(Box::new(after))
            }
            other => {
                let mutation = match other {
                    Link { id, parent, name } => Mutation::Link {
                        id: *id,
                        parent: *parent,
                        name: name.clone(),
                    },
                    Unlink { parent, name } => Mutation::Unlink {
                        parent: *parent,
                        name: name.clone(),
                    },
                    Rmdir { parent, name } => Mutation::Rmdir {
                        parent: *parent,
                        name: name.clone(),
                    },
                    Rename {
                        parent,
                        name,
                        new_parent,
                        new_name,
                        no_replace,
                    } => Mutation::Rename {
                        parent: *parent,
                        name: name.clone(),
                        new_parent: *new_parent,
                        new_name: new_name.clone(),
                        no_replace: *no_replace,
                    },
                    Metadata { id, update, actor } => Mutation::Metadata {
                        id: *id,
                        update: update.clone(),
                        actor: *actor,
                    },
                    UserXattr {
                        id,
                        name,
                        edit,
                        changed,
                        previous,
                    } => {
                        if volume.load(*id).await?.body.xattr(name) != *previous {
                            return Err(Error::Conflict);
                        }
                        Mutation::UserXattr {
                            id: *id,
                            name: name.clone(),
                            edit: edit.clone(),
                            changed: *changed,
                        }
                    }
                    _ => unreachable!(),
                };
                let result = super::commit_queue::apply_local(volume, tx, mutation).await?;
                tx.replace_journaled(&record.writes).await?;
                result
            }
        };
        Ok(reply)
    }
    pub async fn replay_remote(
        &self,
        volume: &Volume,
        tx: &Transaction,
        record: &Record,
    ) -> Result<Reply> {
        if self.journal.namespace_failed(record.sequence)? {
            return Err(Error::Conflict);
        }
        if let Kind::Publish { id, .. } = &record.kind {
            volume.check_write_fence(*id, record.fence).await?;
        }
        let reply = self.replay(volume, tx, record).await?;
        // Semantic journal edits can replace temporary revisions. Record the
        // count and any retirement against the installed revision.
        for id in &record.affected {
            let loaded = volume.load(*id).await?;
            volume.record_inode_refs(&loaded.body, &loaded.etag)?;
        }
        for object in &record.objects {
            self.journal.restore_object(volume, *object).await?;
        }
        Ok(reply)
    }
    pub async fn reject(&self, volume: &Volume, record: &Record, error: &Error) -> Result<()> {
        if !definitive(error) {
            return Err(error.clone_preserving_errno("namespace publication"));
        }
        let mut ids = record.affected.clone();
        for name in &record.names {
            if let Ok(Some(entry)) = volume.lookup(name.parent, &name.name).await {
                ids.push(entry.id);
            }
        }
        let sequence = record.sequence;
        let reason = format!("namespace publication conflict: {error}");
        self.journal
            .blocking(move |j| j.fail_namespace(sequence, ids, reason))
            .await
    }
    pub async fn refresh_if_needed(&self, volume: &Volume, fresh: bool) -> Result<()> {
        let ttl = self.namespace.read_cache_ttl();
        if !fresh && self.refreshed_at.lock().unwrap().elapsed() < ttl {
            return Ok(());
        }
        let _refresh = self.refresh.lock().await;
        if !fresh && self.refreshed_at.lock().unwrap().elapsed() < ttl {
            return Ok(());
        }
        Box::pin(self.rebuild(volume, true)).await
    }
    async fn refresh_reader(&self) -> std::result::Result<(), ConnectionError> {
        if let Some(volume) = self.volume.get().and_then(std::sync::Weak::upgrade) {
            self.refresh_if_needed(&volume, false)
                .await
                .map_err(|e| Box::new(e) as ConnectionError)?;
        }
        Ok(())
    }
    pub async fn rebuild(&self, volume: &Volume, fresh: bool) -> Result<()> {
        // Fetch and replay outside admission: an unavailable gateway must not
        // hold the lock needed to durably accept independent local operations.
        let base = if fresh {
            self.namespace.begin().await?
        } else {
            self.namespace.begin_optimistic().await?
        };
        let ledger = self.read_ledger(&volume.view(base.clone())).await?;
        for _ in 0..8 {
            let (version, records, generation) = {
                let state = self.state.lock().unwrap();
                (
                    state.version,
                    state.records.values().cloned().collect::<Vec<_>>(),
                    state.view.generation(),
                )
            };
            if base.generation() < generation {
                return Ok(());
            }
            let mut transaction = base.fork_workspace()?;
            let mut rejected = Vec::new();
            let mut blocked = BTreeSet::new();
            for record in &records {
                if record.sequence <= ledger || self.journal.namespace_failed(record.sequence)? {
                    continue;
                }
                if record.dependencies.iter().any(|id| blocked.contains(id)) {
                    blocked.extend(record.affected.iter().copied());
                    rejected.push((record.clone(), Error::Conflict));
                    continue;
                }
                let next = transaction.fork_workspace()?;
                let view = volume.view(next.clone());
                match self.replay(&view, &next, record).await {
                    Ok(_) => transaction = next,
                    Err(error) if definitive(&error) => {
                        blocked.extend(record.affected.iter().copied());
                        rejected.push((record.clone(), error));
                    }
                    Err(error) => return Err(error),
                }
            }
            let applied = records
                .into_iter()
                .filter(|r| r.sequence <= ledger)
                .collect::<Vec<_>>();
            // Ledger coverage is durable even if a new local edit forces a
            // rebuild retry. Never wait for remote CAS under admission.
            self.release_holds(&applied).await?;
            let _admission = self.admission.lock().await;
            if self.state.lock().unwrap().version != version {
                continue;
            }
            for (record, error) in rejected {
                let sequence = record.sequence;
                let ids = record.affected.clone();
                let reason = format!("namespace recovery conflict: {error}");
                self.journal
                    .blocking(move |j| j.fail_namespace(sequence, ids, reason))
                    .await?;
            }
            if !applied.is_empty() {
                self.finish_ack(&applied).await?;
            }
            let mut state = self.state.lock().unwrap();
            state.view = transaction;
            state.version += 1;
            *self.refreshed_at.lock().unwrap() = std::time::Instant::now();
            return Ok(());
        }
        // A subsequent publication/refresh retries if local admission stayed busy.
        Ok(())
    }
    pub(super) async fn retire_ledger(&self, volume: &Volume) -> Result<bool> {
        use std::sync::atomic::Ordering;
        let Some(sequence) = self.journal.blocking(|j| j.drained_sequence()).await? else {
            return Ok(false);
        };
        if sequence == 0 || self.retired_at.load(Ordering::Acquire) == sequence {
            return Ok(false);
        }
        // No admission lock during remote I/O. A newly started publication has a
        // higher sequence; the logical-key read-set prevents deleting its receipt.
        let transaction = self.namespace.begin().await?;
        let key = self.ledger_key(&volume.prefix);
        let Some(object) = transaction.get(&key, MAX_LEDGER).await? else {
            self.retired_at.store(sequence, Ordering::Release);
            return Ok(false);
        };
        if self.journal.decode_ledger(&object.bytes)? != sequence {
            return Ok(false);
        }
        transaction.delete_checked(&key, &object.etag).await?;
        let applied = self.namespace.commit(&transaction).await?;
        if applied {
            self.retired_at.store(sequence, Ordering::Release);
        }
        Ok(applied)
    }
    pub async fn read_ledger(&self, volume: &Volume) -> Result<u64> {
        match volume
            .store
            .get(&self.ledger_key(&volume.prefix), MAX_LEDGER)
            .await?
        {
            Some(object) => self.journal.decode_ledger(&object.bytes),
            None => Ok(0),
        }
    }
    pub async fn write_ledger(&self, volume: &Volume, sequence: u64) -> Result<()> {
        let key = self.ledger_key(&volume.prefix);
        let old = volume.store.get(&key, MAX_LEDGER).await?;
        let bytes = self.journal.encode_ledger(sequence)?;
        match volume
            .store
            .put(&key, bytes, old.as_ref().map(|o| o.etag.as_str()))
            .await?
        {
            PutResult::Applied(_) => Ok(()),
            PutResult::Conflict => Err(Error::Conflict),
        }
    }
    pub(super) async fn abandon_uploads(&self, owner: Receipt) -> Result<()> {
        let packs = self
            .journal
            .blocking(move |j| j.receipt_packs(owner, None))
            .await?;
        self.namespace.release_journaled(&[], &packs).await?;
        for id in packs {
            self.journal
                .blocking(move |j| j.forget_unadmitted(id))
                .await?;
        }
        Ok(())
    }

    pub async fn acknowledged(&self, records: &[Arc<Record>]) -> Result<()> {
        self.release_holds(records).await?;
        self.finish_ack(records).await
    }

    async fn release_holds(&self, records: &[Arc<Record>]) -> Result<()> {
        // The namespace CAS has made the ledger durable. Turn the WAL
        // reservations into ordinary orphan candidates before dropping the
        // local receipt, including on recovery from a lost acknowledgment.
        for r in records {
            let mut packs = r.objects.clone();
            if let Some(owner) = r.owner {
                let sequence = r.sequence;
                packs.extend(
                    self.journal
                        .blocking(move |j| j.receipt_packs(owner, Some(sequence)))
                        .await?,
                );
                packs.sort_unstable();
                packs.dedup();
            }
            self.namespace.release_journaled(&r.writes, &packs).await?;
        }
        Ok(())
    }

    async fn finish_ack(&self, records: &[Arc<Record>]) -> Result<()> {
        let sequences = records.iter().map(|r| r.sequence).collect();
        self.journal
            .blocking(move |j| j.ack_namespace(sequences))
            .await?;
        let mut state = self.state.lock().unwrap();
        for record in records {
            state.records.remove(&record.sequence);
        }
        state.version += 1;
        Ok(())
    }
}
const MAX_LEDGER: usize = 4096;
fn definitive(error: &Error) -> bool {
    error.is_stale()
        || matches!(
            error,
            Error::Conflict
                | Error::LockLost
                | Error::Exists
                | Error::Missing
                | Error::NotEmpty
                | Error::NotDirectory
                | Error::IsDirectory
                | Error::Permission
                | Error::Invalid
        )
        || matches!(error,Error::Other(e)if e.downcast_ref::<std::io::Error>().is_some_and(|e|e.raw_os_error()==Some(libc::EREMOTEIO)))
}

struct LocalStore {
    local: Arc<LocalNamespace>,
    base: Arc<dyn ObjectStore>,
}
impl LocalStore {
    async fn cached_data(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let Some((_, id)) = key.rsplit_once("/packs/") else {
            return Ok(None);
        };
        let Ok(id) = uuid::Uuid::parse_str(id) else {
            return Ok(None);
        };
        self.local
            .journal
            .blocking(move |j| j.cached_object(id.into_bytes()))
            .await
    }
}
impl ObjectStore for LocalStore {
    fn is_local_store(&self) -> bool {
        true
    }
    fn namespace_store(&self) -> Option<NamespaceStore> {
        self.base.namespace_store()
    }
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, std::result::Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(async move {
            self.local.refresh_reader().await?;
            self.local.read_view().get(key, limit).await
        })
    }
    fn head_etag<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, std::result::Result<String, ConnectionError>> {
        Box::pin(async move {
            self.local.refresh_reader().await?;
            self.local.read_view().head_etag(key).await
        })
    }
    fn put<'a>(
        &'a self,
        _: &'a str,
        _: Vec<u8>,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, std::result::Result<PutResult, ConnectionError>> {
        Box::pin(async { Err("local metadata writes require a journaled transaction".into()) })
    }
    fn get_data<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, std::result::Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(async move {
            if let Some(bytes) = self
                .cached_data(key)
                .await
                .map_err(|e| Box::new(e) as ConnectionError)?
            {
                if bytes.len() > limit {
                    return Err("object exceeds read limit".into());
                }
                return Ok(Some(StoredObject {
                    bytes,
                    etag: "local-encrypted-object".into(),
                }));
            }
            self.base.get_data(key, limit).await
        })
    }
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, std::result::Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(async move {
            if let Some(bytes) = self
                .cached_data(key)
                .await
                .map_err(|e| Box::new(e) as ConnectionError)?
            {
                let start = usize::try_from(offset)?;
                let end = start.checked_add(len).ok_or("data range overflow")?;
                let bytes = bytes
                    .get(start..end)
                    .ok_or("data range exceeds cached object")?
                    .to_vec();
                return Ok(Some(StoredObject {
                    bytes,
                    etag: "local-encrypted-object".into(),
                }));
            }
            self.base.get_data_range(key, offset, len).await
        })
    }
    fn put_data<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, std::result::Result<PutResult, ConnectionError>> {
        self.base.put_data(key, bytes, expected)
    }
    fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, std::result::Result<(), ConnectionError>> {
        Box::pin(async { Err("local metadata deletion requires a journaled transaction".into()) })
    }
    fn delete_checked<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, std::result::Result<(), ConnectionError>> {
        Box::pin(async { Err("local metadata deletion requires a journaled transaction".into()) })
    }
    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        next: Option<&'a str>,
    ) -> BoxFuture<'a, std::result::Result<ObjectPage, ConnectionError>> {
        self.base.list_page(prefix, next)
    }
}
