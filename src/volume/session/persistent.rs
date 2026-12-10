//! Serialize only explicit local patches; close never fetches unchanged data.
use super::*;
use crate::volume::persistent_writeback::{self as disk, Intent, Patch, Receipt, SMALL_FILE_LIMIT};

struct Checkpoint {
    journal: Arc<disk::Journal>,
    save: Option<(Intent, Arc<disk::Producer>)>,
    receipt: Option<Receipt>,
    _memory: Option<super::super::resources::Memory>,
}
impl Checkpoint {
    fn run(self) -> Result<Option<Receipt>> {
        if let Some((intent, owner)) = self.save {
            self.journal.save(intent, owner).map(Some)
        } else {
            self.journal.ack(self.receipt.ok_or(Error::Invalid)?)?;
            Ok(None)
        }
    }
}
impl FileSession {
    /// Synchronous durability API; async callers should use checkpoint_local_async.
    pub fn checkpoint_local(&mut self) -> Result<()> {
        let result = self
            .checkpoint_job()
            .and_then(|job| job.map(Checkpoint::run).transpose());
        self.checkpoint_result(result)
    }
    pub async fn checkpoint_local_async(&mut self) -> Result<()> {
        let result = match self.checkpoint_job() {
            Ok(Some(job)) => tokio::task::spawn_blocking(move || job.run())
                .await
                .map_err(Error::from)
                .and_then(|r| r)
                .map(Some),
            Ok(None) => Ok(None),
            Err(error) => Err(error),
        };
        self.checkpoint_result(result)
    }
    fn checkpoint_result(&mut self, result: Result<Option<Option<Receipt>>>) -> Result<()> {
        match result {
            Ok(Some(receipt)) => {
                self.persistent = receipt;
                self.persistent_dirty = false;
                Ok(())
            }
            Ok(None) => Ok(()),
            Err(error) => {
                self.edits.failed_barrier = true;
                Err(match error {
                    Error::NoSpace => std::io::Error::from_raw_os_error(libc::ENOSPC).into(),
                    Error::NoMemory => std::io::Error::from_raw_os_error(libc::ENOMEM).into(),
                    other => other,
                })
            }
        }
    }
    fn ack_job(&self) -> Result<Option<Checkpoint>> {
        let Some(receipt) = self.persistent else {
            return Ok(None);
        };
        if disk::marker(&self.base.body)? != Some(receipt.intent) {
            return Err(Error::Conflict);
        }
        Ok(Some(Checkpoint {
            journal: self.volume.journal().ok_or(Error::Invalid)?,
            save: None,
            receipt: Some(receipt),
            _memory: None,
        }))
    }
    pub(super) async fn finish_local_ack_async(&mut self) -> Result<()> {
        let result = match self.ack_job()? {
            Some(job) => Some(tokio::task::spawn_blocking(move || job.run()).await??),
            None => None,
        };
        self.checkpoint_result(Ok(result))
    }
    fn checkpoint_job(&mut self) -> Result<Option<Checkpoint>> {
        if self.journal_suspended || self.volume.store.is_transaction_view() {
            return Ok(None);
        }
        let Some(journal) = self.volume.journal() else {
            return Ok(None);
        };
        if !self.edits.changed {
            return self.ack_job();
        }
        if self.size > SMALL_FILE_LIMIT as u64
            || (!self.persistent_dirty && self.persistent.is_some())
        {
            return Ok(None);
        }
        disk::marker(&self.base.body)?;
        if self.edits.ranges.len() > 4096
            || self.edits.resize_ranges.len() > 4096
            || self.edits.punches.len() > 4096
        {
            return Err(Error::TooLarge);
        }
        if self.base.body.extensions.len() >= crate::format::header::MAX_EXTENSIONS
            && disk::marker(&self.base.body)?.is_none()
        {
            return Err(Error::TooLarge);
        }
        let memory = self
            .volume
            .resources
            .work_memory(16 * SMALL_FILE_LIMIT as u64)?;
        let mut patches = vec![];
        for &(start, end) in self.edits.ranges.iter() {
            let mut bytes = Zeroizing::new(vec![0; (end - start) as usize]);
            self.spool.read_exact_at(&mut bytes, start)?;
            patches.push(Patch {
                offset: start,
                bytes: std::mem::take(&mut *bytes),
            });
        }
        let intent = Intent {
            inode: self.base.body.id,
            intent: [0; 16],
            sequence: 0,
            base_etag: self.base.etag.clone(),
            size: self.size,
            visible: self.spool.visible_size().min(self.size),
            metadata: self.metadata.clone(),
            patches,
            resize_ranges: self.edits.resize_ranges.clone(),
            resized: self.edits.resized,
            append: self.edits.append_generation,
            fields: self.edits.attributes.fields(),
            actor: self.edits.attributes_actor,
            punches: self.edits.punches.as_slice().to_vec(),
        };
        let owner = match &self.persistent_owner {
            Some(owner) => owner.clone(),
            None => {
                let owner = disk::Producer::new()?;
                self.persistent_owner = Some(owner.clone());
                owner
            }
        };
        Ok(Some(Checkpoint {
            journal,
            save: Some((intent, owner)),
            receipt: None,
            _memory: Some(memory),
        }))
    }
    pub(in crate::volume) fn adopt_pending(&mut self) -> Result<()> {
        if self.volume.store.is_transaction_view() {
            return Ok(());
        }
        let Some(journal) = self.volume.journal() else {
            return Ok(());
        };
        let owner = disk::Producer::new()?;
        self.persistent_owner = Some(owner.clone());
        let Some(intent) = journal.adopt_pending(self.base.body.id, owner)? else {
            return Ok(());
        };
        if disk::marker(&self.base.body)? == Some(intent.intent) {
            return journal.ack(intent.receipt());
        }
        if self.base.etag != intent.base_etag {
            return Err(Error::Conflict);
        }
        self.restore_intent_state(intent)
    }
    pub(in crate::volume) async fn restore_intent(&mut self, intent: Intent) -> Result<()> {
        self.prepare().await?;
        self.restore_intent_state(intent)?;
        self.recovering = true;
        Ok(())
    }
    fn restore_intent_state(&mut self, intent: Intent) -> Result<()> {
        intent.validate()?;
        self.spool.set_len(intent.visible)?;
        self.spool.set_len(intent.size)?;
        self.size = intent.size;
        self.edits = PendingEdits::new(&self.base);
        self.edits.holes.insert(intent.visible, intent.size);
        for (start, end) in intent.punches.iter().copied() {
            self.punch_range(start, end)?;
        }
        for patch in &intent.patches {
            self.spool
                .charge(patch.offset, patch.offset + patch.bytes.len() as u64)?;
            self.spool.write_all_at(&patch.bytes, patch.offset)?;
            self.edits
                .ranges
                .insert(patch.offset, patch.offset + patch.bytes.len() as u64);
            self.edits
                .holes
                .remove(patch.offset, patch.offset + patch.bytes.len() as u64);
        }
        self.edits.attributes = MetadataUpdate {
            mode: (intent.fields & 1 != 0).then_some(intent.metadata.mode),
            uid: (intent.fields & 2 != 0).then_some(intent.metadata.uid),
            gid: (intent.fields & 4 != 0).then_some(intent.metadata.gid),
            atime: (intent.fields & 8 != 0).then_some(intent.metadata.atime),
            mtime: (intent.fields & 16 != 0).then_some(intent.metadata.mtime),
        };
        self.edits.attributes_actor = intent.actor;
        self.edits.resized = intent.resized;
        self.edits.append_generation = intent.append;
        self.edits.resize_ranges = intent.resize_ranges.clone();
        self.edits.changed = true;
        self.metadata = intent.metadata.clone();
        self.persistent = Some(intent.receipt());
        self.persistent_dirty = false;
        Ok(())
    }
}
