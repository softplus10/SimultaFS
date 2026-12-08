//! Serialize only explicit local patches; close never fetches unchanged data.
use super::*;
use crate::volume::persistent_writeback::{self as disk, Intent, Patch, SMALL_FILE_LIMIT};

impl FileSession {
    /// Fsync-backed local checkpoint for eligible dirty generations. Upload and
    /// root publication remain a separate barrier, never acknowledged by this.
    pub fn checkpoint_local(&mut self) -> Result<()> {
        let result = self.checkpoint_local_inner();
        if result.is_err() {
            self.edits.failed_barrier = true;
        }
        // A checkpoint error can occur after bytes entered the working state.
        // Do not expose the pre-acceptance resource variants that FUSE retries
        // automatically (notably O_APPEND would otherwise append twice).
        result.map_err(|e| match e {
            Error::NoSpace => std::io::Error::from_raw_os_error(libc::ENOSPC).into(),
            Error::NoMemory => std::io::Error::from_raw_os_error(libc::ENOMEM).into(),
            other => other,
        })
    }
    fn checkpoint_local_inner(&mut self) -> Result<()> {
        if self.journal_suspended || self.volume.store.is_transaction_view() {
            return Ok(());
        }
        let Some(journal) = self.volume.journal() else {
            return Ok(());
        };
        if !self.edits.changed {
            return self.finish_local_ack();
        }
        if self.size > SMALL_FILE_LIMIT as u64
            || (!self.persistent_dirty && self.persistent.is_some())
        {
            return Ok(());
        }
        disk::marker(&self.base.body)?;
        if self.edits.ranges.len() > 4096 || self.edits.resize_ranges.len() > 4096 {
            return Err(Error::TooLarge);
        }
        if self.base.body.extensions.len() >= crate::format::header::MAX_EXTENSIONS
            && disk::marker(&self.base.body)?.is_none()
        {
            return Err(Error::TooLarge);
        }
        let _memory = self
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
        };
        let owner = match self.persistent_owner {
            Some(id) => id,
            None => {
                let id = crate::crypto::random_uuid()?;
                self.persistent_owner = Some(id);
                id
            }
        };
        let receipt = journal.save(intent, owner)?;
        self.persistent = Some(receipt);
        self.persistent_dirty = false;
        Ok(())
    }
    pub(super) fn finish_local_ack(&mut self) -> Result<()> {
        if let Some(receipt) = self.persistent {
            if disk::marker(&self.base.body)? != Some(receipt.intent) {
                return Err(Error::Conflict);
            }
            self.volume.journal().ok_or(Error::Invalid)?.ack(receipt)?;
            self.persistent = None;
        }
        Ok(())
    }
    pub(in crate::volume) async fn restore_intent(&mut self, intent: Intent) -> Result<()> {
        self.journal_suspended = true;
        self.recovering = true;
        self.prepare().await?;
        if intent.visible < self.size {
            self.resize(intent.visible)?;
        }
        self.resize(intent.size)?;
        for patch in &intent.patches {
            self.write_once(patch.offset, &patch.bytes).await?;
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
        self.journal_suspended = false;
        Ok(())
    }
}
