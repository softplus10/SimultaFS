//! Content history in R and a separately CAS-published GC checkpoint in G.
use super::*;
use crate::format::gc::{self, History, PackDeath, Unlinked};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
#[derive(Debug)]
pub(crate) struct GcContention;
impl std::fmt::Display for GcContention {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("concurrent GC changed the checkpoint")
    }
}
impl std::error::Error for GcContention {}

pub(crate) enum Census<'a> {
    Memory(&'a Checkpoint),
    Disk(&'a Rebuild),
}

pub(crate) fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

impl NamespaceStore {
    pub(crate) fn generation_lower_bound(&self) -> u64 {
        self.inner
            .known_root
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |(s, _)| s.root.generation)
    }
    pub(super) async fn replace_register(&self, snapshot: &Snapshot, root: &Root) -> Result<bool> {
        let mut root = root.clone();
        root.gc.control = snapshot
            .root
            .gc
            .control
            .checked_add(1)
            .ok_or("root control revision overflow")?;
        root.gc.validate(root.generation)?;
        let bytes = wire::seal(
            &self.inner.key,
            &self.inner.fs,
            &self.root_key(),
            &self.inner.suite,
            &root.encode()?,
            true,
        )?;
        let at = Instant::now();
        match self
            .inner
            .base
            .put(&self.root_key(), bytes, Some(&snapshot.etag))
            .await?
        {
            PutResult::Applied(etag) => {
                self.remember_root(
                    Snapshot {
                        root: root.clone(),
                        etag,
                    },
                    at,
                );
                Ok(true)
            }
            PutResult::Conflict => Ok(false),
        }
    }
    pub(crate) fn gc_key(&self, kind: &str, reference: &Reference) -> String {
        self.address(Kind::gc(kind), reference.epoch, reference.id)
    }
    pub(crate) fn seal_gc(&self, name: &str, plain: &[u8]) -> Result<Vec<u8>> {
        // GC records can exceed a metadata page. Use a separately framed AEAD
        // envelope under the same namespace key and name-bound AAD.
        let mut region = crate::crypto::encryption::region(self.inner.suite.clone())?;
        let associated = wire::aad(&self.inner.fs, name, &region)?;
        crate::crypto::encryption::seal(&mut region, &self.inner.key, &associated, plain)?;
        Ok(crate::format::codec::frame(
            b"SMTFSGCE",
            1,
            gc::MAX_RECORD + 1024,
            &wire::Envelope { region },
        )?)
    }
    pub(crate) fn open_gc(&self, name: &str, bytes: &[u8]) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        let envelope: wire::Envelope =
            crate::format::codec::unframe(b"SMTFSGCE", 1, gc::MAX_RECORD + 1024, bytes)?;
        Ok(crate::crypto::encryption::open(
            &envelope.region,
            &self.inner.key,
            &wire::aad(&self.inner.fs, name, &envelope.region)?,
        )?)
    }
    pub(crate) async fn put_gc(&self, kind: &str, plain: Vec<u8>) -> Result<Reference> {
        for _ in 0..8 {
            let reference = Reference {
                attempt: None,
                epoch: self.current_epoch(),
                id: crypto::random_uuid()?,
                len: plain.len() as u32,
            };
            let name = self.gc_key(kind, &reference);
            let bytes = self.seal_gc(&name, &plain)?;
            let epoch = if kind == "rc" {
                use sha2::{Digest, Sha256};
                self.reserve_member(gc::ReservedObject {
                    key: name.clone(),
                    len: bytes.len() as u64,
                    hash: Sha256::digest(&bytes).into(),
                    rc: Some(gc::IndexPage::decode(&plain)?.location()),
                })
                .await?
            } else {
                self.reserve_upload(&name, &bytes).await?
            };
            if let PutResult::Applied(_) = self.inner.base.put_immutable(&name, bytes).await? {
                if kind == "releases" {
                    let next = gc::ReleaseJob::decode(&plain)?.next;
                    self.record_release(name, next.as_ref(), epoch)?;
                }
                return Ok(reference);
            }
        }
        Err("immutable GC record collision".into())
    }
    pub(crate) async fn get_gc(
        &self,
        kind: &str,
        reference: &Reference,
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        reference.validate(gc::MAX_RECORD)?;
        let name = self.gc_key(kind, reference);
        let object = self
            .inner
            .base
            .get_immutable(&name, gc::MAX_RECORD + 1024)
            .await?
            .ok_or("online GC history/manifest missing")?;
        let plain = self.open_gc(&name, &object.bytes)?;
        if plain.len() != reference.len as usize {
            return Err("GC reference length mismatch".into());
        }
        Ok(plain)
    }
    pub(super) async fn append_history(
        &self,
        root: &Root,
        transaction: &Transaction,
    ) -> Result<Reference> {
        let (packs, inodes, deaths, unlinked, retired_snapshots, releases, release_origin) = {
            let stage = transaction.stage.lock().unwrap();
            // The framing byte cap alone can allow more small deltas than
            // the bounded decoder accepts. Never publish an unreadable suffix.
            if stage.rc_packs.len() > gc::MAX_PACK_DELTAS || stage.rc_inodes.len() > gc::MAX_ITEMS {
                return Err(Box::new(TransactionLimit("GC delta entry limit")));
            }
            (
                stage
                    .rc_packs
                    .iter()
                    .map(|(id, (delta, fresh))| (*id, *delta, *fresh))
                    .collect(),
                stage
                    .rc_inodes
                    .iter()
                    .map(|(id, count)| (*id, *count))
                    .collect(),
                stage
                    .deaths
                    .iter()
                    .map(|(pack, (birth, retirement))| PackDeath {
                        pack: *pack,
                        birth: *birth,
                        retirement: *retirement,
                    })
                    .collect(),
                stage
                    .unlinked
                    .iter()
                    .map(|(inode, revision)| Unlinked {
                        inode: *inode,
                        revision: revision.clone(),
                    })
                    .collect(),
                stage.retired_snapshots.clone(),
                stage.releases.clone(),
                stage.release_origin,
            )
        };
        self.put_gc(
            "history",
            History {
                generation: root.generation,
                retired_at: now()?,
                release_origin,
                packs,
                inodes,
                tree: root.tree.clone(),
                previous: root.gc.history.clone(),
                deaths,
                unlinked,
                retired_snapshots,
                releases,
            }
            .encode()?,
        )
        .await
    }
    pub(crate) async fn gc_root(&self) -> Result<(Root, String)> {
        let snapshot = self.snapshot("online_gc").await?;
        Ok((snapshot.root, snapshot.etag))
    }
    pub(super) fn gc_register_key(&self) -> String {
        format!("{}namespace/gc-root", self.inner.prefix)
    }
    pub(crate) async fn gc_register(&self) -> Result<(gc::GcRoot, String)> {
        let key = self.gc_register_key();
        let object = self
            .inner
            .base
            .get(&key, gc::MAX_RECORD + 1024)
            .await?
            .ok_or("GC root missing")?;
        let g = gc::GcRoot::decode(&self.open_gc(&key, &object.bytes)?)?;
        g.validate()?;
        Ok((g, object.etag))
    }
    pub(super) async fn replace_gc(&self, mut g: gc::GcRoot, etag: Option<&str>) -> Result<bool> {
        if etag.is_some() {
            g.revision = g.revision.checked_add(1).ok_or("GC revision overflow")?;
        }
        g.validate()?;
        let key = self.gc_register_key();
        let bytes = self.seal_gc(&key, &g.encode()?)?;
        Ok(matches!(
            self.inner.base.put(&key, bytes, etag).await?,
            PutResult::Applied(_)
        ))
    }

    /// Capture a consistent catalog and history. Content writers keep appending.
    pub(crate) async fn gc_begin(&self) -> Result<Root> {
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            let (gc, _) = self.gc_register().await?;
            if gc.applied > root.gc.floor {
                continue;
            }
            if gc.pending.is_some() {
                return Ok(root);
            }
            if let Some(reference) = &root.gc.scanning {
                if gc.installed.as_ref() == Some(reference) {
                    self.finish_scan(&gc).await?;
                    continue;
                }
                let bytes = match self.get_gc("scans", reference).await {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        // The winner can retire the checkpoint during our GET.
                        if self.gc_root().await?.0.gc.scanning.as_ref() != Some(reference) {
                            continue;
                        }
                        return Err(e);
                    }
                };
                let mut captured = Root::decode(&bytes)?;
                captured.gc.scanning = Some(reference.clone());
                return Ok(captured);
            }
            let old = root.clone();
            // Transactions from older generations cannot publish references
            // after the collector captures its deletion inputs.
            root.gc.floor = root.generation;
            let reference = self.put_gc("scans", root.encode()?).await?;
            root.gc.maintain(now()?, false)?;
            root.gc.scanning = Some(reference);
            if self
                .replace_register(&Snapshot { root: old, etag }, &root)
                .await?
            {
                return Ok(root);
            }
        }
        Err(GcContention.into())
    }
    #[cfg(test)]
    pub(crate) async fn gc_finish_idle(&self, captured: &Root) -> Result<()> {
        self.gc_finish_indexed(captured, &[], usize::MAX)
            .await
            .map(|_| ())
    }
    /// Return true when retired index pages need a separate deletion batch.
    pub(crate) async fn gc_finish_indexed(
        &self,
        captured: &Root,
        additions: &[gc::DeltaRow],
        limit: usize,
    ) -> Result<bool> {
        let Some(reference) = &captured.gc.scanning else {
            return Err(GcContention.into());
        };
        let (mut gc, etag) = self.gc_register().await?;
        if gc.pending.is_some()
            || gc.installed.as_ref() == Some(reference)
            || self.gc_root().await?.0.gc.scanning != captured.gc.scanning
        {
            return Err(GcContention.into());
        }
        let mut keys = BTreeSet::new();
        gc.delta = self
            .edit_delta(gc.delta, gc.applied, additions, &mut keys, limit)
            .await?;
        gc.pending = self
            .deletion_queue(keys, &self.gc_root().await?.0.gc, limit)
            .await?;
        let pending = gc.pending.is_some();
        // Invalidate every outstanding proposal before reopening orphan GC.
        gc.installed = Some(reference.clone());
        if self.replace_gc(gc.clone(), Some(&etag)).await? {
            self.finish_scan(&gc).await?;
            // Leave any retired index pages under the same execution budget
            // as the rest of the online collector.
            return Ok(pending);
        }
        Err(GcContention.into())
    }
    async fn finish_scan(&self, gc: &gc::GcRoot) -> Result<()> {
        for _ in 0..ATTEMPTS {
            let snapshot = self.snapshot("gc_finish").await?;
            let mut root = snapshot.root.clone();
            let Some(r) = &root.gc.scanning else {
                return Ok(());
            };
            if Some(r) != gc.installed.as_ref() {
                return Ok(());
            }
            if gc.applied > root.gc.floor {
                return Err("GC applied beyond floor".into());
            }
            if root.generation == gc.applied {
                root.gc.history = None;
            }
            root.gc.scanning = None;
            root.gc.last_collection = now()?;
            if self.replace_register(&snapshot, &root).await? {
                return Ok(());
            }
        }
        Err(GcContention.into())
    }
    pub(crate) async fn gc_history(
        &self,
        root: &Root,
        limit: usize,
    ) -> Result<Vec<(Reference, History)>> {
        let mut records = Vec::new();
        let mut seen = BTreeSet::new();
        let (gc, _) = self.gc_register().await?;
        if gc.applied > root.gc.floor {
            return Err("GC applied beyond floor".into());
        }
        let mut work = 0_usize;
        let mut next = root.gc.history.clone();
        let mut upper = root.generation;
        // The last previous pointer can name an already deleted delta.
        while upper > gc.applied {
            let reference = next.ok_or("missing GC delta suffix")?;
            if records.len() >= limit || !seen.insert((reference.epoch, reference.id)) {
                return Err("GC history limit/cycle".into());
            }
            let record = History::decode(&self.get_gc("history", &reference).await?)?;
            if record.generation != upper - 1 {
                return Err("GC history generation order".into());
            }
            // Bound the deferred work accumulated across the entire suffix.
            work = work
                .saturating_add(record.retired_snapshots.len())
                .saturating_add(record.unlinked.len())
                .saturating_add(record.releases.len());
            if work > limit {
                return Err("GC history work limit".into());
            }
            upper = record.generation;
            next = record.previous.clone();
            records.push((reference, record));
        }
        Ok(records)
    }
    pub(crate) async fn gc_install(
        &self,
        root: &Root,
        index: &Checkpoint,
        keys: &BTreeSet<String>,
    ) -> Result<bool> {
        let scan = root
            .gc
            .scanning
            .as_ref()
            .ok_or("GC plan requires a durable scan checkpoint")?;
        // Read G before checking R. Every path closing R also changes G, so
        // even a delayed installer cannot publish a page after epoch closure.
        let (mut gc, etag) = self.gc_register().await?;
        let active = self.gc_root().await?.0.gc;
        if gc.revision != index.revision
            || gc.installed.as_ref() == Some(scan)
            || gc.pending.is_some()
            || index.applied < gc.applied
            || index.applied > root.gc.floor
            || active.scanning != root.gc.scanning
        {
            return Ok(false);
        }
        let mut keys = keys.clone();
        let (rc, pinned) = self.write_rc(index, &mut keys).await?;
        gc.rc = Some(rc);
        gc.pinned = pinned;
        gc.delta = self
            .edit_delta(
                gc.delta,
                index.applied,
                &index.delta_additions,
                &mut keys,
                index.limit,
            )
            .await?;
        gc.pending = self.deletion_queue(keys, &active, index.limit).await?;
        gc.applied = index.applied;
        gc.installed = Some(scan.clone());
        if gc.pending.is_none() {
            gc.cleaned = gc.applied;
        }
        if !self.replace_gc(gc.clone(), Some(&etag)).await? {
            return Ok(false);
        }
        self.finish_scan(&gc).await?;
        Ok(true)
    }
    async fn deletion_queue(
        &self,
        keys: BTreeSet<String>,
        active: &gc::State,
        limit: usize,
    ) -> Result<Option<Reference>> {
        if keys.len() > limit {
            return Err("GC deletion queue size".into());
        }
        // Open batches have never been handed off by orphan GC. Their
        // reservations still cover these objects, including replaced RC
        // pages. An early DELETE could allow reuse under a delayed retry.
        let mut ready = Vec::new();
        for key in keys {
            match self.retirement_epoch(&key) {
                Some(e) if e <= active.closed_epoch => ready.push(key),
                Some(e) if e <= active.current_epoch => continue,
                _ => return Err("GC deletion queue key".into()),
            }
        }
        let mut pending = None;
        for batch in ready.chunks(256).rev() {
            pending = Some(
                self.put_gc(
                    "deletions",
                    gc::Deletions {
                        next: pending,
                        keys: batch.to_vec(),
                    }
                    .encode()?,
                )
                .await?,
            );
        }
        Ok(pending)
    }
    #[cfg(test)]
    pub(crate) async fn gc_resume(&self, limit: usize) -> Result<usize> {
        Ok(self.gc_resume_batch(limit, limit).await?.0)
    }

    /// Validate a new queue in full before its first DELETE. Subsequent batches
    /// can trust the authenticated size of the immutable suffix. Only G's CAS
    /// acknowledges progress, so a crash can replay the same keys.
    pub(crate) async fn gc_resume_batch(
        &self,
        limit: usize,
        budget: usize,
    ) -> Result<(usize, bool)> {
        if budget == 0 {
            return Err("empty deletion batch".into());
        }
        let (mut gc, etag) = self.gc_register().await?;
        self.finish_scan(&gc).await?;
        let Some(head) = gc.pending.take() else {
            return Ok((0, false));
        };
        let closed_epoch = self.gc_root().await?.0.gc.closed_epoch;
        let mut next = Some(head.clone());
        let mut verified = None;
        let mut count = 0usize;
        let mut last = None;
        let mut remainder = None;
        let mut seen = BTreeSet::new();
        let mut keys = BTreeSet::new();
        while let Some(reference) = next {
            if seen.len() >= limit || !seen.insert((reference.epoch, reference.id)) {
                return Err("GC manifest limit/cycle".into());
            }
            let bytes = match self.get_gc("deletions", &reference).await {
                Ok(bytes) => bytes,
                Err(e) => {
                    // Only the winner clears pending and frees manifest pages.
                    // A missing page in the current manifest is still fatal.
                    if self.gc_register().await?.0.pending.as_ref() != Some(&head) {
                        return Ok((0, true));
                    }
                    return Err(e);
                }
            };
            let (remaining, record) = gc::Deletions::decode_resume(&bytes)?;
            if let Some(n) = remaining {
                if count != 0 || n > limit as u64 {
                    return Err("GC invalid deletion queue size".into());
                }
                verified = Some(n as usize);
            }
            if record.keys.is_empty() || record.keys.len() > 256 {
                return Err("GC invalid deletion page".into());
            }
            count = count
                .checked_add(record.keys.len())
                .ok_or("GC manifest overflow")?;
            if count > limit
                || verified.is_some_and(|n| count > n || (count == n) != record.next.is_none())
            {
                return Err("GC invalid deletion count".into());
            }
            // deletion_queue emits strictly ordered unique keys. One boundary
            // key suffices to check duplicates across pages during preflight.
            for key in &record.keys {
                if self.retirement_epoch(key).is_none_or(|e| e > closed_epoch)
                    || last.as_ref().is_some_and(|prev| prev >= key)
                {
                    return Err("GC invalid deletion manifest".into());
                }
                last = Some(key.clone());
            }
            let take = record.keys.len().min(budget - keys.len());
            keys.extend(record.keys[..take].iter().cloned());
            next = record.next.clone();
            if take < record.keys.len() && remainder.is_none() {
                // Even on a page boundary copy just the next head, never the tail.
                remainder = Some(gc::Deletions {
                    keys: record.keys[take..].to_vec(),
                    next: record.next,
                });
                if verified.is_some() {
                    break;
                }
            }
        }
        if let Some(rest) = remainder {
            let left = verified.unwrap_or(count) - keys.len();
            gc.pending = Some(
                self.put_gc("deletions", rest.encode_resume(left as u64)?)
                    .await?,
            );
        }
        // The durable fence and manifest are installed before the first DELETE.
        // Unique immutable names cannot be republished after this fence.
        let mut jobs = tokio::task::JoinSet::new();
        // A local WAL pack is published as a logical revision. Retire
        // the binding before acknowledging G. Its physical revision is
        // collected by the usual metadata delta, including snapshot pins.
        let bindings: Vec<_> = keys.iter().filter(|k| self.journal_pack(k)).collect();
        for chunk in bindings.chunks(128) {
            let tx = self.begin().await?;
            // A stalled worker can wake up after a peer drained this queue
            // and a writer reused a logical ID. Fence this exact R snapshot
            // before reading G and never rebase a deletion onto a new binding.
            tx.require_unchanged_root();
            if self.gc_register().await?.0.pending.as_ref() != Some(&head) {
                return Ok((0, true));
            }
            for key in chunk {
                if let Some(object) = tx
                    .get(
                        key,
                        crate::format::data_chunk::SMALL_PACK_WIRE_LIMIT as usize,
                    )
                    .await?
                {
                    tx.delete_checked(key, &object.etag).await?;
                }
            }
            if !self.commit(&tx).await? {
                return Err(GcContention.into());
            }
        }
        for key in keys.iter().filter(|k| !self.journal_pack(k)) {
            let base = self.inner.base.clone();
            let key = key.clone();
            jobs.spawn(async move { base.delete(&key).await });
            if jobs.len() >= 4 {
                jobs.join_next().await.unwrap()??;
            }
        }
        while let Some(result) = jobs.join_next().await {
            result??;
        }
        let more = gc.pending.is_some();
        if !more {
            gc.cleaned = gc.applied;
        }
        if !self.replace_gc(gc, Some(&etag)).await? {
            return Ok((0, true));
        }
        self.gc_forget_seals(&keys).await;
        // Manifest pages can still be in the open epoch. Their reservations
        // take responsibility until that epoch has been closed by R.
        Ok((keys.len(), more))
    }
    /// Remove terminal fences only after the manifest or the reservation
    /// sweep confirms physical retirement. A cleanup failure retains a small
    /// safe fence for the exclusive offline sweep.
    pub(super) async fn gc_forget_seals(&self, keys: &BTreeSet<String>) {
        let packs: Vec<_> = keys
            .iter()
            .filter_map(|key| self.pack_id(key))
            .map(|id| {
                format!(
                    "{}shared-packs/{}",
                    self.inner.prefix,
                    uuid::Uuid::from_bytes(id).simple()
                )
            })
            .collect();
        let progress: Vec<_> = keys
            .iter()
            .filter_map(|k| match self.parse_address(k) {
                Some((Kind::Release, epoch, id)) => Some(format!(
                    "{}gc/releases/{}/{}",
                    self.inner.prefix,
                    epoch,
                    uuid::Uuid::from_bytes(id).simple()
                )),
                _ => None,
            })
            .collect();
        let result: Result<()> = async {
            for group in progress.chunks(128) {
                for _ in 0..ATTEMPTS {
                    let tx = self.begin().await?;
                    for key in group {
                        if let Some(object) = tx.get(key, 4096).await? {
                            let cursor: Option<Reference> = crate::format::codec::unframe(
                                b"SMTFSGCP",
                                1,
                                4096,
                                &self.open_gc(key, &object.bytes)?,
                            )?;
                            if cursor.is_none() {
                                tx.delete_checked(key, &object.etag).await?;
                            }
                        }
                    }
                    if self.commit(&tx).await? {
                        break;
                    }
                }
            }
            for group in packs.chunks(256) {
                let mut done = false;
                for _ in 0..ATTEMPTS {
                    let tx = self.begin().await?;
                    for key in group {
                        let Some(object) = tx.get(key, gc::MAX_RECORD + 1024).await? else {
                            continue;
                        };
                        let pack = gc::SharedPack::decode(&self.open_gc(key, &object.bytes)?)?;
                        if pack.sealed && pack.inodes.is_empty() {
                            tx.delete_checked(key, &object.etag).await?;
                        }
                    }
                    if self.commit(&tx).await? {
                        done = true;
                        break;
                    }
                }
                if !done {
                    return Err("GC seal cleanup CAS budget exhausted".into());
                }
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            log::warn!("data collection completed; sealed metadata retained: {e}");
        }
    }
    fn retirement_epoch(&self, key: &str) -> Option<u64> {
        // A journal binding is removed by namespace CAS, not object DELETE.
        if self.journal_pack(key) {
            return Some(0);
        }
        let (kind, epoch, _) = self.parse_address(key)?;
        match kind {
            Kind::Journal
            | Kind::Value
            | Kind::Page
            | Kind::History
            | Kind::Scan
            | Kind::Release
            | Kind::Pack
            | Kind::Rc => Some(epoch),
            _ => None,
        }
    }
    /// Exclusive repair. Keep the old history reachable until G has installed
    /// the census. A crash after that CAS leaves a harmless consumed tail.
    pub(crate) async fn reset_checkpoint(
        &self,
        root: Root,
        etag: String,
        index: Census<'_>,
    ) -> Result<()> {
        let (mut gc, g_etag) = self.gc_register().await?;
        let (rc, pinned) = match index {
            Census::Memory(index) => self.write_rc(index, &mut BTreeSet::new()).await?,
            Census::Disk(db) => self.rebuild_roots(db).await?,
        };
        let mut snapshot = Snapshot { root, etag };
        let mut fenced = snapshot.root.clone();
        fenced.gc.floor = fenced.generation;
        fenced.gc.close_all_epochs(now()?)?;
        for _ in 0..ATTEMPTS {
            if self.replace_register(&snapshot, &fenced).await? {
                let current = self.snapshot("offline_gc").await?;
                if current.root.generation != fenced.generation
                    || current.root.tree != fenced.tree
                    || current.root.gc.control != snapshot.root.gc.control + 1
                {
                    break;
                }
                snapshot = current;
                gc.applied = fenced.generation;
                gc.cleaned = gc.applied;
                gc.rc = Some(rc);
                gc.pinned = pinned;
                gc.pending = None;
                gc.delta = None;
                gc.installed = fenced.gc.scanning.clone();
                if !self.replace_gc(gc, Some(&g_etag)).await? {
                    break;
                }
                fenced.gc.scanning = None;
                fenced.gc.history = None;
                if self.replace_register(&snapshot, &fenced).await? {
                    return Ok(());
                }
                break;
            }
            if self.gc_root().await?.1 != snapshot.etag {
                break;
            }
        }
        Err("offline GC root reset conflicted".into())
    }
}
