//! Immutable history and collector ownership controlled by the namespace root.
use super::*;
use crate::format::gc::{self, History, PackDeath, Unlinked};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub(crate) fn now() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}

impl NamespaceStore {
    pub(crate) async fn gc_activity(&self) -> tokio::sync::OwnedMutexGuard<()> {
        self.inner.gc_run.clone().lock_owned().await
    }

    pub(crate) async fn gc_claim(&self, id: [u8; 16]) -> Result<()> {
        for _ in 0..ATTEMPTS {
            let snapshot = self.snapshot("gc_claim").await?;
            let clock = now()?;
            if snapshot.root.gc.worker.as_ref().is_some_and(|worker| {
                worker.id != id && worker.expires.saturating_add(gc::CLOCK_MARGIN) >= clock
            }) {
                return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock).into());
            }
            let mut root = snapshot.root.clone();
            root.gc.worker = Some(gc::Worker {
                id,
                expires: clock.saturating_add(gc::LEASE_SECONDS),
            });
            if self.replace_register(&snapshot, &root).await? {
                return Ok(());
            }
        }
        Err("GC worker acquisition CAS budget exhausted".into())
    }

    pub(crate) async fn release_gc_worker(&self, id: [u8; 16]) -> Result<()> {
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            if root.gc.worker.as_ref().map(|w| w.id) != Some(id) {
                return Ok(());
            }
            let old = root.clone();
            root.gc.worker = None;
            if self
                .replace_register(&Snapshot { root: old, etag }, &root)
                .await?
            {
                return Ok(());
            }
        }
        Err("GC worker release CAS budget exhausted".into())
    }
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
        format!(
            "{}namespace/{kind}/{}",
            self.inner.prefix,
            uuid::Uuid::from_bytes(reference.id).simple()
        )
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
        let reference = Reference {
            id: crypto::random_uuid()?,
            len: plain.len() as u32,
        };
        let name = self.gc_key(kind, &reference);
        let bytes = self.seal_gc(&name, &plain)?;
        match self.inner.base.put_immutable(&name, bytes).await? {
            PutResult::Applied(_) => Ok(reference),
            PutResult::Conflict => Err("immutable GC record collision".into()),
        }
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
        let (deaths, unlinked, retired_snapshots, releases) = {
            let stage = transaction.stage.lock().unwrap();
            (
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
            )
        };
        self.put_gc(
            "history",
            History {
                generation: root.generation,
                retired_at: now()?,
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
    /// Rotate the active append chain by one short control CAS. Writers append
    /// to the new chain while the persistent captured tree/archives are scanned.
    /// Another collector can resume this exact checkpoint after process failure.
    pub(crate) async fn gc_begin(&self, id: [u8; 16]) -> Result<Root> {
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            let clock = now()?;
            if root
                .gc
                .worker
                .as_ref()
                .is_none_or(|worker| worker.id != id || worker.expires < clock)
            {
                return Err(std::io::Error::from(std::io::ErrorKind::WouldBlock).into());
            }
            let old = root.clone();
            root.gc.worker = Some(gc::Worker {
                id,
                expires: clock.saturating_add(gc::LEASE_SECONDS),
            });
            if let Some(reference) = &root.gc.scanning {
                let mut captured = Root::decode(&self.get_gc("scans", reference).await?)?;
                captured.gc.scanning = Some(reference.clone());
                captured.gc.worker = root.gc.worker.clone();
                if self
                    .replace_register(&Snapshot { root: old, etag }, &root)
                    .await?
                {
                    return Ok(captured);
                }
                continue;
            }
            if root.gc.pending.is_some() {
                return Err("finish pending GC manifest before capturing a scan".into());
            }
            if let Some(head) = root.gc.history.take() {
                root.gc.archives.push(head);
            }
            // Transactions from older generations cannot publish references
            // after the collector captures its deletion inputs.
            root.gc.floor = root.generation;
            let reference = self.put_gc("scans", root.encode()?).await?;
            root.gc.scanning = Some(reference);
            if self
                .replace_register(&Snapshot { root: old, etag }, &root)
                .await?
            {
                return Ok(root);
            }
        }
        Err("GC capture CAS budget exhausted".into())
    }
    pub(crate) async fn gc_finish_idle(&self, captured: &Root) -> Result<()> {
        let Some(reference) = &captured.gc.scanning else {
            return Ok(());
        };
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            if root.gc.scanning.as_ref() != Some(reference)
                || root.gc.worker.as_ref().map(|w| w.id)
                    != captured.gc.worker.as_ref().map(|w| w.id)
            {
                return Ok(());
            }
            let old = root.clone();
            root.gc.scanning = None;
            root.gc.last_collection = now()?;
            if self
                .replace_register(&Snapshot { root: old, etag }, &root)
                .await?
            {
                self.inner
                    .base
                    .delete(&self.gc_key("scans", reference))
                    .await?;
                return Ok(());
            }
        }
        Err("GC checkpoint close contention".into())
    }
    pub(crate) async fn gc_history(
        &self,
        root: &Root,
        limit: usize,
    ) -> Result<Vec<(Reference, History)>> {
        let mut records = Vec::new();
        let mut seen = BTreeSet::new();
        for head in root.gc.history.iter().chain(&root.gc.archives) {
            let mut next = Some(head.clone());
            let mut upper = root.generation;
            while let Some(reference) = next {
                if records.len() >= limit || !seen.insert(reference.id) {
                    return Err("GC history limit/cycle".into());
                }
                let record = History::decode(&self.get_gc("history", &reference).await?)?;
                if record.generation >= upper {
                    return Err("GC history generation order".into());
                }
                upper = record.generation;
                next = record.previous.clone();
                records.push((reference, record));
            }
        }
        records.sort_by_key(|(_, h)| std::cmp::Reverse(h.generation));
        if records
            .windows(2)
            .any(|r| r[0].1.generation == r[1].1.generation)
        {
            return Err("GC duplicate generation".into());
        }
        Ok(records)
    }
    pub(crate) async fn gc_mark_tree(
        &self,
        tree: &Reference,
        marked: &mut BTreeSet<String>,
        visited: &mut BTreeMap<[u8; 16], u32>,
        limit: usize,
        protected: Option<&BTreeMap<[u8; 16], u32>>,
    ) -> Result<()> {
        let mut local = BTreeSet::new();
        let mut todo = vec![(tree.clone(), vec![])];
        while let Some((r, path)) = todo.pop() {
            if !local.insert(r.id) {
                return Err("GC repeated metadata page".into());
            }
            if let Some(len) = protected.and_then(|p| p.get(&r.id)) {
                if *len != r.len {
                    return Err("GC protected page length mismatch".into());
                }
                self.page(&r, &path).await?;
                continue;
            }
            if let Some(len) = visited.get(&r.id) {
                if *len != r.len {
                    return Err("GC shared metadata page length".into());
                }
                self.page(&r, &path).await?;
                continue;
            }
            if marked.len() >= limit || visited.len() >= limit {
                return Err("GC metadata mark limit".into());
            }
            let page = self.page(&r, &path).await?;
            visited.insert(r.id, r.len);
            marked.insert(self.page_key(&r));
            match page.as_ref() {
                Page::Branch(children) => {
                    todo.extend(children.iter().map(|c| (c.page.clone(), c.context())))
                }
                Page::Leaf(entries) => {
                    for e in entries {
                        if e.inline.is_empty() {
                            if marked.len() >= limit {
                                return Err("GC metadata mark limit".into());
                            }
                            marked.insert(self.value_key(&e.key, &e.value));
                        }
                    }
                }
            }
        }
        Ok(())
    }
    pub(crate) async fn gc_install(
        &self,
        root: &Root,
        records: &[History],
        keys: &BTreeSet<String>,
    ) -> Result<bool> {
        if root.gc.scanning.is_none() {
            return Err("GC plan requires a durable scan checkpoint".into());
        }
        let (latest, _) = self.gc_root().await?;
        if latest.gc.scanning != root.gc.scanning || latest.gc.archives != root.gc.archives {
            return Ok(false);
        }
        let mut previous = None;
        for record in records.iter().rev() {
            let mut record = record.clone();
            record.previous = previous;
            previous = Some(self.put_gc("history", record.encode()?).await?);
        }
        let mut pending = None;
        let keys: Vec<_> = keys.iter().cloned().collect();
        for batch in keys.chunks(256).rev() {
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
        // Preserve foreground commits while installing the captured plan.
        for _ in 0..ATTEMPTS {
            let (fresh, etag) = self.gc_root().await?;
            let clock = now()?;
            if fresh
                .gc
                .worker
                .as_ref()
                .filter(|w| w.expires >= clock)
                .map(|w| w.id)
                != root.gc.worker.as_ref().map(|w| w.id)
                || fresh.gc.scanning != root.gc.scanning
                || fresh.gc.archives != root.gc.archives
                || fresh.gc.pending.is_some()
                || fresh.gc.floor != root.gc.floor
            {
                return Ok(false);
            }
            let mut updated = fresh.clone();
            updated.gc.archives = previous.clone().into_iter().collect();
            updated.gc.scanning = None;
            updated.gc.last_collection = clock;
            updated.gc.pending = pending.clone();
            if self
                .replace_register(&Snapshot { root: fresh, etag }, &updated)
                .await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
    pub(crate) async fn gc_resume(&self, limit: usize) -> Result<usize> {
        let (root, _) = self.gc_root().await?;
        let Some(head) = root.gc.pending else {
            return Ok(0);
        };
        let mut next = Some(head.clone());
        let mut manifests = Vec::new();
        let mut seen = BTreeSet::new();
        let mut keys = BTreeSet::new();
        while let Some(reference) = next {
            if manifests.len() >= limit || !seen.insert(reference.id) {
                return Err("GC manifest limit/cycle".into());
            }
            let record = gc::Deletions::decode(&self.get_gc("deletions", &reference).await?)?;
            for key in record.keys {
                if !self.safe_gc_key(&key) || !keys.insert(key) || keys.len() > limit {
                    return Err("GC invalid deletion manifest".into());
                }
            }
            next = record.next;
            manifests.push(self.gc_key("deletions", &reference));
        }
        // The durable fence and manifest are installed before the first DELETE.
        // Unique immutable names cannot be republished after this fence.
        let mut jobs = tokio::task::JoinSet::new();
        for key in &keys {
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
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            if root.gc.pending.as_ref() != Some(&head) {
                self.gc_forget_seals(&keys).await;
                return Ok(keys.len());
            }
            let old = root.clone();
            root.gc.pending = None;
            if self
                .replace_register(&Snapshot { root: old, etag }, &root)
                .await?
            {
                self.gc_forget_seals(&keys).await;
                // Failure here can leak an unreferenced manifest, never data.
                for key in manifests {
                    self.inner.base.delete(&key).await?;
                }
                return Ok(keys.len());
            }
        }
        Err("GC completion CAS budget exhausted; manifest retained".into())
    }
    /// Once the deletion manifest is retired, its sealed empty logical records
    /// can also disappear. UUID names are never reused, and all pre-retirement
    /// source views were fenced before physical deletion. A cleanup failure
    /// retains a small safe fence for the exclusive orphan sweep.
    async fn gc_forget_seals(&self, keys: &BTreeSet<String>) {
        let packs: Vec<_> = keys
            .iter()
            .filter_map(|key| key.strip_prefix(&format!("{}packs/", self.inner.prefix)))
            .map(|id| format!("{}shared-packs/{id}", self.inner.prefix))
            .collect();
        let progress: Vec<_> = keys
            .iter()
            .filter_map(|key| {
                key.strip_prefix(&format!("{}namespace/releases/", self.inner.prefix))
            })
            .map(|id| format!("{}gc/releases/{id}", self.inner.prefix))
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
    fn safe_gc_key(&self, key: &str) -> bool {
        let Some(key) = key.strip_prefix(&self.inner.prefix) else {
            return false;
        };
        let uuid = |s: &str| {
            s.len() == 32
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        if let Some(rest) = key.strip_prefix("namespace/objects/") {
            return rest.rsplit_once('.').is_some_and(|(name, id)| {
                uuid(id)
                    && name.len() <= 1024
                    && name
                        .split('/')
                        .all(|c| !c.is_empty() && c != "." && c != "..")
            });
        }
        [
            "namespace/pages/",
            "namespace/history/",
            "namespace/scans/",
            "namespace/releases/",
            "packs/",
        ]
        .iter()
        .any(|prefix| key.strip_prefix(prefix).is_some_and(uuid))
    }
    /// Exclusive offline maintenance discards retired history.
    pub(crate) async fn discard_history_offline(&self) -> Result<()> {
        for _ in 0..ATTEMPTS {
            let (mut root, etag) = self.gc_root().await?;
            let old = root.clone();
            // Preserve current snapshot-only lifetimes without retaining metadata
            // trees that the exclusive sweep is about to remove.
            let mut retained = Vec::new();
            if let Some(tree) = &root.tree {
                let frozen = self.frozen(tree.clone());
                for (_, mut record) in self.gc_history(&root, usize::MAX).await? {
                    let mut deaths = Vec::new();
                    for death in record.deaths {
                        let key = format!(
                            "{}shared-packs/{}",
                            self.inner.prefix,
                            uuid::Uuid::from_bytes(death.pack).simple()
                        );
                        if let Some(object) = frozen.get(&key, gc::MAX_RECORD + 1024).await? {
                            let pack = gc::SharedPack::decode(&self.open_gc(&key, &object.bytes)?)?;
                            if pack.inodes.is_empty() && pack.retirement == Some(death.retirement) {
                                deaths.push(death);
                            }
                        }
                    }
                    record.tree = None;
                    record.unlinked.clear();
                    record.retired_snapshots.clear();
                    record.releases.clear();
                    record.deaths = deaths;
                    if !record.deaths.is_empty() {
                        retained.push(record);
                    }
                }
            }
            let mut history = None;
            for mut record in retained.into_iter().rev() {
                record.previous = history;
                history = Some(self.put_gc("history", record.encode()?).await?);
            }
            root.gc = gc::State {
                history,
                floor: root.generation,
                ..Default::default()
            };
            if self
                .replace_register(&Snapshot { root: old, etag }, &root)
                .await?
            {
                return Ok(());
            }
        }
        Err("offline GC root reset conflicted".into())
    }
}
