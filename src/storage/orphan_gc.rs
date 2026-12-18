//! Collect abandoned uploads from authenticated reservations. Only the closed
//! epoch fences first publication. Object age alone is never a deletion proof.
use super::*;
use crate::format::gc::{self, Deferral, DeferredEpoch, Reservation};

enum Inventory {
    Complete(BTreeMap<String, Reservation>),
    OverBudget(u64),
}

impl DeferredEpoch {
    fn due(self, now: u64, limit: usize) -> bool {
        match self.reason {
            Deferral::Mismatch { retry_at, .. } => now >= retry_at,
            Deferral::BudgetExceeded { min_members } => limit as u64 >= min_members,
        }
    }
}

fn mismatch_retry(previous: Option<Deferral>, now: u64) -> Deferral {
    let failures = match previous {
        Some(Deferral::Mismatch { failures, .. }) => failures.saturating_add(1),
        _ => 1,
    };
    let factor = 2u64.saturating_pow(u32::from(failures - 1));
    let delay = 300u64.saturating_mul(factor).min(86_400);
    Deferral::Mismatch {
        failures,
        retry_at: now.saturating_add(delay),
    }
}

#[derive(Debug, Default)]
pub struct OrphanGcReport {
    /// At most one nonempty epoch per batch. Progress can include deferrals.
    pub epoch: Option<u64>,
    pub more_epochs: bool,
    pub cleaned_epoch: u64,
    pub deferred_epochs: Vec<DeferredEpoch>,
    /// The selected inventory was incomplete. No member or log was deleted.
    pub budget_min_members: Option<u64>,
    pub deferred_index_full: bool,
    pub logs: usize,
    pub expired_logs: usize,
    pub adopted: usize,
    pub marked: usize,
    pub absent: usize,
    pub mismatched: usize,
    pub candidate_objects: usize,
    pub candidate_logs: usize,
    pub deleted_objects: usize,
    pub deleted_logs: usize,
    /// The collector could not establish a stable GC checkpoint.
    pub deferred: bool,
}

impl NamespaceStore {
    fn epoch_prefix(&self, epoch: u64) -> String {
        format!(
            "{}namespace/reservations/{}/",
            self.inner.prefix,
            self.cohort(epoch)
        )
    }

    /// This LIST is a scheduling hint only. Concurrent uploads can overshoot
    /// the target. Never use a partial listing to authorize a deletion.
    async fn at_log_target(&self, epoch: u64) -> Result<bool> {
        let prefix = self.epoch_prefix(epoch);
        let mut left = self.target_objects;
        let mut next: Option<String> = None;
        loop {
            let page = self.inner.base.list_page(&prefix, next.as_deref()).await?;
            if page.objects.is_empty() && page.next.is_some() {
                return Err("empty reservation listing page with continuation".into());
            }
            left = left.saturating_sub(page.objects.len() as u64);
            if left == 0 {
                return Ok(true);
            }
            let Some(token) = page.next else {
                return Ok(false);
            };
            if token.is_empty() || next.as_ref() == Some(&token) {
                return Err("invalid reservation continuation".into());
            }
            next = Some(token);
        }
    }

    /// Complete listing before deleting anything. Some gateways paginate by offset.
    async fn reservation_inventory(
        &self,
        limit: usize,
        epoch: u64,
        report: &mut OrphanGcReport,
    ) -> Result<Inventory> {
        let prefix = self.epoch_prefix(epoch);
        let mut logs = BTreeMap::new();
        let mut remaining = limit;
        let mut next: Option<String> = None;
        loop {
            let page = self.inner.base.list_page(&prefix, next.as_deref()).await?;
            if page.objects.is_empty() && page.next.is_some() {
                return Err("empty reservation listing page with continuation".into());
            }
            report.logs = report
                .logs
                .checked_add(page.objects.len())
                .ok_or("reservation log count overflow")?;
            // Bound both concurrent control GETs and decoded log buffers.
            for chunk in page.objects.chunks(4) {
                let mut jobs = tokio::task::JoinSet::new();
                for object in chunk {
                    if self
                        .log_epoch(&object.key)
                        .ok_or("invalid reservation address")?
                        != epoch
                    {
                        return Err("reservation outside selected epoch".into());
                    }
                    let owner = self.clone();
                    let key = object.key.clone();
                    jobs.spawn(async move {
                        let batch = owner.get_reservation(&key).await?;
                        Ok::<_, ConnectionError>((key, batch))
                    });
                }
                while let Some(result) = jobs.join_next().await {
                    let (key, batch) = result??;
                    if batch.members.len() > remaining {
                        // Drop partial inventories before any ownership checks or DELETEs.
                        let min = (limit - remaining) as u64 + batch.members.len() as u64;
                        return Ok(Inventory::OverBudget(min));
                    }
                    remaining -= batch.members.len();
                    if logs.insert(key, batch).is_some() {
                        return Err("duplicate reservation listing".into());
                    }
                }
            }
            let Some(token) = page.next else { break };
            if token.is_empty() || next.as_ref() == Some(&token) {
                return Err("invalid reservation continuation".into());
            }
            next = Some(token);
        }
        Ok(Inventory::Complete(logs))
    }

    /// Discover stragglers without fetching or keeping the log bodies. Rotate
    /// the starting point so one quarantined cohort cannot hide other logs.
    async fn discover_epoch(
        &self,
        checkpoint: &gc::GcRoot,
        skip: Option<u64>,
        limit: usize,
        report: &mut OrphanGcReport,
    ) -> Result<Option<u64>> {
        let prefix = format!("{}namespace/reservations/", self.inner.prefix);
        let closed = checkpoint.cleaned_epoch;
        let pivot = u64::from_le_bytes(crypto::random_array()?) % closed.max(1);
        // Persistent mismatches must not hide late logs. Include the recorded
        // epochs even when their last log was removed before a failed G CAS.
        let mut best = None;
        let now = online_gc::now()?;
        let mut retry = None;
        for entry in &checkpoint.deferred_epochs {
            if Some(entry.epoch) != skip && entry.due(now, limit) {
                report.more_epochs |= retry.is_some();
                let rank = (entry.epoch <= pivot, entry.epoch);
                retry = Some(retry.map_or(rank, |old| rank.min(old)));
            }
        }
        if checkpoint.deferred_epochs.len() as u64 == closed && closed != 0 {
            return Ok(retry.map(|(_, epoch)| epoch));
        }
        let mut next: Option<String> = None;
        let mut count = 0usize;
        loop {
            let page = self.inner.base.list_page(&prefix, next.as_deref()).await?;
            if page.objects.is_empty() && page.next.is_some() {
                return Err("empty reservation listing page with continuation".into());
            }
            count = count
                .checked_add(page.objects.len())
                .ok_or("reservation log count overflow")?;
            for object in page.objects {
                let epoch = self
                    .log_epoch(&object.key)
                    .ok_or("invalid reservation address")?;
                if epoch <= closed
                    && Some(epoch) != skip
                    && checkpoint
                        .deferred_epochs
                        .binary_search_by_key(&epoch, |e| e.epoch)
                        .is_err()
                {
                    if retry.is_some() || best.is_some_and(|(_, e)| e != epoch) {
                        report.more_epochs = true;
                    }
                    let rank = (epoch <= pivot, epoch);
                    best = Some(best.map_or(rank, |old| rank.min(old)));
                }
            }
            let Some(token) = page.next else { break };
            if token.is_empty() || next.as_ref() == Some(&token) {
                return Err("invalid reservation continuation".into());
            }
            next = Some(token);
        }
        if best.is_none() && retry.is_none() {
            report.logs = count
        }
        Ok(best.or(retry).map(|(_, epoch)| epoch))
    }

    #[cfg(test)]
    pub(crate) async fn tick_epoch(&self) {
        let started = self.gc_root().await.unwrap().0.gc.epoch_started;
        self.orphan_snapshot(started + gc::EPOCH_GRACE_SECONDS, true, false)
            .await
            .unwrap()
            .expect("no active GC");
    }

    #[cfg(test)]
    pub(crate) async fn close_uploads(&self) {
        self.tick_epoch().await;
        self.tick_epoch().await;
    }

    /// Never modify the epoch under an active scan or pending deletion plan.
    /// A losing CAS must re-read both the winning root and its maintenance state.
    async fn orphan_snapshot(
        &self,
        now: u64,
        delete: bool,
        probe: bool,
    ) -> Result<Option<Snapshot>> {
        let mut counted = None;
        for _ in 0..ATTEMPTS {
            let current = self.snapshot("orphan_gc").await?;
            let gc = &current.root.gc;
            if gc.scanning.is_some() || self.gc_register().await?.0.pending.is_some() {
                return Ok(None);
            }
            let mut root = current.root.clone();
            if !delete {
                return Ok(Some(current));
            }
            let age = now.saturating_sub(gc.epoch_started);
            let full = if probe && (gc::EPOCH_PROBE_SECONDS..gc::EPOCH_MAX_SECONDS).contains(&age) {
                if let Some((epoch, full)) = counted
                    && epoch == gc.current_epoch
                {
                    full
                } else {
                    let full = self.at_log_target(gc.current_epoch).await?;
                    counted = Some((gc.current_epoch, full));
                    full
                }
            } else {
                false
            };
            if !root.gc.maintain(now, full)? {
                return Ok(Some(current));
            }
            self.replace_register(&current, &root).await?;
        }
        Err("orphan GC epoch closure retry budget exhausted".into())
    }

    pub(crate) async fn probe_epoch(&self, now: u64) -> Result<()> {
        self.orphan_snapshot(now, true, true).await?;
        Ok(())
    }

    pub(crate) async fn collect_orphans(
        &self,
        delete: bool,
        limit: usize,
    ) -> Result<OrphanGcReport> {
        self.orphan_batch(delete, limit, None, true).await
    }

    pub(crate) async fn orphan_batch(
        &self,
        delete: bool,
        limit: usize,
        rediscover: Option<u64>,
        probe: bool,
    ) -> Result<OrphanGcReport> {
        if limit == 0 {
            return Err("empty reservation inventory budget".into());
        }
        let mut report = OrphanGcReport::default();
        let Some(snapshot) = self
            .orphan_snapshot(online_gc::now()?, delete, probe)
            .await?
        else {
            report.deferred = true;
            return Ok(report);
        };
        let closed_epoch = snapshot.root.gc.closed_epoch;
        let (checkpoint, etag) = self.gc_register().await?;
        if checkpoint.pending.is_some() || checkpoint.cleaned_epoch > closed_epoch {
            report.deferred = true;
            return Ok(report);
        }
        report.cleaned_epoch = checkpoint.cleaned_epoch;
        report
            .deferred_epochs
            .clone_from(&checkpoint.deferred_epochs);
        // Background discovery cannot find late closed logs before the
        // first closure. Keep the CLI's open-log count for diagnostics.
        if !probe && closed_epoch == 0 {
            return Ok(report);
        }
        let first = checkpoint.cleaned_epoch + 1;
        let advancing = rediscover.is_none() && first <= closed_epoch;
        let mut epoch = if advancing {
            // Sweep the oldest outstanding prefix before retrying quarantine.
            first
        } else if let Some(epoch) = self
            .discover_epoch(&checkpoint, rediscover, limit, &mut report)
            .await?
        {
            epoch
        } else {
            return Ok(report);
        };
        // A quiet writer can leave gaps. Bound empty-prefix probes as well
        // as decoded members, and never skip a nonempty cohort.
        let logs = loop {
            let logs = match self
                .reservation_inventory(limit, epoch, &mut report)
                .await?
            {
                Inventory::Complete(logs) => logs,
                Inventory::OverBudget(min_members) => {
                    report.epoch = Some(epoch);
                    report.expired_logs = report.logs;
                    report.budget_min_members = Some(min_members);
                    if advancing {
                        report.more_epochs = epoch < closed_epoch;
                    }
                    if delete {
                        self.finish_epoch(checkpoint, &etag, epoch, &mut report)
                            .await?;
                    }
                    return Ok(report);
                }
            };
            if !advancing || !logs.is_empty() || epoch == closed_epoch || epoch - first == 7 {
                break logs;
            }
            epoch += 1;
        };
        if advancing {
            report.more_epochs = epoch < closed_epoch;
        }
        report.epoch = Some(epoch);
        report.expired_logs = logs.len();
        if logs.is_empty() {
            if delete {
                self.finish_epoch(checkpoint, &etag, epoch, &mut report)
                    .await?;
            }
            return Ok(report);
        }
        let expired = logs.iter();
        let (adopted, marked) = match self.gc_ownership(&snapshot.root, limit, Some(&logs)).await {
            Ok(mark) => mark,
            Err(e) => {
                if self.gc_register().await?.0.revision != checkpoint.revision
                    || self.gc_root().await?.0.gc.scanning.is_some()
                {
                    report.deferred = true;
                    return Ok(report);
                }
                return Err(e);
            }
        };
        let mut candidates = BTreeMap::new();
        let mut retired = BTreeSet::new();
        let mut collisions = BTreeSet::new();
        let mut releasable = Vec::new();
        for (key, batch) in expired {
            let mut keep = false;
            for member in &batch.members {
                if marked.contains(&member.key) {
                    // G owns the RC pages and R owns the unconsumed history.
                    // Both retire replaced pages through the deletion queue.
                    report.marked += 1;
                } else if adopted.contains(&member.key) {
                    // Includes durable zero entries and the winning delta suffix.
                    report.adopted += 1;
                } else {
                    // Open retirements keep their terminal seal until this
                    // sweep confirms absence, including after a lost DELETE.
                    if matches!(
                        self.parse_address(&member.key),
                        Some((Kind::Pack | Kind::Release, _, _))
                    ) {
                        retired.insert(member.key.clone());
                    }
                    match self.matches_reservation(member).await {
                        Ok(true) => {
                            candidates.insert(&member.key, member);
                        }
                        Ok(false) => report.absent += 1,
                        Err(e) if e.is::<reservation::ReservationMismatch>() => {
                            collisions.insert(&member.key);
                            report.mismatched += 1;
                            keep = true;
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            if !keep {
                releasable.push(key);
            }
        }
        candidates.retain(|key, _| !collisions.contains(key));
        report.candidate_objects = candidates.len();
        report.candidate_logs = releasable.len();
        if !delete {
            return Ok(report);
        }
        // Closed epochs fence new first publications. Ordinary commits can
        // only share identities already owned at capture. A GC revision change
        // can replace the RC roots and truncate history, so retry that case.
        let current = self.snapshot("orphan_gc_verify").await?;
        let (gc, _) = self.gc_register().await?;
        // An independent probe may close more epochs during a long sweep.
        // The selected cohort remains fenced as long as closure is monotonic.
        if current.root.gc.closed_epoch < closed_epoch
            || current.root.gc.scanning.is_some()
            || gc.pending.is_some()
            || gc.revision != checkpoint.revision
        {
            report.deferred = true;
            return Ok(report);
        }
        if advancing {
            report.more_epochs = epoch < current.root.gc.closed_epoch;
        }
        for member in candidates.into_values() {
            self.inner.base.delete(&member.key).await?;
            if self.matches_reservation(member).await? {
                return Err("orphan still present after DELETE".into());
            }
            report.deleted_objects += 1;
        }
        retired.retain(|key| !collisions.contains(key));
        self.gc_forget_seals(&retired).await;
        // A failed or ambiguous member DELETE leaves its reservation intact.
        for key in releasable {
            self.inner.base.delete(key).await?;
            report.deleted_logs += 1;
        }
        self.finish_epoch(checkpoint, &etag, epoch, &mut report)
            .await?;
        Ok(report)
    }

    // Quarantine in place. The original authenticated log remains the durable
    // evidence. G publishes the exception list and progress in the same CAS.
    async fn finish_epoch(
        &self,
        mut checkpoint: gc::GcRoot,
        etag: &str,
        epoch: u64,
        report: &mut OrphanGcReport,
    ) -> Result<()> {
        checkpoint.cleaned_epoch = checkpoint.cleaned_epoch.max(epoch);
        let exceptions = &mut checkpoint.deferred_epochs;
        let pos = exceptions.binary_search_by_key(&epoch, |entry| entry.epoch);
        let reason = if let Some(min_members) = report.budget_min_members {
            Some(Deferral::BudgetExceeded { min_members })
        } else if report.mismatched > 0 {
            let previous = pos.ok().map(|i| exceptions[i].reason);
            Some(mismatch_retry(previous, online_gc::now()?))
        } else {
            None
        };
        match (pos, reason) {
            (Ok(i), None) => {
                exceptions.remove(i);
            }
            (Ok(i), Some(reason)) => exceptions[i].reason = reason,
            (Err(i), Some(reason)) if exceptions.len() < gc::MAX_DEFERRED_EPOCHS => {
                exceptions.insert(i, DeferredEpoch { epoch, reason });
            }
            (Err(_), Some(_)) => {
                // The original logs remain discoverable even if G has no room.
                report.deferred_index_full = true;
                log::warn!("reservation deferral index full at epoch {epoch}");
            }
            (Err(_), None) => {}
        }
        if checkpoint.cleaned_epoch != report.cleaned_epoch || *exceptions != report.deferred_epochs
        {
            if self.replace_gc(checkpoint.clone(), Some(etag)).await? {
                report.cleaned_epoch = checkpoint.cleaned_epoch;
                report.deferred_epochs = checkpoint.deferred_epochs;
            } else {
                report.deferred = true;
            }
        }
        Ok(())
    }
}

#[test]
fn mismatch_retry_doubles_and_caps_at_one_day() {
    let mut previous = None;
    for delay in [
        300, 600, 1200, 2400, 4800, 9600, 19200, 38400, 76800, 86400, 86400,
    ] {
        let reason = mismatch_retry(previous, 100);
        let entry = DeferredEpoch { epoch: 1, reason };
        assert!(!entry.due(99 + delay, usize::MAX));
        assert!(entry.due(100 + delay, 1));
        previous = Some(reason);
    }
}
