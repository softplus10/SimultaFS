//! Collect abandoned uploads from authenticated reservations. Only the closed
//! epoch fences first publication. Object age alone is never a deletion proof.
use super::*;
use crate::format::gc::Reservation;

#[derive(Debug, Default)]
pub struct OrphanGcReport {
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
    /// Complete listing before deleting anything. Some gateways paginate by offset.
    async fn reservation_inventory(
        &self,
        limit: usize,
        closed: u64,
        report: &mut OrphanGcReport,
    ) -> Result<BTreeMap<String, Reservation>> {
        let prefix = format!("{}namespace/reservations/", self.inner.prefix);
        let mut logs = BTreeMap::new();
        let mut remaining = limit;
        let mut next: Option<String> = None;
        loop {
            let page = self.inner.base.list_page(&prefix, next.as_deref()).await?;
            if page.objects.is_empty() && page.next.is_some() {
                return Err("empty reservation listing page with continuation".into());
            }
            // Open cohorts only cost LIST. They do not consume the
            // decoded member budget or require a GET to count them.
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
                        > closed
                    {
                        continue;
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
                    remaining = remaining
                        .checked_sub(batch.members.len())
                        .ok_or("reservation member limit exceeded")?;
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
        Ok(logs)
    }

    #[cfg(test)]
    pub(crate) async fn tick_epoch(&self) {
        let started = self.gc_root().await.unwrap().0.gc.epoch_started;
        self.orphan_snapshot(started + crate::format::gc::State::EPOCH_SECONDS, true)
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
    async fn orphan_snapshot(&self, now: u64, delete: bool) -> Result<Option<Snapshot>> {
        for _ in 0..ATTEMPTS {
            let current = self.snapshot("orphan_gc").await?;
            let gc = &current.root.gc;
            if gc.scanning.is_some() || self.gc_register().await?.0.pending.is_some() {
                return Ok(None);
            }
            let mut root = current.root.clone();
            if !delete || !root.gc.rotate_if_due(now)? {
                return Ok(Some(current));
            }
            self.replace_register(&current, &root).await?;
        }
        Err("orphan GC epoch closure retry budget exhausted".into())
    }

    pub(crate) async fn collect_orphans(
        &self,
        delete: bool,
        limit: usize,
    ) -> Result<OrphanGcReport> {
        if limit == 0 {
            return Err("empty reservation inventory budget".into());
        }
        let mut report = OrphanGcReport::default();
        let Some(snapshot) = self.orphan_snapshot(online_gc::now()?, delete).await? else {
            report.deferred = true;
            return Ok(report);
        };
        let closed_epoch = snapshot.root.gc.closed_epoch;
        let (mut checkpoint, etag) = self.gc_register().await?;
        if checkpoint.pending.is_some() || checkpoint.cleaned_epoch > closed_epoch {
            report.deferred = true;
            return Ok(report);
        }
        // Always rediscover late logs below the watermark. An old PUT can
        // finish after the listing that originally drained its epoch.
        let logs = self
            .reservation_inventory(limit, closed_epoch, &mut report)
            .await?;
        report.expired_logs = logs.len();
        if logs.is_empty() {
            if delete && checkpoint.cleaned_epoch < closed_epoch {
                checkpoint.cleaned_epoch = closed_epoch;
                report.deferred = !self.replace_gc(checkpoint, Some(&etag)).await?;
            }
            return Ok(report);
        }
        let expired = logs.iter();
        let names = expired
            .clone()
            .flat_map(|(_, log)| log.members.iter().map(|m| m.key.as_str()))
            .collect();
        let (adopted, marked) = match self.gc_ownership(&snapshot.root, limit, Some(&names)).await {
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
        let mut drained = closed_epoch;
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
            if keep {
                drained = drained.min(batch.epoch - 1);
            }
            if !keep {
                releasable.push(key);
            }
        }
        candidates.retain(|key, _| !collisions.contains(key));
        report.candidate_objects = candidates.len();
        report.candidate_logs = releasable.len();
        if !delete || (candidates.is_empty() && releasable.is_empty()) {
            return Ok(report);
        }
        // Closed epochs fence new first publications. Ordinary commits can
        // only share identities already owned at capture. A GC revision change
        // can replace the RC roots and truncate history, so retry that case.
        let current = self.snapshot("orphan_gc_verify").await?;
        let (gc, _) = self.gc_register().await?;
        if current.root.gc.closed_epoch != closed_epoch
            || current.root.gc.scanning.is_some()
            || gc.pending.is_some()
            || gc.revision != checkpoint.revision
        {
            report.deferred = true;
            return Ok(report);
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
        if drained > checkpoint.cleaned_epoch {
            checkpoint.cleaned_epoch = drained;
            report.deferred = !self.replace_gc(checkpoint, Some(&etag)).await?;
        }
        Ok(report)
    }
}
