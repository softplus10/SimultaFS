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
    pub still_reserved: usize,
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
    async fn reservation_inventory(&self, limit: usize) -> Result<BTreeMap<String, Reservation>> {
        let prefix = format!("{}namespace/reservations/", self.inner.prefix);
        let mut logs = BTreeMap::new();
        let mut remaining = limit;
        let mut next: Option<String> = None;
        loop {
            let page = self
                .inner
                .base
                .list_page_limited(&prefix, next.as_deref(), limit - logs.len())
                .await?;
            if page.objects.is_empty() && page.next.is_some() {
                return Err("empty reservation listing page with continuation".into());
            }
            if page.objects.len() > limit - logs.len() {
                return Err("reservation inventory limit exceeded".into());
            }
            // Bound both concurrent control GETs and decoded log buffers.
            for chunk in page.objects.chunks(4) {
                let mut jobs = tokio::task::JoinSet::new();
                for object in chunk {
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

    /// Never modify the epoch under an active scan or pending deletion plan.
    /// A losing CAS must re-read both the winning root and its maintenance state.
    async fn orphan_snapshot(
        &self,
        latest: u64,
        now: u64,
        delete: bool,
    ) -> Result<Option<Snapshot>> {
        for _ in 0..ATTEMPTS {
            let current = self.snapshot("orphan_gc").await?;
            let gc = &current.root.gc;
            if gc.scanning.is_some() || self.gc_register().await?.0.pending.is_some() {
                return Ok(None);
            }
            if !delete || latest <= gc.closed_epoch {
                return Ok(Some(current));
            }
            let mut root = current.root.clone();
            root.gc.closed_epoch = now;
            // Read back the actual root after success, too. A different
            // collector could already have started a scan at that point.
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
        let logs = self.reservation_inventory(limit).await?;
        let now = online_gc::now()?;
        let mut report = OrphanGcReport {
            logs: logs.len(),
            ..Default::default()
        };
        let expired = logs.iter().filter(|(_, batch)| batch.epoch <= now);
        report.expired_logs = expired.clone().count();
        let Some(latest) = expired.clone().map(|(_, batch)| batch.epoch).max() else {
            return Ok(report);
        };
        let (checkpoint, _) = self.gc_register().await?;
        let Some(snapshot) = self.orphan_snapshot(latest, now, delete).await? else {
            report.deferred = true;
            return Ok(report);
        };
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
        // A retried upload may have logged the same immutable name twice.
        // No expired reservation can cancel another still-open reservation.
        let open: BTreeSet<_> = logs
            .values()
            .filter(|b| b.epoch > now)
            .flat_map(|b| b.members.iter().map(|m| &m.key))
            .collect();
        let mut candidates = BTreeMap::new();
        let mut collisions = BTreeSet::new();
        let mut releasable = Vec::new();
        for (key, batch) in expired {
            let mut keep = false;
            for member in &batch.members {
                if marked.contains(&member.key) {
                    // Metadata has no RC entry. Keep its discovery log until
                    // replacement makes it unreachable and deletion succeeds.
                    report.marked += 1;
                    keep = true;
                } else if adopted.contains(&member.key) {
                    // Includes durable zero entries and the winning delta suffix.
                    report.adopted += 1;
                } else if open.contains(&member.key) {
                    report.still_reserved += 1;
                    keep = true;
                } else {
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
        if !delete || (candidates.is_empty() && releasable.is_empty()) {
            return Ok(report);
        }
        // Closed epochs fence new first publications. Ordinary commits can
        // only share identities already owned at capture. A GC revision change
        // can replace the RC roots and truncate history, so retry that case.
        let current = self.snapshot("orphan_gc_verify").await?;
        let (gc, _) = self.gc_register().await?;
        if current.root.gc.closed_epoch < latest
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
        // A failed or ambiguous member DELETE leaves its reservation intact.
        for key in releasable {
            self.inner.base.delete(key).await?;
            report.deleted_logs += 1;
        }
        Ok(report)
    }
}
