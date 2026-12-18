//! Opportunistic collection on mounted volumes. The task never owns the mount it serves.
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub struct BackgroundGc {
    task: tokio::task::JoinHandle<()>,
    probe: tokio::task::JoinHandle<()>,
    completed: Arc<AtomicU64>,
}
impl BackgroundGc {
    pub fn completed_rounds(&self) -> u64 {
        self.completed.load(Ordering::Relaxed)
    }
}
impl Drop for BackgroundGc {
    fn drop(&mut self) {
        self.task.abort();
        self.probe.abort();
    }
}
impl Volume {
    pub fn start_background_gc(self: &Arc<Self>) -> Result<Option<BackgroundGc>> {
        let interval = Duration::from_secs(self.gc_policy().interval_seconds);
        if interval.is_zero() {
            return Ok(None);
        }
        if self.store.is_transaction_view() {
            return Err(Error::Invalid);
        }
        let weak = Arc::downgrade(self);
        let mut probes = self
            .store
            .namespace_store()
            .ok_or(Error::Invalid)?
            .reservation_probes();
        let probe = tokio::spawn(async move {
            while probes.changed().await.is_ok() {
                let Some(ns) = weak.upgrade().and_then(|v| v.store.namespace_store()) else {
                    break;
                };
                let result: Result<()> = async {
                    ns.probe_epoch(super::online_gc::now()?).await?;
                    Ok(())
                }
                .await;
                if let Err(e) = result {
                    log::warn!("reservation epoch check deferred: {e}");
                }
            }
        });
        let weak = Arc::downgrade(self);
        let completed = Arc::new(AtomicU64::new(0));
        let counter = completed.clone();
        let task = tokio::spawn(async move {
            let mut catch_up = false;
            let mut next_online = None;
            let mut deferrals = 0u32;
            loop {
                // Orphan-only bursts preserve the online deadline. Expedited
                // retries bypass the shared last-collection suppression below.
                let (deadline, expedited) = *next_online.get_or_insert_with(|| {
                    let jitter = u32::from_le_bytes(crypto::random_array().unwrap_or_default());
                    let window = (interval.as_millis() / 10).min(30_000) as u64;
                    let delay = interval + Duration::from_millis(u64::from(jitter) % (window + 1));
                    (tokio::time::Instant::now() + delay, false)
                });
                let wake = if catch_up {
                    deadline.min(tokio::time::Instant::now() + Duration::from_millis(500))
                } else {
                    deadline
                };
                tokio::time::sleep_until(wake).await;
                let orphan_only = tokio::time::Instant::now() < deadline;
                catch_up = false;
                if !orphan_only {
                    next_online = None;
                }
                let Some(volume) = weak.upgrade() else { break };
                let Some(namespace) = volume.store.namespace_store() else {
                    break;
                };
                if !orphan_only
                    && !expedited
                    && let Ok((root, _)) = namespace.gc_root().await
                    && let Ok((gc, _)) = namespace.gc_register().await
                    && gc.pending.is_none()
                    && root.gc.scanning.is_none()
                    && root.gc.last_collection.saturating_add(interval.as_secs())
                        > super::online_gc::now().unwrap_or(0)
                {
                    continue;
                }
                // Operate only on committed remote state. Local WAL overlays and
                // the foreground commit queue must not enter the maintenance lane.
                let mut view = volume.view(Arc::new(namespace));
                view.local = None;
                view.commits = Arc::new(Mutex::new(None));
                view.journal = Arc::new(Mutex::new(None));
                drop(volume);
                if !orphan_only {
                    match view.collect_garbage_online(true).await {
                        Ok(report) => {
                            log::debug!("background online GC: {report:?}");
                            next_online = report
                                .status
                                .retry_delay(deferrals)
                                .map(|delay| (tokio::time::Instant::now() + delay, true));
                            if report.status == GcStatus::Deferred {
                                deferrals = deferrals.saturating_add(1);
                                continue;
                            }
                            deferrals = 0;
                        }
                        Err(e) => {
                            log::warn!("background online GC deferred: {e}");
                            continue;
                        }
                    }
                }
                match view.background_orphans().await {
                    Ok(more) => catch_up = more,
                    Err(e) => log::warn!("background orphan GC deferred: {e}"),
                }
                if !orphan_only {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
            }
        });
        Ok(Some(BackgroundGc {
            task,
            probe,
            completed,
        }))
    }
}
