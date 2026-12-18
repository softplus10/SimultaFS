//! Opportunistic collection on mounted volumes. The task never owns the mount it serves.
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub struct BackgroundGc {
    task: tokio::task::JoinHandle<()>,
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
        let completed = Arc::new(AtomicU64::new(0));
        let counter = completed.clone();
        let task = tokio::spawn(async move {
            let mut follow_up = false;
            loop {
                // Spread simultaneous mounts over up to 10% of the interval.
                let jitter = u32::from_le_bytes(crypto::random_array().unwrap_or_default());
                let window = (interval.as_millis() / 10).min(30_000) as u64;
                let delay = if follow_up {
                    Duration::from_millis(250 + u64::from(jitter) % 250)
                } else {
                    interval + Duration::from_millis(u64::from(jitter) % (window + 1))
                };
                tokio::time::sleep(delay).await;
                let Some(volume) = weak.upgrade() else { break };
                let Some(namespace) = volume.store.namespace_store() else {
                    break;
                };
                if !follow_up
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
                follow_up = false;
                let result = view.collect_garbage_online(true).await;
                match result {
                    Ok(report) => {
                        follow_up = report.status == GcStatus::MoreWork;
                        if report.status == GcStatus::Deferred {
                            continue;
                        }
                        // The orphan collector independently defers under a pending
                        // manifest. Let it run between committed history windows.
                        log::debug!("background online GC: {report:?}");
                        match view.collect_orphans(true).await {
                            Ok(orphans) => log::debug!("background orphan GC: {orphans:?}"),
                            Err(e) => log::warn!("background orphan GC deferred: {e}"),
                        }
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => log::warn!("background online GC deferred: {e}"),
                }
            }
        });
        Ok(Some(BackgroundGc { task, completed }))
    }
}
