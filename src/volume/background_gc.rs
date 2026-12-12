//! One elected collector per volume. The task never owns the mount it serves.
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
            loop {
                tokio::time::sleep(interval).await;
                let Some(volume) = weak.upgrade() else { break };
                let Some(namespace) = volume.store.namespace_store() else {
                    break;
                };
                if let Ok((root, _)) = namespace.gc_root().await
                    && root.gc.pending.is_none()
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
                let result = view.collect_garbage_online(true).await;
                match result {
                    Ok(report) => {
                        counter.fetch_add(1, Ordering::Relaxed);
                        log::debug!("background online GC: {report:?}");
                    }
                    Err(Error::Other(e))
                        if e.downcast_ref::<std::io::Error>()
                            .is_some_and(|e| e.kind() == std::io::ErrorKind::WouldBlock) => {}
                    Err(e) => log::warn!("background online GC deferred: {e}"),
                }
            }
        });
        Ok(Some(BackgroundGc { task, completed }))
    }
}
