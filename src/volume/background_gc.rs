//! One elected collector per volume. The task never owns the mount it serves.
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub struct BackgroundGcOptions {
    pub interval: Duration,
    pub retention: Duration,
    pub max_objects: usize,
}
impl Default for BackgroundGcOptions {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(300),
            retention: Duration::from_secs(86400),
            max_objects: 100_000,
        }
    }
}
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
    pub fn start_background_gc(
        self: &Arc<Self>,
        options: BackgroundGcOptions,
    ) -> Result<BackgroundGc> {
        if options.interval.is_zero()
            || options.max_objects == 0
            || options.retention.subsec_nanos() != 0
        {
            return Err(Error::Invalid);
        }
        if self.store.is_transaction_view() {
            return Err(Error::Invalid);
        }
        let weak = Arc::downgrade(self);
        let completed = Arc::new(AtomicU64::new(0));
        let counter = completed.clone();
        let task = tokio::spawn(async move {
            loop {
                tokio::time::sleep(options.interval).await;
                let Some(volume) = weak.upgrade() else { break };
                let Some(namespace) = volume.store.namespace_store() else {
                    break;
                };
                if let Ok((root, _)) = namespace.gc_root().await
                    && root.gc.pending.is_none()
                    && root.gc.scanning.is_none()
                    && root
                        .gc
                        .last_collection
                        .saturating_add(options.interval.as_secs().max(1))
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
                let result = view
                    .collect_garbage_online(OnlineGcOptions {
                        delete: true,
                        retention: options.retention,
                        max_objects: options.max_objects,
                    })
                    .await;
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
        Ok(BackgroundGc { task, completed })
    }
}
