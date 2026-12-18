//! Online cleanup of unpublished reservation members.
use super::*;

impl Volume {
    /// Report expired batches or close their epoch and collect abandoned uploads.
    /// Reports are advisory and never write a fence or authorize a later delete.
    pub async fn collect_orphans(&self, delete: bool) -> Result<OrphanGcReport> {
        if self.store.is_transaction_view() || self.local_namespace_enabled() {
            return Err(Error::Invalid);
        }
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        Ok(namespace
            .collect_orphans(
                delete,
                usize::try_from(self.gc_policy().max_objects).map_err(|_| Error::TooLarge)?,
            )
            .await?)
    }

    /// Bound catch-up bursts and rediscover late uploads even with a backlog.
    pub(super) async fn background_orphans(&self) -> Result<()> {
        for _ in 0..8 {
            let report = self.collect_orphans(true).await?;
            log::debug!("background orphan GC: {report:?}");
            if report.deferred {
                break;
            }
            let Some(epoch) = report.epoch else { break };
            if report.mismatched != 0 || epoch.is_multiple_of(16) {
                let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
                let limit =
                    usize::try_from(self.gc_policy().max_objects).map_err(|_| Error::TooLarge)?;
                let extra = namespace.orphan_batch(true, limit, Some(epoch)).await?;
                log::debug!("background orphan rediscovery: {extra:?}");
                if extra.deferred {
                    break;
                }
            }
            if !report.more_epochs {
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok(())
    }
}
