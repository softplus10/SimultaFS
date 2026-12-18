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

    /// Bound catch-up bursts. Keep the regular GC deadline even when many
    /// epochs are outstanding. Retry late logs outside the main cursor.
    pub(super) async fn background_orphans(&self) -> Result<bool> {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        let limit = usize::try_from(self.gc_policy().max_objects).map_err(|_| Error::TooLarge)?;
        for _ in 0..8 {
            let report = namespace.orphan_batch(true, limit, None, false).await?;
            log::debug!("background orphan GC: {report:?}");
            if report.deferred {
                return Ok(false);
            }
            let Some(epoch) = report.epoch else {
                return Ok(false);
            };
            if epoch.is_multiple_of(16) && report.more_epochs {
                let extra = namespace
                    .orphan_batch(true, limit, Some(epoch), false)
                    .await?;
                log::debug!("background orphan rediscovery: {extra:?}");
                if extra.deferred {
                    return Ok(false);
                }
            }
            if !report.more_epochs || (report.deferred_index_full && report.cleaned_epoch > epoch) {
                return Ok(false);
            }
            tokio::task::yield_now().await;
        }
        Ok(true)
    }
}
