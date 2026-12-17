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
}
