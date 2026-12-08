//! Bounded atomic import used by directory benchmarks and library importers.
use super::{Error, Result, Volume};
use crate::format::inode;
use std::{path::Path, sync::Arc};
impl Volume {
    /// Create at most 128 regular files atomically. Any existing name aborts the
    /// entire batch. Data packs may be orphaned on failure, as with normal writes.
    /// This library import API uses the same root CAS and logical read validation.
    pub async fn create_files_batch(
        self: &Arc<Self>,
        parent: [u8; 16],
        names: &[String],
        payload: &[u8],
        cache: &Path,
    ) -> Result<()> {
        if names.is_empty() || names.len() > 128 || payload.len() > 65536 {
            return Err(Error::Invalid);
        }
        self.transaction(|view| async move {
            for name in names {
                let loaded = view.create(parent, name, inode::FILE).await?;
                if !payload.is_empty() {
                    let mut file = view.file(loaded, cache)?;
                    file.write(0, payload).await?;
                    file.commit().await?;
                }
            }
            Ok(())
        })
        .await
    }
}
