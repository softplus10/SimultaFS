//! Bounded atomic import used by directory benchmarks and library importers.
use super::{Error, Result, Volume};
use crate::format::{
    directory::Entry,
    inode,
    metadata::{Metadata, Timestamp},
};
use std::{collections::BTreeMap, path::Path, sync::Arc};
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
            super::namespace::validate_name(&names[0])?;
            let directory = view.load_writable(parent).await?;
            let mut edits = BTreeMap::new();
            for name in names {
                super::namespace::validate_name(name)?;
                if edits.contains_key(name) || view.lookup_loaded(&directory, name).await?.is_some()
                {
                    return Err(Error::Exists);
                }
                let loaded = view
                    .create_child_inode(parent, inode::FILE, Metadata::new(0, 0, 0o644), None)
                    .await?;
                edits.insert(
                    name.clone(),
                    (
                        None,
                        Some(Entry {
                            name: name.clone(),
                            id: loaded.body.id,
                            kind: inode::FILE,
                        }),
                    ),
                );
                if !payload.is_empty() {
                    let mut file = view.file(loaded, cache)?;
                    file.write(0, payload).await?;
                    file.commit().await?;
                }
            }
            let (content, retired) = view.prepare_directory_edits(&directory, edits).await?;
            let mut body = directory.body.clone();
            body.content = content;
            body.generation = body
                .generation
                .checked_add(names.len() as u64)
                .ok_or(Error::TooLarge)?;
            body.metadata.mtime = Timestamp::now();
            body.metadata.ctime = body.metadata.mtime;
            view.publish(&directory, &body, Some(&directory.etag))
                .await?;
            view.delete_objects(retired).await;
            Ok(())
        })
        .await
    }
}
