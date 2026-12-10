use super::*;
use crate::format::{
    MAX_OBJECT_EXTENSION,
    header::{Extension, FormatError, MAX_EXTENSIONS},
    metadata::Timestamp,
    xattrs,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum XattrSetMode {
    Set,
    Create,
    Replace,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) enum XattrEdit {
    Set { value: Vec<u8>, mode: XattrSetMode },
    Remove,
}

fn validate_name(name: &[u8]) -> Result<()> {
    if !name.starts_with(b"user.") {
        return Err(Error::Unsupported);
    }
    if !xattrs::valid_name(name) {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn validate_inode(loaded: &Loaded) -> Result<()> {
    if !matches!(loaded.body.kind, inode::FILE | inode::DIRECTORY) {
        return Err(Error::Unsupported);
    }
    if loaded.body.deleted {
        return Err(Error::Missing);
    }
    Ok(())
}

fn no_xattr() -> Error {
    std::io::Error::from_raw_os_error(libc::ENODATA).into()
}

impl Volume {
    pub async fn get_user_xattr(&self, id: [u8; 16], name: &[u8]) -> Result<Vec<u8>> {
        validate_name(name)?;
        let loaded = self.load(id).await?;
        validate_inode(&loaded)?;
        xattrs::decode(&loaded.body)?
            .remove(name)
            .ok_or_else(no_xattr)
    }

    pub async fn list_user_xattrs(&self, id: [u8; 16]) -> Result<Vec<Vec<u8>>> {
        let loaded = self.load(id).await?;
        if loaded.body.kind == inode::SYMLINK {
            return Ok(vec![]);
        }
        validate_inode(&loaded)?;
        Ok(xattrs::decode(&loaded.body)?.into_keys().collect())
    }

    pub async fn set_user_xattr(
        &self,
        id: [u8; 16],
        name: &[u8],
        value: &[u8],
        mode: XattrSetMode,
    ) -> Result<Timestamp> {
        validate_name(name)?;
        if value.len() > MAX_OBJECT_EXTENSION {
            return Err(std::io::Error::from_raw_os_error(libc::E2BIG).into());
        }
        self.edit_user_xattr(
            id,
            name,
            XattrEdit::Set {
                value: value.to_vec(),
                mode,
            },
        )
        .await
    }

    pub async fn remove_user_xattr(&self, id: [u8; 16], name: &[u8]) -> Result<Timestamp> {
        validate_name(name)?;
        self.edit_user_xattr(id, name, XattrEdit::Remove).await
    }

    async fn edit_user_xattr(
        &self,
        id: [u8; 16],
        name: &[u8],
        edit: XattrEdit,
    ) -> Result<Timestamp> {
        let changed = Timestamp::now();
        if let Some(queue) = self.commit_queue() {
            queue
                .submit(commit_queue::Mutation::UserXattr {
                    id,
                    name: name.to_vec(),
                    edit,
                    changed,
                })
                .await?
                .done()?;
        } else {
            self.transaction(|view| {
                let edit = &edit;
                async move { view.edit_user_xattr_inner(id, name, edit, changed).await }
            })
            .await?;
        }
        Ok(changed)
    }

    pub(super) async fn edit_user_xattr_inner(
        &self,
        id: [u8; 16],
        name: &[u8],
        edit: &XattrEdit,
        changed: Timestamp,
    ) -> Result<()> {
        let loaded = self.load(id).await?;
        validate_inode(&loaded)?;
        let mut values = xattrs::decode(&loaded.body)?;
        match edit {
            XattrEdit::Set { value, mode } => {
                let exists = values.contains_key(name);
                if exists && matches!(mode, XattrSetMode::Create) {
                    return Err(Error::Exists);
                }
                if !exists && matches!(mode, XattrSetMode::Replace) {
                    return Err(no_xattr());
                }
                values.insert(name.to_vec(), value.clone());
            }
            XattrEdit::Remove => {
                values.remove(name).ok_or_else(no_xattr)?;
            }
        }
        let mut body = loaded.body.clone();
        let slot = body
            .extensions
            .binary_search_by_key(&xattrs::KIND, |entry| entry.kind);
        if values.is_empty() {
            body.extensions.remove(slot.map_err(|_| Error::Invalid)?);
        } else {
            let value = xattrs::encode(&values).map_err(|error| match error {
                FormatError::TooLarge => Error::NoSpace,
                other => other.into(),
            })?;
            match slot {
                Ok(index) => body.extensions[index].value = value,
                Err(index) => {
                    if body.extensions.len() == MAX_EXTENSIONS {
                        return Err(Error::NoSpace);
                    }
                    body.extensions.insert(
                        index,
                        Extension {
                            kind: xattrs::KIND,
                            required: false,
                            value,
                        },
                    );
                }
            }
        }
        body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
        body.metadata.ctime = changed;
        self.publish(&loaded, &body, Some(&loaded.etag)).await?;
        Ok(())
    }
}
