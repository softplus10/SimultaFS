use super::*;
use crate::format::{
    acl::{self, Acl},
    header::FormatError,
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
    Set {
        value: Vec<u8>,
        mode: XattrSetMode,
    },
    Remove,
    SetAcl {
        value: Vec<u8>,
        mode: XattrSetMode,
        actor: (u32, u32),
    },
    RemoveAcl {
        uid: u32,
    },
}

fn validate_name(name: &[u8]) -> Result<()> {
    if !name.starts_with(b"user.") && name != acl::ACCESS && name != acl::DEFAULT {
        return Err(Error::Unsupported);
    }
    if !matches!(name, acl::ACCESS | acl::DEFAULT) && !xattrs::valid_name(name) {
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
    pub async fn get_xattr(&self, id: [u8; 16], name: &[u8]) -> Result<Vec<u8>> {
        validate_name(name)?;
        let loaded = self.load(id).await?;
        validate_inode(&loaded)?;
        loaded.body.xattr(name).ok_or_else(no_xattr)
    }

    pub async fn list_xattrs(&self, id: [u8; 16]) -> Result<Vec<Vec<u8>>> {
        let loaded = self.load(id).await?;
        if loaded.body.kind == inode::SYMLINK {
            return Ok(vec![]);
        }
        validate_inode(&loaded)?;
        let mut names = Vec::new();
        if loaded.body.access_acl.is_some() {
            names.push(acl::ACCESS.to_vec());
        }
        if loaded.body.default_acl.is_some() {
            names.push(acl::DEFAULT.to_vec());
        }
        let inode::UserXattrs::Inline(values) = loaded.body.xattrs;
        names.extend(values.into_keys());
        Ok(names)
    }

    pub async fn set_xattr(
        &self,
        id: [u8; 16],
        name: &[u8],
        value: &[u8],
        mode: XattrSetMode,
    ) -> Result<Timestamp> {
        validate_name(name)?;
        if name == acl::ACCESS || name == acl::DEFAULT {
            return Err(Error::Invalid);
        }
        if value.len() > xattrs::MAX_USER_BYTES {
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

    pub async fn set_acl(
        &self,
        id: [u8; 16],
        name: &[u8],
        value: &[u8],
        mode: XattrSetMode,
        actor: (u32, u32),
    ) -> Result<Timestamp> {
        if name != acl::ACCESS && name != acl::DEFAULT {
            return Err(Error::Invalid);
        }
        if value.len() > acl::MAX_WIRE_SIZE {
            return Err(std::io::Error::from_raw_os_error(libc::E2BIG).into());
        }
        self.edit_user_xattr(
            id,
            name,
            XattrEdit::SetAcl {
                value: value.to_vec(),
                mode,
                actor,
            },
        )
        .await
    }

    pub async fn remove_xattr(&self, id: [u8; 16], name: &[u8]) -> Result<Timestamp> {
        validate_name(name)?;
        if name == acl::ACCESS || name == acl::DEFAULT {
            return Err(Error::Invalid);
        }
        self.edit_user_xattr(id, name, XattrEdit::Remove).await
    }

    pub async fn remove_acl(&self, id: [u8; 16], name: &[u8], uid: u32) -> Result<Timestamp> {
        if name != acl::ACCESS && name != acl::DEFAULT {
            return Err(Error::Invalid);
        }
        self.edit_user_xattr(id, name, XattrEdit::RemoveAcl { uid })
            .await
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

        let mut body = loaded.body.clone();
        let inode::UserXattrs::Inline(values) = &mut body.xattrs;
        match edit {
            XattrEdit::Set { value, mode } | XattrEdit::SetAcl { value, mode, .. } => {
                let exists = match name {
                    acl::ACCESS => body.access_acl.is_some(),
                    acl::DEFAULT => body.default_acl.is_some(),
                    _ => values.contains_key(name),
                };
                if exists && matches!(mode, XattrSetMode::Create) {
                    return Err(Error::Exists);
                }
                if !exists && matches!(mode, XattrSetMode::Replace) {
                    return Err(no_xattr());
                }
                if let XattrEdit::SetAcl { actor, .. } = edit {
                    if actor.0 != 0 && actor.0 != body.metadata.uid {
                        return Err(Error::Permission);
                    }
                    let access = Acl::decode(value).map_err(|_| Error::Invalid)?;
                    if name == acl::DEFAULT && body.kind != inode::DIRECTORY {
                        return Err(std::io::Error::from_raw_os_error(libc::EACCES).into());
                    }
                    if name == acl::ACCESS {
                        if actor.0 != 0 && actor.1 != body.metadata.gid {
                            body.metadata.mode &= !0o2000;
                        }
                        body.metadata.mode = access.changes_mode(body.metadata.mode);
                        body.access_acl = access.is_extended().then_some(access);
                    } else {
                        body.default_acl = Some(access);
                    }
                } else {
                    values.insert(name.to_vec(), value.clone());
                }
            }
            XattrEdit::Remove | XattrEdit::RemoveAcl { .. } => {
                if let XattrEdit::RemoveAcl { uid } = edit
                    && *uid != 0
                    && *uid != body.metadata.uid
                {
                    return Err(Error::Permission);
                }
                match name {
                    acl::ACCESS => {
                        body.access_acl.take().ok_or_else(no_xattr)?;
                    }
                    acl::DEFAULT => {
                        body.default_acl.take().ok_or_else(no_xattr)?;
                    }
                    _ => {
                        values.remove(name).ok_or_else(no_xattr)?;
                    }
                }
            }
        }
        body.validate_xattrs().map_err(|error| match error {
            FormatError::TooLarge => Error::NoSpace,
            other => other.into(),
        })?;
        body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
        if body.metadata.mode != loaded.body.metadata.mode {
            let generation = body.generation;
            record_mutation(
                &mut body,
                inode::Mutation {
                    generation,
                    size_changed: false,
                    attribute_fields: MetadataUpdate {
                        mode: Some(0),
                        ..Default::default()
                    }
                    .fields(),
                    ranges: vec![],
                },
            )?;
        }
        body.metadata.ctime = changed;
        self.publish(&loaded, &body, Some(&loaded.etag)).await?;
        Ok(())
    }
}
