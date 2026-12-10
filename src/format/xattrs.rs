//! Optional encrypted inode extension for Linux user attributes.
use super::{
    MAX_OBJECT_EXTENSION, acl, codec,
    header::{Extension, FormatError, MAX_EXTENSIONS},
    inode::{self, InodeBody},
};
use std::collections::BTreeMap;

pub(crate) const KIND: u16 = 0xb002;
const MAGIC: &[u8; 8] = b"SMTFSXA1";
pub(crate) type Values = BTreeMap<Vec<u8>, Vec<u8>>;

pub(crate) fn valid_name(name: &[u8]) -> bool {
    (name.starts_with(b"user.") && name.len() > 5 && name.len() <= 255 && !name.contains(&0))
        || matches!(name, acl::ACCESS | acl::DEFAULT)
}

pub(crate) fn decode(inode: &InodeBody) -> Result<Values, FormatError> {
    let Some(extension) = inode.extensions.iter().find(|entry| entry.kind == KIND) else {
        return Ok(Values::new());
    };
    let values: Values = codec::unframe(MAGIC, 1, MAX_OBJECT_EXTENSION, &extension.value)?;
    if values.is_empty() || values.keys().any(|name| !valid_name(name)) {
        return Err(FormatError::Invalid("user xattrs"));
    }
    Ok(values)
}

pub(crate) fn validate_acl_extension(inode: &InodeBody) -> Result<(), FormatError> {
    let Some(extension) = inode.extensions.iter().find(|entry| entry.kind == KIND) else {
        return Ok(());
    };
    let values = decode(inode)?;
    let access = values
        .get(acl::ACCESS)
        .map(|bytes| acl::Acl::decode(bytes))
        .transpose()?;
    let default = values
        .get(acl::DEFAULT)
        .map(|bytes| acl::Acl::decode(bytes))
        .transpose()?;
    if extension.required != (access.is_some() || default.is_some())
        || (access.is_some() && !matches!(inode.kind, inode::FILE | inode::DIRECTORY))
        || (default.is_some() && inode.kind != inode::DIRECTORY)
        || access.is_some_and(|acl| acl.changes_mode(inode.metadata.mode) != inode.metadata.mode)
    {
        return Err(FormatError::Invalid("inode ACL extension"));
    }
    Ok(())
}

pub(crate) fn store(inode: &mut InodeBody, values: &Values) -> Result<(), FormatError> {
    let slot = inode
        .extensions
        .binary_search_by_key(&KIND, |entry| entry.kind);
    if values.is_empty() {
        if let Ok(index) = slot {
            inode.extensions.remove(index);
        }
        return Ok(());
    }
    let extension = Extension {
        kind: KIND,
        required: values.contains_key(acl::ACCESS) || values.contains_key(acl::DEFAULT),
        value: codec::frame(MAGIC, 1, MAX_OBJECT_EXTENSION, values)?,
    };
    match slot {
        Ok(index) => inode.extensions[index] = extension,
        Err(index) => {
            if inode.extensions.len() == MAX_EXTENSIONS {
                return Err(FormatError::TooLarge);
            }
            inode.extensions.insert(index, extension);
        }
    }
    Ok(())
}

pub(crate) fn sync_acl_mode(inode: &mut InodeBody) -> Result<(), FormatError> {
    let mut values = decode(inode)?;
    if let Some(value) = values.get_mut(acl::ACCESS) {
        let mut access = acl::Acl::decode(value)?;
        access.chmod(inode.metadata.mode);
        *value = access.encode();
        store(inode, &values)?;
    }
    Ok(())
}

pub(crate) fn inherited_acl(
    parent: &InodeBody,
    metadata: &mut super::metadata::Metadata,
    kind: u8,
    umask: u16,
) -> Result<Values, FormatError> {
    let values = decode(parent)?;
    let mut child = Values::new();
    if let Some(default) = values.get(acl::DEFAULT) {
        let mut access = acl::Acl::decode(default)?;
        access.inherit(metadata.mode);
        metadata.mode = access.changes_mode(metadata.mode);
        if access.is_extended() {
            child.insert(acl::ACCESS.to_vec(), access.encode());
        }
        if kind == inode::DIRECTORY {
            child.insert(acl::DEFAULT.to_vec(), default.clone());
        }
    } else {
        metadata.mode &= !umask;
    }
    Ok(child)
}
