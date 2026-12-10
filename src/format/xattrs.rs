//! Optional encrypted inode extension for Linux user attributes.
use super::{MAX_OBJECT_EXTENSION, codec, header::FormatError, inode::InodeBody};
use std::collections::BTreeMap;

pub(crate) const KIND: u16 = 0xb002;
const MAGIC: &[u8; 8] = b"SMTFSXA1";
type Values = BTreeMap<Vec<u8>, Vec<u8>>;

pub(crate) fn valid_name(name: &[u8]) -> bool {
    name.starts_with(b"user.") && name.len() > 5 && name.len() <= 255 && !name.contains(&0)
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

pub(crate) fn encode(values: &Values) -> Result<Vec<u8>, FormatError> {
    codec::frame(MAGIC, 1, MAX_OBJECT_EXTENSION, values)
}
