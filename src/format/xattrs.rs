//! Independent user attribute and POSIX ACL fields in the encrypted inode body.
use super::{
    acl,
    header::FormatError,
    inode::{self, InodeBody},
};

pub(crate) const MAX_USER_BYTES: usize = 16 * 1024;

pub(crate) fn valid_name(name: &[u8]) -> bool {
    name.starts_with(b"user.") && name.len() > 5 && name.len() <= 255 && !name.contains(&0)
}

impl InodeBody {
    pub(crate) fn xattr(&self, name: &[u8]) -> Option<Vec<u8>> {
        match name {
            acl::ACCESS => self.access_acl.as_ref().map(acl::Acl::encode),
            acl::DEFAULT => self.default_acl.as_ref().map(acl::Acl::encode),
            _ => self.xattrs.get(name).cloned(),
        }
    }

    pub(crate) fn validate_xattrs(&self) -> Result<(), FormatError> {
        if self.kind == inode::SYMLINK && (!self.xattrs.is_empty() || self.access_acl.is_some()) {
            return Err(FormatError::Invalid("symlink attributes"));
        }
        if self.xattrs.keys().any(|name| !valid_name(name)) {
            return Err(FormatError::Invalid("user xattr name"));
        }
        if !self.xattrs.is_empty()
            && postcard::serialize_with_flavor(
                &self.xattrs,
                postcard::ser_flavors::Size::default(),
            )? > MAX_USER_BYTES
        {
            return Err(FormatError::TooLarge);
        }
        if let Some(access) = &self.access_acl {
            access.validate()?;
            if !access.is_extended()
                || access.changes_mode(self.metadata.mode) != self.metadata.mode
            {
                return Err(FormatError::Invalid("access ACL and mode"));
            }
        }
        if let Some(default) = &self.default_acl {
            if self.kind != inode::DIRECTORY {
                return Err(FormatError::Invalid("default ACL on non-directory"));
            }
            default.validate()?;
        }
        Ok(())
    }
}
