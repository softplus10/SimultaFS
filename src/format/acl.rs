//! Native POSIX ACL entries and Linux xattr wire conversion.
use serde::{Deserialize, Serialize};
pub const MAX_ENTRIES: usize = 256;
pub(crate) const MAX_WIRE_SIZE: usize = 4 + 8 * MAX_ENTRIES;
use super::header::FormatError;

pub(crate) const ACCESS: &[u8] = b"system.posix_acl_access";
pub(crate) const DEFAULT: &[u8] = b"system.posix_acl_default";
const VERSION: u32 = 2;
const UNDEFINED: u32 = u32::MAX;
const USER_OBJ: u16 = 0x01;
const USER: u16 = 0x02;
const GROUP_OBJ: u16 = 0x04;
const GROUP: u16 = 0x08;
const MASK: u16 = 0x10;
const OTHER: u16 = 0x20;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acl {
    #[serde(deserialize_with = "super::codec::bounded::<_, _, MAX_ENTRIES>")]
    entries: Vec<Entry>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    tag: u16,
    permissions: u16,
    id: u32,
}

impl Acl {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let invalid = || FormatError::Invalid("POSIX ACL");
        let (version, raw) = bytes.split_first_chunk::<4>().ok_or_else(invalid)?;
        let (encoded, trailing) = raw.as_chunks::<8>();
        if u32::from_le_bytes(*version) != VERSION || !trailing.is_empty() || encoded.len() < 3 {
            return Err(invalid());
        }
        if encoded.len() > MAX_ENTRIES {
            return Err(FormatError::TooLarge);
        }
        let mut entries = Vec::with_capacity(encoded.len());
        for bytes in encoded {
            let tag = u16::from_le_bytes([bytes[0], bytes[1]]);
            let permissions = u16::from_le_bytes([bytes[2], bytes[3]]);
            let id = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
            entries.push(Entry {
                tag,
                permissions,
                id,
            });
        }
        let acl = Self { entries };
        acl.validate()?;
        Ok(acl)
    }

    pub(super) fn validate(&self) -> Result<(), FormatError> {
        let invalid = || FormatError::Invalid("POSIX ACL");
        let entries = &self.entries;
        if entries.len() > MAX_ENTRIES {
            return Err(FormatError::TooLarge);
        }
        for (
            index,
            &Entry {
                tag,
                permissions,
                id,
            },
        ) in entries.iter().enumerate()
        {
            let named = matches!(tag, USER | GROUP);
            if permissions > 7
                || !matches!(tag, USER_OBJ | USER | GROUP_OBJ | GROUP | MASK | OTHER)
                || named == (id == UNDEFINED)
                || entries[..index].last().is_some_and(|prev: &Entry| {
                    prev.tag > tag || (prev.tag == tag && (!named || prev.id >= id))
                })
            {
                return Err(invalid());
            }
        }
        let has = |tag| entries.iter().any(|entry| entry.tag == tag);
        if !has(USER_OBJ)
            || !has(GROUP_OBJ)
            || !has(OTHER)
            || ((has(USER) || has(GROUP)) && !has(MASK))
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(4 + self.entries.len() * 8);
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        for entry in &self.entries {
            bytes.extend_from_slice(&entry.tag.to_le_bytes());
            bytes.extend_from_slice(&entry.permissions.to_le_bytes());
            bytes.extend_from_slice(&entry.id.to_le_bytes());
        }
        bytes
    }

    pub(crate) fn changes_mode(&self, mode: u16) -> u16 {
        let permissions = |tag| {
            self.entries
                .iter()
                .find(|entry| entry.tag == tag)
                .map(|entry| entry.permissions)
        };
        let group = permissions(MASK).unwrap_or_else(|| permissions(GROUP_OBJ).unwrap());
        (mode & !0o777)
            | permissions(USER_OBJ).unwrap() << 6
            | group << 3
            | permissions(OTHER).unwrap()
    }

    pub(crate) fn is_extended(&self) -> bool {
        self.entries.len() != 3
    }

    fn apply_mode(&mut self, mode: u16, inherit: bool) {
        let has_mask = self.entries.iter().any(|entry| entry.tag == MASK);
        for entry in &mut self.entries {
            let requested = match entry.tag {
                USER_OBJ => (mode >> 6) & 7,
                MASK => (mode >> 3) & 7,
                GROUP_OBJ if !has_mask => (mode >> 3) & 7,
                OTHER => mode & 7,
                _ => continue,
            };
            entry.permissions = if inherit {
                entry.permissions & requested
            } else {
                requested
            };
        }
    }

    pub(crate) fn chmod(&mut self, mode: u16) {
        self.apply_mode(mode, false);
    }

    pub(crate) fn inherit(&mut self, mode: u16) {
        self.apply_mode(mode, true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_acl_limit_counts_entries_after_chunking() {
        let mut bytes = VERSION.to_le_bytes().to_vec();
        let mut push = |tag: u16, id: u32| {
            bytes.extend(tag.to_le_bytes());
            bytes.extend(7u16.to_le_bytes());
            bytes.extend(id.to_le_bytes());
        };
        push(USER_OBJ, UNDEFINED);
        for id in 0..(MAX_ENTRIES - 4) as u32 {
            push(USER, id);
        }
        for tag in [GROUP_OBJ, MASK, OTHER] {
            push(tag, UNDEFINED);
        }
        assert_eq!(Acl::decode(&bytes).unwrap().encode(), bytes);
        // Reject the size before interpreting a malformed extra entry.
        bytes.extend([0; 8]);
        assert!(matches!(Acl::decode(&bytes), Err(FormatError::TooLarge)));
    }
}
