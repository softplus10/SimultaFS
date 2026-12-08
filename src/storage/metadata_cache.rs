//! Bounded ciphertext LRU. Mutable S3 objects require remote conditional GETs;
//! namespace revisions are immutable and selected by an authenticated root.
use super::s3::StoredObject;
use std::{collections::VecDeque, sync::Arc};

const MAX_ENTRIES: usize = 128;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_OBJECT_BYTES: usize = 256 * 1024;

pub(super) struct MetadataCache {
    entries: VecDeque<(String, Arc<StoredObject>)>,
    bytes: usize,
    max_entries: usize,
}

impl Default for MetadataCache {
    fn default() -> Self {
        Self::with_entries(MAX_ENTRIES)
    }
}

impl MetadataCache {
    /// More small immutable revisions may share the same fixed byte budget.
    pub(super) fn with_entries(max_entries: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            bytes: 0,
            max_entries,
        }
    }
    pub(super) fn get(&mut self, key: &str, limit: usize) -> Option<Arc<StoredObject>> {
        let index = self.entries.iter().position(|(name, _)| name == key)?;
        let entry = self.entries.remove(index)?;
        let result = (entry.1.bytes.len() <= limit).then(|| entry.1.clone());
        self.entries.push_back(entry);
        result
    }

    pub(super) fn insert(&mut self, key: &str, bytes: &[u8], etag: &str) {
        self.remove(key);
        if bytes.len() > MAX_OBJECT_BYTES
            || key.len() > 1024
            || etag.len() > 1024
            || etag.is_empty()
            || etag == "*"
        {
            return;
        }
        while self.entries.len() >= self.max_entries || self.bytes + bytes.len() > MAX_BYTES {
            let Some((_, old)) = self.entries.pop_front() else {
                break;
            };
            self.bytes -= old.bytes.len();
        }
        self.bytes += bytes.len();
        self.entries.push_back((
            key.into(),
            Arc::new(StoredObject {
                bytes: bytes.to_vec(),
                etag: etag.into(),
            }),
        ));
    }

    pub(super) fn remove(&mut self, key: &str) {
        if let Some(index) = self.entries.iter().position(|(name, _)| name == key) {
            let (_, old) = self.entries.remove(index).unwrap();
            self.bytes -= old.bytes.len();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_ciphertext_bytes_entries_and_respects_read_limits() {
        let mut cache = MetadataCache::default();
        let object = StoredObject {
            bytes: vec![0; MAX_OBJECT_BYTES],
            etag: "tag".into(),
        };
        for i in 0..MAX_ENTRIES * 2 {
            cache.insert(&i.to_string(), &object.bytes, &object.etag);
        }
        assert!(cache.bytes <= MAX_BYTES);
        assert!(cache.entries.len() <= MAX_ENTRIES);
        assert!(cache.get("0", usize::MAX).is_none());
        let newest = (MAX_ENTRIES * 2 - 1).to_string();
        assert!(cache.get(&newest, MAX_OBJECT_BYTES - 1).is_none());
        assert!(cache.get(&newest, MAX_OBJECT_BYTES).is_some());
        cache.insert(&newest, &vec![0; MAX_OBJECT_BYTES + 1], "large");
        assert!(cache.get(&newest, usize::MAX).is_none());
        for i in 0..MAX_ENTRIES * 2 {
            cache.insert(&i.to_string(), &[0], "small");
        }
        assert_eq!(cache.entries.len(), MAX_ENTRIES);
        assert_eq!(cache.bytes, MAX_ENTRIES);
        cache.insert(&"x".repeat(1025), &[0], "tag");
        cache.insert("oversized-tag", &[0], &"x".repeat(1025));
        assert_eq!(cache.entries.len(), MAX_ENTRIES);
        assert!(cache.get("oversized-tag", 1).is_none());
        cache.insert("empty-tag", &[0], "");
        cache.insert("wildcard-tag", &[0], "*");
        assert!(cache.get("empty-tag", 1).is_none());
        assert!(cache.get("wildcard-tag", 1).is_none());
    }
}
