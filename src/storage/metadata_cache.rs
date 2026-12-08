//! Byte-bounded indexed LRU: O(log n) lookup and eviction.
use super::s3::StoredObject;
use std::{collections::BTreeMap, sync::Arc};
const MAX_ENTRIES: usize = 128;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_OBJECT_BYTES: usize = 256 * 1024;
pub(super) struct MetadataCache {
    entries: BTreeMap<String, (Arc<StoredObject>, u64)>,
    order: BTreeMap<u64, String>,
    bytes: usize,
    max_entries: usize,
    clock: u64,
}
impl Default for MetadataCache {
    fn default() -> Self {
        Self::with_entries(MAX_ENTRIES)
    }
}
impl MetadataCache {
    pub(super) fn with_entries(max_entries: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: BTreeMap::new(),
            bytes: 0,
            max_entries: max_entries.max(1),
            clock: 0,
        }
    }
    fn tick(&mut self) -> u64 {
        if self.clock == u64::MAX {
            let keys: Vec<_> = self.order.values().cloned().collect();
            self.order.clear();
            for (index, key) in keys.into_iter().enumerate() {
                self.entries.get_mut(&key).unwrap().1 = index as u64;
                self.order.insert(index as u64, key);
            }
            self.clock = self.entries.len() as u64;
        }
        self.clock += 1;
        self.clock
    }
    pub(super) fn get(&mut self, key: &str, limit: usize) -> Option<Arc<StoredObject>> {
        let stamp = self.tick();
        let (object, previous) = self.entries.get_mut(key)?;
        self.order.remove(previous);
        *previous = stamp;
        self.order.insert(stamp, key.to_owned());
        (object.bytes.len() <= limit).then(|| object.clone())
    }
    pub(super) fn insert(&mut self, key: &str, bytes: &[u8], etag: &str) {
        self.remove(key);
        if bytes.len() > MAX_OBJECT_BYTES
            || key.len() > 1024
            || etag.is_empty()
            || etag.len() > 1024
            || etag == "*"
        {
            return;
        }
        while self.entries.len() >= self.max_entries || self.bytes + bytes.len() > MAX_BYTES {
            let Some((_, key)) = self.order.pop_first() else {
                break;
            };
            self.bytes -= self.entries.remove(&key).unwrap().0.bytes.len();
        }
        let stamp = self.tick();
        self.bytes += bytes.len();
        self.entries.insert(
            key.to_owned(),
            (
                Arc::new(StoredObject {
                    bytes: bytes.to_vec(),
                    etag: etag.to_owned(),
                }),
                stamp,
            ),
        );
        self.order.insert(stamp, key.to_owned());
    }
    pub(super) fn remove(&mut self, key: &str) {
        if let Some((object, stamp)) = self.entries.remove(key) {
            self.bytes -= object.bytes.len();
            self.order.remove(&stamp);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn indexed_lru_preserves_eviction_order_across_clock_overflow() {
        let mut cache = MetadataCache::with_entries(2);
        cache.insert("a", &[1], "a");
        cache.insert("b", &[2], "b");
        cache.clock = u64::MAX;
        assert_eq!(cache.get("a", 1).unwrap().bytes, [1]);
        cache.insert("c", &[3], "c");
        assert!(cache.get("b", 1).is_none());
        assert!(cache.get("a", 1).is_some());
        assert!(cache.get("c", 1).is_some());
        assert_eq!(cache.bytes, 2);
    }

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
