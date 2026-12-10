//! Mount-local accounting. No remote counter or extra publication is involved.
use super::{Error, Result};
use std::sync::{Arc, Mutex};
/// Conservative reservation for a record's plaintext, encryption/decryption
/// temporaries and assembled wire bytes, including header/allocation overhead.
pub(super) fn record_buffer_bytes(plaintext_len: u32) -> u64 {
    u64::from(plaintext_len) * 3 + 256
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub memory_bytes: u64,
    pub spool_bytes: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            memory_bytes: 512 * 1024 * 1024,
            spool_bytes: 4 * 1024 * 1024 * 1024,
        }
    }
}
struct State {
    limits: Limits,
    memory: u64,
    spool: u64,
}
pub struct Resources {
    state: Mutex<State>,
}
impl Default for Resources {
    fn default() -> Self {
        Self {
            state: Mutex::new(State {
                limits: Limits::default(),
                memory: 0,
                spool: 0,
            }),
        }
    }
}
impl Resources {
    pub fn configure(&self, limits: Limits) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if limits.memory_bytes == 0
            || limits.spool_bytes == 0
            || s.memory > limits.memory_bytes
            || s.spool > limits.spool_bytes
        {
            return Err(Error::Invalid);
        }
        s.limits = limits;
        Ok(())
    }
    pub fn memory(self: &Arc<Self>, bytes: u64) -> Result<Memory> {
        self.reserve(bytes, false)
    }
    pub fn work_memory(self: &Arc<Self>, bytes: u64) -> Result<Memory> {
        self.reserve(bytes, true)
    }
    fn reserve(self: &Arc<Self>, bytes: u64, work: bool) -> Result<Memory> {
        let mut s = self.state.lock().unwrap();
        let ceiling = if work {
            s.limits.memory_bytes
        } else {
            s.limits.memory_bytes - s.limits.memory_bytes / 4
        };
        if bytes > ceiling.saturating_sub(s.memory) {
            return Err(Error::NoMemory);
        }
        s.memory += bytes;
        Ok(Memory {
            resources: self.clone(),
            bytes,
        })
    }
    fn spool(&self, bytes: u64) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        if bytes > s.limits.spool_bytes.saturating_sub(s.spool) {
            return Err(Error::NoSpace);
        }
        s.spool += bytes;
        Ok(())
    }
    pub fn usage(&self) -> (u64, u64) {
        let s = self.state.lock().unwrap();
        (s.memory, s.spool)
    }
}
pub struct Memory {
    resources: Arc<Resources>,
    bytes: u64,
}
impl Memory {
    pub fn resize(&mut self, bytes: u64) -> Result<()> {
        if bytes > self.bytes {
            let mut extra = self.resources.memory(bytes - self.bytes)?;
            self.bytes = bytes;
            extra.bytes = 0;
        } else {
            let mut s = self
                .resources
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            s.memory = s.memory.saturating_sub(self.bytes - bytes);
            self.bytes = bytes;
        }
        Ok(())
    }
}
impl Drop for Memory {
    fn drop(&mut self) {
        let mut s = self
            .resources
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        s.memory = s.memory.saturating_sub(self.bytes);
    }
}
pub(super) struct Spool {
    resources: Arc<Resources>,
    ranges: super::intervals::IntervalSet,
    bytes: u64,
}
impl Spool {
    pub fn new(resources: Arc<Resources>) -> Self {
        Self {
            resources,
            ranges: super::intervals::IntervalSet::new(),
            bytes: 0,
        }
    }
    pub fn charge(&mut self, start: u64, end: u64) -> Result<()> {
        self.charge_many(&[(start, end)])
    }
    pub fn charge_many(&mut self, extra: &[(u64, u64)]) -> Result<()> {
        let block = 4096;
        let mut rounded = Vec::with_capacity(extra.len());
        for &(start, end) in extra {
            if start >= end {
                continue;
            }
            let start = start / block * block;
            let end = end.checked_add(block - 1).ok_or(Error::TooLarge)? / block * block;
            rounded.push((start, end));
        }
        let mut ranges = self.ranges.clone();
        // Normalize the whole batch once, including fragmented sparse reads.
        ranges.extend(rounded);
        let bytes = ranges.total_len();
        self.resources.spool(bytes - self.bytes)?;
        self.ranges = ranges;
        self.bytes = bytes;
        Ok(())
    }
    pub fn truncate(&mut self, size: u64) {
        let end = size.saturating_add(4095) / 4096 * 4096;
        self.ranges.truncate(end);
        self.release_unused();
    }
    pub fn discard_range(&mut self, start: u64, end: u64) {
        self.ranges
            .remove(start.div_ceil(4096) * 4096, end / 4096 * 4096);
        self.release_unused();
    }
    fn release_unused(&mut self) {
        let bytes = self.ranges.total_len();
        let mut s = self
            .resources
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        s.spool = s.spool.saturating_sub(self.bytes.saturating_sub(bytes));
        self.bytes = bytes;
    }
    pub fn clear(&mut self) {
        let mut s = self
            .resources
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        s.spool = s.spool.saturating_sub(self.bytes);
        self.bytes = 0;
        self.ranges.clear();
    }
}
impl Drop for Spool {
    fn drop(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragmented_batch_counts_blocks_once_and_releases_them() {
        let resources = Arc::new(Resources::default());
        let mut spool = Spool::new(resources.clone());
        let ranges: Vec<_> = (0..8192).map(|i| (i * 8192, i * 8192 + 1)).collect();
        spool.charge_many(&ranges).unwrap();
        spool.charge_many(&ranges).unwrap();
        assert_eq!(resources.usage(), (0, 8192 * 4096));
        spool.truncate(8193);
        assert_eq!(resources.usage(), (0, 2 * 4096));
        drop(spool);
        assert_eq!(resources.usage(), (0, 0));
    }

    #[test]
    fn rejected_batch_preserves_previous_reservations() {
        let resources = Arc::new(Resources::default());
        resources
            .configure(Limits {
                memory_bytes: 4096,
                spool_bytes: 8192,
            })
            .unwrap();
        let mut spool = Spool::new(resources.clone());
        spool.charge(0, 1).unwrap();
        let before = spool.ranges.clone();
        assert!(matches!(
            spool.charge_many(&[(8192, 8193), (16384, 16385)]),
            Err(Error::NoSpace)
        ));
        assert_eq!(spool.ranges, before);
        assert_eq!(resources.usage(), (0, 4096));
        spool.charge(8192, 8193).unwrap();
        assert_eq!(resources.usage(), (0, 8192));
    }

    #[test]
    fn overflowing_batch_preserves_previous_reservations() {
        let resources = Arc::new(Resources::default());
        let mut spool = Spool::new(resources.clone());
        spool.charge(0, 1).unwrap();
        let before = spool.ranges.clone();
        assert!(matches!(
            spool.charge_many(&[(8192, 8193), (u64::MAX - 1, u64::MAX)]),
            Err(Error::TooLarge)
        ));
        assert_eq!(spool.ranges, before);
        assert_eq!(resources.usage(), (0, 4096));
        spool.charge_many(&[(10, 10), (20, 10)]).unwrap();
        assert_eq!(resources.usage(), (0, 4096));
    }

    #[test]
    fn memory_and_spool_drops_do_not_panic_when_mutex_is_poisoned() {
        let resources = Arc::new(Resources::default());
        let mem = resources.memory(4096).unwrap();
        let mut spool = Spool::new(resources.clone());
        spool.charge(0, 1).unwrap();
        let poisoned = resources.clone();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _guard = poisoned.state.lock().unwrap();
            panic!("poison state mutex");
        }));
        drop(mem);
        drop(spool);
        let s = resources.state.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!((s.memory, s.spool), (0, 0));
    }
}
