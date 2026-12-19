//! Soft budgets apply between safe commit boundaries. The configured object
//! limit still bounds validation of the whole input.
use super::*;
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
pub struct GcBatch {
    pub generations: usize,
    pub history_bytes: u64,
    pub deletions: usize,
    pub release_pages: usize,
    pub duration: Duration,
}
impl Default for GcBatch {
    fn default() -> Self {
        Self {
            generations: 1024,
            history_bytes: 32 * 1024 * 1024,
            deletions: 16384,
            release_pages: 64,
            duration: Duration::from_secs(300),
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq, Clone, Copy)]
pub enum GcStatus {
    #[default]
    Complete,
    MoreWork,
    Deferred,
}

impl GcStatus {
    /// Delay between automatic passes. A successful pass resets contention.
    pub fn retry_delay(self, deferrals: u32) -> Option<Duration> {
        let base = match self {
            Self::Complete => return None,
            Self::MoreWork => 250,
            Self::Deferred => 250u64 << deferrals.min(7),
        };
        let jitter = u32::from_le_bytes(crypto::random_array().unwrap_or_default());
        Some(Duration::from_millis(
            (base + u64::from(jitter) % base).min(30_000),
        ))
    }
}

impl Volume {
    pub async fn collect_garbage_online_batch(
        &self,
        delete: bool,
        batch: GcBatch,
    ) -> Result<OnlineGcReport> {
        let policy = self.gc_policy();
        let result = self
            .run_online_batch(
                OnlineGcOptions {
                    delete,
                    retention: Duration::from_secs(policy.retention_seconds),
                    max_objects: usize::try_from(policy.max_objects)
                        .map_err(|_| Error::TooLarge)?,
                },
                batch,
            )
            .await;
        match result {
            Err(Error::Conflict) if delete => Ok(OnlineGcReport {
                status: GcStatus::Deferred,
                ..Default::default()
            }),
            Err(Error::Other(e)) if delete && e.is::<crate::storage::namespace::GcContention>() => {
                Ok(OnlineGcReport {
                    status: GcStatus::Deferred,
                    ..Default::default()
                })
            }
            result => result,
        }
    }
}

#[test]
fn contention_retries_are_short_and_capped() {
    assert_eq!(GcStatus::Complete.retry_delay(0), None);
    for attempt in 0..7 {
        let ms = GcStatus::Deferred.retry_delay(attempt).unwrap().as_millis();
        let base = 250u128 << attempt;
        assert!((base..(base * 2)).contains(&ms));
    }
    assert_eq!(
        GcStatus::Deferred.retry_delay(u32::MAX),
        Some(Duration::from_secs(30))
    );
    let ms = GcStatus::MoreWork.retry_delay(20).unwrap().as_millis();
    assert!((250..500).contains(&ms));
}
