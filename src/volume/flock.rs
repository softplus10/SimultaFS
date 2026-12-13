//! Whole-file advisory locks published by the namespace root CAS.
use super::{Error, Result, Volume};
use crate::{
    crypto,
    format::codec,
    storage::{ObjectStore, s3::PutResult},
};
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

type Id = [u8; 16];
const LEASE_SECONDS: u64 = 90;
const CLOCK_MARGIN: u64 = 5;
const MAX_SHARED: usize = 64;
const MAX_RECORD: usize = 4096;
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LockMode {
    Shared,
    Exclusive,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct WriteFence {
    inode: Id,
    session: Id,
    grant: Id,
    epoch: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Grant {
    pub fence: WriteFence,
    pub mode: LockMode,
}

#[derive(Default, Deserialize, Serialize)]
struct FileLocks {
    epoch: u64,
    exclusive: Option<Holder>,
    shared: Vec<Holder>,
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
struct Holder {
    session: Id,
    grant: Id,
}

impl FileLocks {
    fn holds(&self, fence: WriteFence) -> bool {
        let holder = Holder {
            session: fence.session,
            grant: fence.grant,
        };
        self.epoch == fence.epoch
            && (self.exclusive == Some(holder) || self.shared.contains(&holder))
    }

    fn remove(&mut self, fence: WriteFence) {
        if !self.holds(fence) {
            return;
        }
        let holder = Holder {
            session: fence.session,
            grant: fence.grant,
        };
        if self.exclusive == Some(holder) {
            self.exclusive = None;
        } else {
            self.shared.retain(|entry| *entry != holder);
        }
    }
}

#[derive(Deserialize, Serialize)]
struct Lease {
    expires: u64,
}

fn now() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| Error::Other(e.into()))?
        .as_secs())
}

fn key(prefix: &str, kind: &str, id: Id) -> String {
    format!(
        "{prefix}flock/{kind}/{}",
        uuid::Uuid::from_bytes(id).simple()
    )
}

async fn read<T: serde::de::DeserializeOwned + Serialize>(
    store: &dyn ObjectStore,
    key: &str,
    magic: &[u8; 8],
) -> Result<Option<(T, String)>> {
    store
        .get(key, MAX_RECORD)
        .await?
        .map(|object| {
            Ok((
                codec::unframe(magic, 1, MAX_RECORD - 64, &object.bytes)?,
                object.etag,
            ))
        })
        .transpose()
}

async fn put<T: Serialize>(
    store: &dyn ObjectStore,
    key: &str,
    magic: &[u8; 8],
    value: &T,
    etag: Option<&str>,
) -> Result<()> {
    match store
        .put(key, codec::frame(magic, 1, MAX_RECORD - 64, value)?, etag)
        .await?
    {
        PutResult::Applied(_) => Ok(()),
        PutResult::Conflict => Err(Error::Conflict),
    }
}

const FILE_MAGIC: &[u8; 8] = b"SMTFSFLK";
const LEASE_MAGIC: &[u8; 8] = b"SMTFSFLS";

pub struct LockSession {
    volume: Arc<Volume>,
    id: Id,
}

impl LockSession {
    pub fn new(volume: Arc<Volume>) -> Result<Self> {
        Ok(Self {
            volume,
            id: crypto::random_uuid()?,
        })
    }

    async fn update_lease(&self, require_existing: bool) -> Result<()> {
        let id = self.id;
        self.volume
            .flock_transaction(|v| async move {
                let key = key(&v.prefix, "sessions", id);
                let existing = read::<Lease>(&*v.store, &key, LEASE_MAGIC).await?;
                let clock = now()?;
                if existing
                    .as_ref()
                    .is_some_and(|(lease, _)| lease.expires <= clock.saturating_add(CLOCK_MARGIN))
                    || (require_existing && existing.is_none())
                {
                    return Err(Error::LockLost);
                }
                let expires = clock.checked_add(LEASE_SECONDS).ok_or(Error::TooLarge)?;
                put(
                    &*v.store,
                    &key,
                    LEASE_MAGIC,
                    &Lease { expires },
                    existing.as_ref().map(|(_, tag)| tag.as_str()),
                )
                .await
            })
            .await
    }

    pub async fn heartbeat(&self) -> Result<()> {
        self.update_lease(true).await
    }

    pub fn check_file_usable(&self, inode: Id) -> Result<()> {
        self.volume.check_file_usable(inode)
    }

    pub async fn try_acquire(&self, inode: Id, mode: LockMode) -> Result<Option<Grant>> {
        let id = self.id;
        let grant = crypto::random_uuid()?;
        self.volume
            .flock_transaction(|v| async move {
                let file_key = key(&v.prefix, "inodes", inode);
                let (mut locks, tag) = read::<FileLocks>(&*v.store, &file_key, FILE_MAGIC)
                    .await?
                    .map_or((FileLocks::default(), None), |(value, tag)| {
                        (value, Some(tag))
                    });
                let clock = now()?;
                let mut sessions = std::collections::BTreeMap::new();
                for holder in locks.exclusive.iter().chain(&locks.shared) {
                    if let std::collections::btree_map::Entry::Vacant(entry) =
                        sessions.entry(holder.session)
                    {
                        let lease = read::<Lease>(
                            &*v.store,
                            &key(&v.prefix, "sessions", holder.session),
                            LEASE_MAGIC,
                        )
                        .await?;
                        entry.insert(lease.is_some_and(|(lease, _)| {
                            lease.expires.saturating_add(CLOCK_MARGIN) > clock
                        }));
                    }
                }
                if locks
                    .exclusive
                    .is_some_and(|holder| !sessions[&holder.session])
                {
                    locks.exclusive = None;
                }
                locks.shared.retain(|holder| sessions[&holder.session]);
                if locks.exclusive.is_some()
                    || (mode == LockMode::Exclusive && !locks.shared.is_empty())
                {
                    return Ok(None);
                }
                if locks.shared.len() == MAX_SHARED {
                    return Err(std::io::Error::from_raw_os_error(libc::ENOLCK).into());
                }
                let session_key = key(&v.prefix, "sessions", id);
                match read::<Lease>(&*v.store, &session_key, LEASE_MAGIC).await? {
                    Some((lease, _)) if lease.expires <= clock.saturating_add(CLOCK_MARGIN) => {
                        return Err(Error::LockLost);
                    }
                    None => {
                        put(
                            &*v.store,
                            &session_key,
                            LEASE_MAGIC,
                            &Lease {
                                expires: clock.checked_add(LEASE_SECONDS).ok_or(Error::TooLarge)?,
                            },
                            None,
                        )
                        .await?;
                    }
                    _ => {}
                }
                if locks.shared.is_empty() {
                    locks.epoch = locks.epoch.checked_add(1).ok_or(Error::TooLarge)?;
                }
                let holder = Holder { session: id, grant };
                match mode {
                    LockMode::Shared => locks.shared.push(holder),
                    LockMode::Exclusive => locks.exclusive = Some(holder),
                }
                put(&*v.store, &file_key, FILE_MAGIC, &locks, tag.as_deref()).await?;
                Ok(Some(Grant {
                    fence: WriteFence {
                        inode,
                        session: id,
                        grant,
                        epoch: locks.epoch,
                    },
                    mode,
                }))
            })
            .await
    }

    pub async fn validate(&self, grant: Grant) -> Result<()> {
        self.volume
            .flock_transaction(|v| async move {
                v.check_write_fence(grant.fence.inode, Some(grant.fence))
                    .await
            })
            .await
    }

    pub async fn close(&self) -> Result<()> {
        let id = self.id;
        self.volume
            .flock_transaction(|v| async move {
                let session_key = key(&v.prefix, "sessions", id);
                if let Some((_, tag)) = read::<Lease>(&*v.store, &session_key, LEASE_MAGIC).await? {
                    v.store.delete_checked(&session_key, &tag).await?;
                }
                Ok(())
            })
            .await
    }

    #[cfg(test)]
    pub(crate) async fn expire_for_test(&self) -> Result<()> {
        let id = self.id;
        self.volume
            .flock_transaction(|v| async move {
                let session_key = key(&v.prefix, "sessions", id);
                let (_, tag) = read::<Lease>(&*v.store, &session_key, LEASE_MAGIC)
                    .await?
                    .ok_or(Error::Missing)?;
                put(
                    &*v.store,
                    &session_key,
                    LEASE_MAGIC,
                    &Lease { expires: 0 },
                    Some(&tag),
                )
                .await
            })
            .await
    }

    pub async fn release(&self, grant: Grant) -> Result<()> {
        self.volume
            .flock_transaction(|v| async move {
                let file_key = key(&v.prefix, "inodes", grant.fence.inode);
                if let Some((mut locks, tag)) =
                    read::<FileLocks>(&*v.store, &file_key, FILE_MAGIC).await?
                    && locks.holds(grant.fence)
                {
                    locks.remove(grant.fence);
                    put(&*v.store, &file_key, FILE_MAGIC, &locks, Some(&tag)).await?;
                }
                Ok(())
            })
            .await
    }
}

impl Volume {
    // A local WAL overlay cannot elect a remote owner or renew a lease.
    async fn flock_transaction<T, F, Fut>(&self, operation: F) -> Result<T>
    where
        F: Fn(Arc<Self>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let namespace = self.store.namespace_store().ok_or(Error::Invalid)?;
        for _ in 0..super::CAS_ATTEMPTS {
            let tx = namespace.begin().await?;
            let value = operation(Arc::new(self.view(tx.clone()))).await?;
            if namespace.commit(&tx).await? {
                return Ok(value);
            }
        }
        Err(Error::Conflict)
    }

    pub(super) async fn check_write_fence(
        &self,
        inode: Id,
        fence: Option<WriteFence>,
    ) -> Result<()> {
        let Some(fence) = fence else {
            return Ok(());
        };
        if fence.inode != inode {
            return Err(Error::Invalid);
        }
        let file_key = key(&self.prefix, "inodes", inode);
        let session_key = key(&self.prefix, "sessions", fence.session);
        let locks = read::<FileLocks>(&*self.store, &file_key, FILE_MAGIC).await?;
        let lease = read::<Lease>(&*self.store, &session_key, LEASE_MAGIC).await?;
        if !locks.is_some_and(|(locks, _)| locks.holds(fence))
            || !lease.is_some_and(|(lease, _)| {
                now().is_ok_and(|clock| clock.saturating_add(CLOCK_MARGIN) < lease.expires)
            })
        {
            return Err(Error::LockLost);
        }
        Ok(())
    }
}
