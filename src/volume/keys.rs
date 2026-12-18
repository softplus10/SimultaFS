//! Authenticated keyslot edits and exact-CAS header administration.
use super::{Error, GcPolicy, Result, Volume, WriterPolicy};
use crate::{
    crypto::{kdf, objects},
    format::{
        header::{Header, MAX_SIZE},
        inode,
    },
    storage::{ObjectStore, s3::PutResult},
};
use std::sync::Arc;

/// A bounded, structurally valid header snapshot. It is untrusted until unlocked.
pub struct HeaderSession {
    store: Arc<dyn ObjectStore>,
    name: String,
    header: Header,
    bytes: Vec<u8>,
    etag: String,
}

/// Restore never overwrites an existing object without its exact ETag.
pub struct RestoreOptions {
    pub expected_filesystem_id: [u8; 16],
    pub expected_etag: Option<String>,
    pub slot: Option<[u8; 16]>,
}

/// Fields omitted from the update retain their authenticated values.
#[derive(Clone, Copy, Debug, Default)]
pub struct GcPolicyUpdate {
    pub interval_seconds: Option<u64>,
    pub retention_seconds: Option<u64>,
    pub max_objects: Option<u64>,
    pub target_objects: Option<u64>,
}

pub(super) fn select_slot(header: &Header, slot: Option<[u8; 16]>) -> Result<[u8; 16]> {
    let id = match slot {
        Some(id) => id,
        None if header.keyslots.len() == 1 => header.keyslots[0].id,
        None => {
            return Err(Error::Other(
                "multiple keyslots; select one with --slot UUID".into(),
            ));
        }
    };
    if !header.keyslots.iter().any(|s| s.id == id) {
        return Err(Error::Other("unknown keyslot UUID".into()));
    }
    Ok(id)
}

impl HeaderSession {
    pub async fn open(store: impl Into<Arc<dyn ObjectStore>>, prefix: &str) -> Result<Self> {
        let store = store.into();
        Volume::validate_policy(
            prefix,
            WriterPolicy {
                chunk_size: inode::MAX_INLINE_SIZE,
                parallelism: 1,
                ..WriterPolicy::default()
            },
        )?;
        let name = format!("{prefix}header");
        let stored = store.get(&name, MAX_SIZE).await?.ok_or(Error::Missing)?;
        Ok(Self {
            header: Header::decode(&stored.bytes)?,
            bytes: stored.bytes,
            etag: stored.etag,
            store,
            name,
        })
    }
    pub fn header(&self) -> &Header {
        &self.header
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
    pub fn etag(&self) -> &str {
        &self.etag
    }
    pub fn verify(&self, slot: Option<[u8; 16]>, password: &[u8]) -> Result<GcPolicy> {
        let id = select_slot(&self.header, slot)?;
        Ok(objects::unlock_header(&self.header, password, &id)?
            .config
            .gc)
    }
    async fn publish(&mut self, next: Header) -> Result<()> {
        let bytes = next.encode()?;
        match self
            .store
            .put(&self.name, bytes.clone(), Some(&self.etag))
            .await?
        {
            PutResult::Applied(etag) => {
                self.header = next;
                self.bytes = bytes;
                self.etag = etag;
                Ok(())
            }
            PutResult::Conflict => Err(Error::Conflict),
        }
    }
    /// Stop mounts and collectors before editing. They read the policy when opening the volume.
    pub async fn set_gc_policy(
        &mut self,
        slot: Option<[u8; 16]>,
        password: &[u8],
        update: GcPolicyUpdate,
    ) -> Result<GcPolicy> {
        let id = select_slot(&self.header, slot)?;
        let mut unlocked = objects::unlock_header(&self.header, password, &id)?;
        let current = unlocked.config.gc;
        let policy = GcPolicy {
            interval_seconds: update.interval_seconds.unwrap_or(current.interval_seconds),
            retention_seconds: update
                .retention_seconds
                .unwrap_or(current.retention_seconds),
            max_objects: update.max_objects.unwrap_or(current.max_objects),
            target_objects: update.target_objects.unwrap_or(current.target_objects),
        };
        policy.validate()?;
        unlocked.config.gc = policy;
        let next = objects::reseal_header(self.header.clone(), &unlocked)?;
        self.publish(next).await?;
        Ok(policy)
    }
    pub async fn change_key(
        &mut self,
        slot: Option<[u8; 16]>,
        old: &[u8],
        new: &[u8],
    ) -> Result<()> {
        let id = select_slot(&self.header, slot)?;
        let next = objects::change_key(
            &self.header,
            &id,
            old,
            new,
            &kdf::argon2id::Parameters::recommended()?,
        )?;
        self.publish(next).await
    }
    pub async fn add_key(
        &mut self,
        slot: Option<[u8; 16]>,
        password: &[u8],
        new: &[u8],
    ) -> Result<[u8; 16]> {
        let id = select_slot(&self.header, slot)?;
        let (next, added) = objects::add_key(
            &self.header,
            &id,
            password,
            new,
            &kdf::argon2id::Parameters::recommended()?,
        )?;
        self.publish(next).await?;
        Ok(added)
    }
    pub async fn remove_key(
        &mut self,
        slot: Option<[u8; 16]>,
        password: &[u8],
        target: [u8; 16],
    ) -> Result<()> {
        let id = select_slot(&self.header, slot)?;
        let next = objects::remove_key(&self.header, &id, password, &target)?;
        self.publish(next).await
    }
    /// Caller must stop all clients first. Authenticate the backup and the root
    /// at the destination prefix before any write, including missing/corrupt headers.
    pub async fn restore(
        store: impl Into<Arc<dyn ObjectStore>>,
        prefix: &str,
        bytes: Vec<u8>,
        password: &[u8],
        options: RestoreOptions,
    ) -> Result<()> {
        let store = store.into();
        Volume::validate_policy(
            prefix,
            WriterPolicy {
                chunk_size: inode::MAX_INLINE_SIZE,
                parallelism: 1,
                ..WriterPolicy::default()
            },
        )?;
        let header = Header::decode(&bytes)?;
        if header.filesystem_id != options.expected_filesystem_id {
            return Err(Error::Other(
                "backup volume ID does not match --expected-id".into(),
            ));
        }
        let name = format!("{prefix}header");
        let current = store.get(&name, MAX_SIZE).await?;
        match (&current, &options.expected_etag) {
            (Some(_), None) => return Err(Error::Exists),
            (Some(current), Some(etag)) if current.etag != *etag => return Err(Error::Conflict),
            (None, Some(_)) => return Err(Error::Conflict),
            _ => {}
        }
        if let Some(current) = &current
            && let Ok(current) = Header::decode(&current.bytes)
            && current.filesystem_id != header.filesystem_id
        {
            return Err(Error::Other(
                "destination header belongs to another volume".into(),
            ));
        }
        // Root names and AEAD bind the backup to this volume and full S3 prefix.
        Volume::open_header(
            store.clone(),
            prefix.into(),
            password,
            options.slot,
            WriterPolicy {
                chunk_size: inode::MAX_INLINE_SIZE,
                parallelism: 1,
                ..WriterPolicy::default()
            },
            header,
        )
        .await?;
        match store
            .put(&name, bytes, options.expected_etag.as_deref())
            .await?
        {
            PutResult::Applied(_) => Ok(()),
            PutResult::Conflict => Err(Error::Conflict),
        }
    }
}
