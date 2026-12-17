//! Publisher and recipient flows, kept out of the CLI so they can be tested end to end.
use super::{
    Grant, MAX_MANIFEST, MAX_PACKS, Manifest, PACK_SIZE, Pack, RECORD_SIZE, Registration, Ticket,
    canonical_id, http_client, new_id, open_manifest, pack_key, read_response, record_name,
    seal_manifest, server_url, share_salt, suite,
};
use crate::{
    crypto::{self, SecretKey, objects},
    format::{data_chunk::RecordContext, inode},
    storage::{
        ObjectStore,
        s3::{ConnectionError, PutResult},
    },
    volume::CommittedView,
};
use std::{fs::OpenOptions, io::Write, os::unix::fs::OpenOptionsExt, path::Path};
use zeroize::Zeroizing;

/// Rejects share prefixes that overlap the source volume in either direction,
/// so neither side's listing or GC can reach the other's objects.
pub fn check_prefix(share_prefix: &str, volume_prefix: &str) -> Result<(), ConnectionError> {
    if share_prefix.is_empty()
        || !share_prefix.ends_with('/')
        || share_prefix.len() > 800
        || share_prefix.starts_with(volume_prefix)
        || volume_prefix.starts_with(share_prefix)
    {
        return Err("share prefix must end in / and must not overlap the volume prefix".into());
    }
    Ok(())
}

/// An uploaded share whose packs exist in S3 but which is not yet registered.
pub struct Prepared {
    pub id: String,
    key: Zeroizing<[u8; 32]>,
    pub registration: Registration,
}
impl Prepared {
    pub fn ticket(&self, server: &str) -> Ticket {
        Ticket {
            version: 1,
            server: server.to_owned(),
            id: self.id.clone(),
            key: *self.key,
        }
    }
}

/// Repack one regular file's visible bytes from a pinned, committed tree.
/// Every uploaded object key is pushed to `uploaded` before returning, even on
/// error, so callers can clean up.
pub async fn prepare(
    view: &CommittedView,
    file: [u8; 16],
    cache: &Path,
    store: &dyn ObjectStore,
    share_prefix: &str,
    uploaded: &mut Vec<String>,
) -> Result<Prepared, ConnectionError> {
    let loaded = view.load(file).await?;
    if loaded.body.kind != inode::FILE {
        return Err("only regular files can be shared".into());
    }
    let mut input = view.file(loaded, cache)?;
    let size = input.size();
    if size.div_ceil(RECORD_SIZE as u64) > MAX_PACKS as u64 {
        return Err("file exceeds share record limit".into());
    }
    let id = new_id()?;
    let key = Zeroizing::new(crypto::random_array::<32>()?);
    let secret = SecretKey::from_bytes(*key);
    let suite = suite()?;
    let salt = share_salt(&id)?;
    let mut manifest = Manifest {
        version: 1,
        size,
        packs: vec![],
    };
    let mut grants = Vec::new();
    let mut position = 0;
    while position < size {
        let pack = new_id()?;
        let name = record_name(&id, &pack);
        let mut bytes = Vec::new();
        let mut plaintext_size = 0;
        while position < size && plaintext_size < PACK_SIZE {
            let count = (size - position).min(RECORD_SIZE as u64) as usize;
            let plaintext = Zeroizing::new(input.read(position, count).await?);
            if plaintext.len() != count {
                return Err("short read from pinned source".into());
            }
            let offset = u32::try_from(bytes.len())?;
            let context = RecordContext {
                filesystem_id: &salt,
                data_id: &salt,
                object_key: &name,
                offset: u64::from(offset),
            };
            let record = objects::seal_record(&secret, &context, &suite, &plaintext)?;
            grants.push(Grant {
                pack: pack.clone(),
                offset,
                len: u32::try_from(record.len())?,
            });
            manifest.packs.push(Pack {
                id: pack.clone(),
                offset,
                len: count as u32,
            });
            bytes.extend_from_slice(&record);
            position += count as u64;
            plaintext_size += count;
        }
        let object = pack_key(share_prefix, &id, &pack);
        match store.put_data(&object, bytes, None).await? {
            PutResult::Applied(_) => uploaded.push(object),
            PutResult::Conflict => return Err("share pack UUID collision".into()),
        }
    }
    let registration = Registration {
        manifest: seal_manifest(&id, &secret, &manifest)?,
        packs: grants,
    };
    Ok(Prepared {
        id,
        key,
        registration,
    })
}

pub async fn register(
    server: &str,
    admin: &str,
    prepared: &Prepared,
) -> Result<(), ConnectionError> {
    let response = http_client()?
        .post(format!("{}/v1/shares/{}", server_url(server)?, prepared.id))
        .bearer_auth(admin)
        .json(&prepared.registration)
        .send()
        .await?;
    if response.status() != reqwest::StatusCode::CREATED {
        return Err(format!("share registration failed: HTTP {}", response.status()).into());
    }
    Ok(())
}

pub async fn revoke(server: &str, admin: &str, id: &str) -> Result<(), ConnectionError> {
    if !canonical_id(id) {
        return Err("invalid share UUID".into());
    }
    let response = http_client()?
        .delete(format!("{}/v1/shares/{id}", server_url(server)?))
        .bearer_auth(admin)
        .send()
        .await?;
    if response.status() != reqwest::StatusCode::NO_CONTENT {
        return Err(format!("share revocation failed: HTTP {}", response.status()).into());
    }
    Ok(())
}

/// Download, authenticate and decrypt a share into a new 0600 file. The output
/// is removed if any transfer or cryptographic check fails.
pub async fn receive(ticket: &Ticket, output: &Path) -> Result<(), ConnectionError> {
    if ticket.version != 1 || !canonical_id(&ticket.id) {
        return Err("invalid share ticket".into());
    }
    let server = server_url(&ticket.server)?;
    let secret = SecretKey::from_bytes(ticket.key);
    let client = http_client()?;
    let url = format!("{server}/v1/shares/{}", ticket.id);
    let encrypted = read_response(client.get(&url).send().await?, MAX_MANIFEST).await?;
    let manifest = open_manifest(&ticket.id, &secret, &encrypted)?;
    let mut out = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(output)?;
    let result = async {
        let salt = share_salt(&ticket.id)?;
        let suite = suite()?;
        for pack in manifest.packs {
            let count = pack.len as usize + 40;
            let response = client
                .get(format!("{url}/packs/{}", pack.id))
                .query(&[("offset", pack.offset), ("len", count as u32)])
                .send()
                .await?;
            let bytes = read_response(response, count).await?;
            let name = record_name(&ticket.id, &pack.id);
            let context = RecordContext {
                filesystem_id: &salt,
                data_id: &salt,
                object_key: &name,
                offset: u64::from(pack.offset),
            };
            let plaintext = objects::open_record(&secret, &context, &suite, pack.len, &bytes)?;
            out.write_all(&plaintext)?;
        }
        out.sync_all()?;
        Ok::<_, ConnectionError>(())
    }
    .await;
    if result.is_err() {
        drop(out);
        let _ = std::fs::remove_file(output);
    }
    result
}
