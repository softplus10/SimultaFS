//! Optional UUID capability shares. The server never receives decryption keys.
pub mod client;
pub mod server;

use crate::{
    crypto::{self, SecretKey, encryption, kdf},
    storage::s3::ConnectionError,
};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

pub const MAX_MANIFEST: usize = 8 * 1024 * 1024;
pub const PACK_SIZE: usize = 4 * 1024 * 1024;
pub const MAX_PACKS: usize = 100_000;
pub const RECORD_SIZE: usize = 128 * 1024;

#[derive(Serialize, Deserialize, zeroize::Zeroize, zeroize::ZeroizeOnDrop)]
#[serde(deny_unknown_fields)]
pub struct Ticket {
    pub version: u8,
    pub server: String,
    pub id: String,
    pub key: [u8; 32],
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pack {
    pub id: String,
    pub len: u32,
    pub offset: u32,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u8,
    pub size: u64,
    pub packs: Vec<Pack>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    pub manifest: Vec<u8>,
    pub packs: Vec<Grant>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub pack: String,
    pub offset: u32,
    pub len: u32,
}
pub fn record_name(share: &str, pack: &str) -> String {
    format!("SimultaFS/share/v1/{share}/packs/{pack}")
}
pub fn canonical_id(id: &str) -> bool {
    uuid::Uuid::parse_str(id).is_ok_and(|u| u.get_version_num() == 4 && u.to_string() == id)
}
pub fn new_id() -> Result<String, ConnectionError> {
    Ok(uuid::Uuid::from_bytes(crypto::random_uuid()?).to_string())
}
pub fn pack_key(prefix: &str, share: &str, pack: &str) -> String {
    format!("{prefix}{share}/{pack}")
}
pub fn suite() -> Result<crate::format::header::Algorithm, ConnectionError> {
    Ok(encryption::algorithm(encryption::XCHACHA20_POLY1305)?)
}
pub fn seal_manifest(
    id: &str,
    key: &SecretKey,
    manifest: &Manifest,
) -> Result<Vec<u8>, ConnectionError> {
    manifest.validate()?;
    let mut bytes = Zeroizing::new(serde_json::to_vec(manifest)?);
    let suite = suite()?;
    let nonce = encryption::nonce(&suite)?;
    let key = manifest_key(id, key)?;
    encryption::encrypt_in_place(&suite, &key, &nonce, &manifest_aad(id), &mut bytes)?;
    let mut out = nonce;
    out.extend_from_slice(&bytes);
    if out.len() > MAX_MANIFEST {
        return Err("share manifest too large".into());
    }
    Ok(out)
}
pub fn open_manifest(id: &str, key: &SecretKey, bytes: &[u8]) -> Result<Manifest, ConnectionError> {
    if bytes.len() < 40 || bytes.len() > MAX_MANIFEST {
        return Err("invalid share manifest size".into());
    }
    let mut plaintext = Zeroizing::new(bytes[24..].to_vec());
    encryption::decrypt_in_place(
        &suite()?,
        &manifest_key(id, key)?,
        &bytes[..24],
        &manifest_aad(id),
        &mut plaintext,
    )?;
    let manifest: Manifest = serde_json::from_slice(&plaintext)?;
    manifest.validate()?;
    Ok(manifest)
}
/// UUID bytes salt the share's KDF; records use the `DataRecord` purpose.
pub fn share_salt(id: &str) -> Result<[u8; 16], ConnectionError> {
    Ok(*uuid::Uuid::parse_str(id)?.as_bytes())
}
/// The manifest uses its own subkey, never the raw ticket key.
fn manifest_key(id: &str, key: &SecretKey) -> Result<SecretKey, ConnectionError> {
    Ok(kdf::derive(
        key,
        &share_salt(id)?,
        kdf::Purpose::ShareManifest,
    )?)
}
fn manifest_aad(id: &str) -> Vec<u8> {
    format!("SimultaFS/share/v1/{id}/manifest").into_bytes()
}
impl Manifest {
    pub fn validate(&self) -> Result<(), ConnectionError> {
        if self.version != 1 || self.packs.len() > MAX_PACKS {
            return Err("unsupported or oversized share".into());
        }
        let mut size = 0u64;
        let mut ids = std::collections::HashSet::new();
        for pack in &self.packs {
            if !canonical_id(&pack.id)
                || !ids.insert((&pack.id, pack.offset))
                || pack.len == 0
                || pack.len as usize > RECORD_SIZE
                || u64::from(pack.offset) + u64::from(pack.len) + 40
                    > (PACK_SIZE + 1024 * 40) as u64
            {
                return Err("invalid share pack".into());
            }
            size = size
                .checked_add(u64::from(pack.len))
                .ok_or("share size overflow")?;
        }
        if size != self.size {
            return Err("share size mismatch".into());
        }
        Ok(())
    }
}

pub fn http_client() -> Result<reqwest::Client, ConnectionError> {
    Ok(reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(std::time::Duration::from_secs(15))
        .timeout(std::time::Duration::from_secs(120))
        .build()?)
}
pub fn server_url(input: &str) -> Result<String, ConnectionError> {
    let url = reqwest::Url::parse(input)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(
            "share server must be an HTTP(S) URL without credentials, query or fragment".into(),
        );
    }
    Ok(url.as_str().trim_end_matches('/').to_owned())
}
pub async fn read_response(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, ConnectionError> {
    if response.status() != reqwest::StatusCode::OK {
        return Err(format!("share read failed: HTTP {}", response.status()).into());
    }
    let mut response = response;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err("share response exceeds limit".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn manifest_is_authenticated_bound_to_uuid_and_validated() {
        let id = new_id().unwrap();
        let key = SecretKey::generate().unwrap();
        let manifest = Manifest {
            version: 1,
            size: 1,
            packs: vec![Pack {
                id: new_id().unwrap(),
                offset: 0,
                len: 1,
            }],
        };
        let mut bytes = seal_manifest(&id, &key, &manifest).unwrap();
        assert_eq!(open_manifest(&id, &key, &bytes).unwrap().size, 1);
        assert!(open_manifest(&new_id().unwrap(), &key, &bytes).is_err());
        assert!(open_manifest(&id, &SecretKey::generate().unwrap(), &bytes).is_err());
        bytes[24] ^= 1;
        assert!(open_manifest(&id, &key, &bytes).is_err());
        let invalid = Manifest {
            version: 1,
            size: 2,
            packs: manifest.packs,
        };
        assert!(invalid.validate().is_err());
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod integration_tests;
