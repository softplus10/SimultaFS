//! Names are 64 lowercase hex characters, without revealing object type.
pub mod hmac_sha256;
use crate::{
    crypto::{Error, Result},
    format::header::{Algorithm, NamingConfig},
};

pub const HMAC_SHA256: u16 = 1;
pub fn algorithm() -> Result<Algorithm> {
    Ok(Algorithm::from_parameters(HMAC_SHA256, 1, &())?)
}
fn validate(config: &NamingConfig) -> Result<()> {
    if config.algorithm.id != HMAC_SHA256 {
        return Err(Error::UnsupportedAlgorithm(config.algorithm.id));
    }
    config.algorithm.decode_parameters::<()>(HMAC_SHA256, 1)?;
    Ok(())
}
pub fn inode(
    config: &NamingConfig,
    filesystem_id: &[u8; 16],
    inode_id: &[u8; 16],
) -> Result<String> {
    validate(config)?;
    Ok(hmac_sha256::name(
        &config.key,
        &[b"SimultaFS/inode-name/v1\0", filesystem_id, inode_id],
    ))
}
pub fn chunk(
    config: &NamingConfig,
    filesystem_id: &[u8; 16],
    allocation_id: &[u8; 16],
    index: u64,
) -> Result<String> {
    validate(config)?;
    Ok(hmac_sha256::name(
        &config.key,
        &[
            b"SimultaFS/chunk-name/v1\0",
            filesystem_id,
            allocation_id,
            &index.to_le_bytes(),
        ],
    ))
}

/// Immutable placement hint, domain-separated from public logical AAD names.
pub fn birth_group(config: &NamingConfig, fs: &[u8; 16], parent: &[u8; 16]) -> Result<[u8; 8]> {
    validate(config)?;
    let tag = hmac_sha256::name(
        &config.key,
        &[b"SimultaFS/inode-birth-group/v1\0", fs, parent],
    );
    Ok(u64::from_str_radix(&tag[..16], 16)
        .expect("hex HMAC")
        .to_be_bytes())
}

/// Return the opaque physical/AAD component of an ordered inode route.
pub fn route_hmac(key: &str) -> Option<&str> {
    let route = key.strip_prefix("~inode:")?;
    let (id, name) = route.split_once(':')?;
    if id.len() != 32
        || name.len() != 64
        || !id
            .bytes()
            .chain(name.bytes())
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    {
        return None;
    }
    Some(name)
}
