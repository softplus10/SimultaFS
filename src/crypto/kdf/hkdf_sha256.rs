use crate::crypto::{Result, SecretKey};
use hkdf::Hkdf;
use sha2::Sha256;

pub enum Purpose {
    Header,
    InodeWrapping,
    InodeBody,
    DataChunk,
    DataRecord,
    SnapshotCatalog,
    FileIndexNaming,
    Namespace,
    ObjectName,
    ObjectNonce,
    ShareManifest,
    LocalWriteback,
    WritebackExport,
}
impl Purpose {
    fn label(&self) -> &'static [u8] {
        match self {
            Self::Header => b"SimultaFS/v1/header-config",
            Self::InodeWrapping => b"SimultaFS/v1/inode-wrapping",
            Self::InodeBody => b"SimultaFS/v1/inode-body",
            Self::DataChunk => b"SimultaFS/v1/data-chunk",
            Self::DataRecord => b"SimultaFS/v1/data-record",
            Self::SnapshotCatalog => b"SimultaFS/v1/snapshot-catalog",
            Self::ObjectName => b"SimultaFS/v1/object-name",
            Self::ObjectNonce => b"SimultaFS/v1/object-nonce",
            Self::Namespace => b"SimultaFS/v1/namespace",
            Self::ShareManifest => b"SimultaFS/v1/share-manifest",
            Self::WritebackExport => b"SimultaFS/v1/writeback-export",
            Self::FileIndexNaming => b"SimultaFS/v1/file-index-name",
            Self::LocalWriteback => b"SimultaFS/v1/local-writeback",
        }
    }
}
/// HKDF-SHA256, filesystem ID as salt, fixed purpose label as info.
pub fn derive(key: &SecretKey, filesystem_id: &[u8; 16], purpose: Purpose) -> Result<SecretKey> {
    let mut out = SecretKey([0; 32]);
    Hkdf::<Sha256>::new(Some(filesystem_id), &key.0)
        .expand(purpose.label(), &mut out.0)
        .map_err(|_| crate::crypto::Error::Invalid("HKDF output length"))?;
    Ok(out)
}
