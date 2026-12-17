//! Canonical, reversible physical names. Only the reservation inventory and
//! offline pack listing need distinct prefixes. The fixed registers stay put.
use super::*;
use aes_gcm_siv::{Aes256GcmSiv, KeyInit, Nonce, aead::AeadInPlace};
use crypto::{
    kdf::{Purpose, derive},
    naming::hmac_sha256::digest,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Kind {
    Pack,
    Page,
    Value,
    History,
    Scan,
    Release,
    Deletion,
    Rc,
    Cohort,
    Journal,
}
impl Kind {
    const ALL: [Self; 10] = [
        Self::Pack,
        Self::Page,
        Self::Value,
        Self::History,
        Self::Scan,
        Self::Release,
        Self::Deletion,
        Self::Rc,
        Self::Cohort,
        Self::Journal,
    ];
    pub(super) fn gc(kind: &str) -> Self {
        match kind {
            "history" => Self::History,
            "scans" => Self::Scan,
            "releases" => Self::Release,
            "deletions" => Self::Deletion,
            "rc" => Self::Rc,
            _ => unreachable!("unknown GC object kind"),
        }
    }
}

pub(super) struct ObjectNameKey {
    key: SecretKey,
    nonce: SecretKey,
}
impl ObjectNameKey {
    pub(super) fn new(key: &SecretKey, fs: &[u8; 16]) -> Self {
        Self {
            key: derive(key, fs, Purpose::ObjectName).expect("fixed HKDF output length"),
            nonce: derive(key, fs, Purpose::ObjectNonce).expect("fixed HKDF output length"),
        }
    }
    fn encode(&self, kind: Kind, epoch: u64, id: [u8; 16]) -> String {
        let mut msg = Vec::with_capacity(41);
        msg.push(kind as u8);
        msg.extend(epoch.to_be_bytes());
        msg.extend(id);
        let mac = digest(&self.nonce.0, &[&msg]);
        let nonce = Nonce::from_slice(&mac[..12]);
        Aes256GcmSiv::new((&self.key.0).into())
            .encrypt_in_place(nonce, b"SimultaFS/name/v1", &mut msg)
            .expect("fixed length address");
        use std::fmt::Write;
        let mut name = String::with_capacity(106);
        for byte in nonce.iter().chain(&msg) {
            write!(name, "{byte:02x}").unwrap();
        }
        name
    }
    fn decode(&self, s: &str) -> Option<(Kind, u64, [u8; 16])> {
        if s.len() != 106 || !s.is_ascii() {
            return None;
        }
        let mut buf = (0..106)
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
            .collect::<Option<Vec<_>>>()?;
        let mut msg = buf.split_off(12);
        Aes256GcmSiv::new((&self.key.0).into())
            .decrypt_in_place(Nonce::from_slice(&buf), b"SimultaFS/name/v1", &mut msg)
            .ok()?;
        let kind = *Kind::ALL.get(msg[0] as usize)?;
        let epoch = u64::from_be_bytes(msg[1..9].try_into().ok()?);
        let id = msg[9..].try_into().ok()?;
        (epoch > 0 && self.encode(kind, epoch, id) == s).then_some((kind, epoch, id))
    }
}

pub(crate) fn pack_epoch(id: &[u8; 16]) -> u64 {
    u32::from_be_bytes(id[..4].try_into().unwrap()).into()
}
impl NamespaceStore {
    pub(crate) fn current_epoch(&self) -> u64 {
        self.inner
            .known_root
            .lock()
            .unwrap()
            .as_ref()
            .map_or(1, |(s, _)| s.root.gc.current_epoch)
    }
    pub(crate) fn new_pack_id(&self, local: bool) -> Result<[u8; 16]> {
        // Preserve the fixed-width extent and RC keys. Zero is a local WAL
        // identity whose physical revision is chosen by the publishing CAS.
        let mut id = crypto::random_array()?;
        let epoch: u32 = if local {
            0
        } else {
            self.current_epoch().try_into()?
        };
        id[..4].copy_from_slice(&epoch.to_be_bytes());
        Ok(id)
    }
    pub(crate) fn address(&self, kind: Kind, epoch: u64, id: [u8; 16]) -> String {
        let s = self.inner.names.encode(kind, epoch, id);
        let dir = match kind {
            Kind::Pack => "packs",
            Kind::Journal => "namespace/packs",
            _ => "namespace/data",
        };
        let name = format!(
            "{}{dir}/{}/{}/{}",
            self.inner.prefix,
            &s[..2],
            &s[2..4],
            &s[4..]
        );
        #[cfg(test)]
        if matches!(kind, Kind::Page | Kind::History) {
            note_test_key(
                &name,
                if kind == Kind::Page {
                    "/namespace/pages/"
                } else {
                    "/namespace/history/"
                }
                .into(),
            );
        }
        name
    }
    pub(crate) fn parse_address(&self, key: &str) -> Option<(Kind, u64, [u8; 16])> {
        let rel = key.strip_prefix(&self.inner.prefix)?;
        let s = rel
            .strip_prefix("packs/")
            .or_else(|| rel.strip_prefix("namespace/data/"))
            .or_else(|| rel.strip_prefix("namespace/packs/"))?;
        if s.len() != 108 || s.as_bytes()[2] != b'/' || s.as_bytes()[5] != b'/' {
            return None;
        }
        let (kind, e, id) = self.inner.names.decode(&s.replace('/', ""))?;
        if (kind == Kind::Journal) != rel.starts_with("namespace/packs/")
            || (kind == Kind::Pack) != rel.starts_with("packs/")
            || kind == Kind::Cohort
            || (kind == Kind::Pack && pack_epoch(&id) != e)
        {
            return None;
        }
        Some((kind, e, id))
    }
    pub(crate) fn pack_name(&self, id: [u8; 16]) -> String {
        let epoch = pack_epoch(&id);
        if epoch == 0 {
            format!(
                "{}packs/{}",
                self.inner.prefix,
                uuid::Uuid::from_bytes(id).simple()
            )
        } else {
            self.address(Kind::Pack, epoch, id)
        }
    }
    pub(crate) fn pack_id(&self, key: &str) -> Option<[u8; 16]> {
        if let Some((Kind::Pack, _, id)) = self.parse_address(key) {
            return Some(id);
        }
        let tail = key
            .strip_prefix(&self.inner.prefix)?
            .strip_prefix("packs/")?;
        let id = uuid::Uuid::parse_str(tail).ok()?.into_bytes();
        (pack_epoch(&id) == 0 && self.pack_name(id) == key).then_some(id)
    }
    pub(crate) fn cohort(&self, epoch: u64) -> String {
        self.inner.names.encode(Kind::Cohort, epoch, [0; 16])
    }
    pub(super) fn log_epoch(&self, key: &str) -> Option<u64> {
        let (cohort, id) = key
            .strip_prefix(&self.inner.prefix)?
            .strip_prefix("namespace/reservations/")?
            .split_once('/')?;
        let (Kind::Cohort, e, zero) = self.inner.names.decode(cohort)? else {
            return None;
        };
        if zero != [0; 16] {
            return None;
        }
        (uuid::Uuid::parse_str(id).ok()?.simple().to_string() == id).then_some(e)
    }
}
