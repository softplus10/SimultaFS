# Header format v17

Header v17 requires namespace v14 with up to 4 KiB canonical embedded revisions, directory page v2, retained roots and GC publication fencing, inode v16 with native user attributes, ACLs and pack lifetimes and immutable-root snapshots (catalog v4). See [online GC](online-gc.md).
Earlier header versions v1–v16 are rejected before volume access.
The stable locator is the S3 object key `header` (under a caller-selected prefix).
All integers in the 16-byte framing prefix are little endian:

```
magic[8] | version:u16 | flags:u16=0 | payload_length:u32 | Postcard payload
```

Magic is `SMTFSHDR` for Header and `SMTFSCFG` for decrypted ProtectedConfig.
Canonical Postcard encoding is required, including no trailing bytes. Struct
field order and enum variant order are part of the schema. Rust memory layouts
are never written to disk. IDs are stored as 16-byte values, not an allocation counter. New keyslot and
filesystem IDs are random UUID v4 values and use canonical UUID text in the CLI.

```
Header {
  filesystem_id: [u8;16],
  keyslots: Vec<Keyslot>,
  protected: SealedRegion,
  extensions: Vec<Extension>,
}
Keyslot {
  id: [u8;16],
  kdf: Algorithm,
  wrapped_master_key: SealedRegion,
  extensions: Vec<Extension>,
}
ProtectedConfig {                       // encrypted, never stored in plaintext
  root_inode: [u8;16],
  naming: NamingConfig,                 // inode names only
  gc: GcPolicy,
  extensions: Vec<Extension>,
}
GcPolicy { interval_seconds:u64, retention_seconds:u64, max_objects:u64 } // v17
// ProtectedConfig v18 appends target_objects:u64 to GcPolicy.
NamingConfig { algorithm: Algorithm, key: [u8;32] }
Algorithm { id: u16, parameters: Vec<u8> }
SealedRegion { algorithm: Algorithm, nonce: Vec<u8>, ciphertext: Vec<u8> }
Extension { kind:u16, required:bool, value:Vec<u8> }
```

Ciphertext includes the AEAD tag. `parameters` encodes a Postcard tuple
`(parameter_schema_version:u16, typed_parameters)`; it is not JSON. ID namespaces
are separate for encryption, password KDF, and naming. See [crypto](crypto.md)
for assigned IDs and schemas. Unknown descriptors can be parsed but never executed.
ProtectedConfig v17 implies a rotation target of 4,000 reservation logs.
A different positive target uses ProtectedConfig v18. The outer header
and its authentication context stay at v17. Upgrade all clients before
writing the new namespace root or changing the target.
The GC interval is 0 through 2³²−1 seconds. Zero selects manual collection.
Retention is a minimum age in seconds, and the object budget must be positive.
Fresh volumes default to a 300-second interval, 86,400 seconds of retention and a
budget of 1,000,000 objects. Manual and scheduled online collection use this
same policy. The object budget uses a positive `u64`. The unsigned Postcard
encoding preserves all previous values. Upgrade all clients before setting
a budget above 4,294,967,295.

The global default inode/chunk encryption descriptors were removed in v4:
each inode owns its common body/chunk encryption profile.

## Authentication and unlock

Password -> Argon2id -> KEK -> unwrap random 32-byte master key.
HKDF derives a separate header configuration key from the master key. The protected
configuration locates root via `HMAC(inode naming key, domain || filesystem ID || root ID)`.
The root inode carries its own wrapped key; its key is not duplicated here.

AAD is a raw domain prefix followed by the canonical Postcard tuple below:

- `SimultaFS/keyslot\0`: `(13, filesystem_id, slot_id, kdf, wrapping_algorithm,
  wrapping_nonce, slot_extensions)`.
- `SimultaFS/header-config\0`: `(13, filesystem_id, keyslots, protected_algorithm,
  protected_nonce, header_extensions)`.

Version is serialized as u16. Header AAD intentionally omits the S3 prefix/key so
headers can be verified offline (`inspect --verify`); volume mount and restore
enforce prefix binding by authenticating the root inode under its full S3 key.
Wrapped-key ciphertexts are bound by the protected
config's AAD; ciphertext is excluded from its own AAD. Modifying slots or public
header metadata requires resealing the protected config with a fresh nonce.
The unlock API selects one explicit slot; it does not run every supplied KDF.
Header creation/unlock and slot addition/replacement/removal are implemented in
memory. The volume layer publishes authenticated edits with one exact ETag CAS.
See [key management](key-management.md) for UUID selection, backup and restore.
Rollback protection and master-key revocation remain future work.

## Limits and extensions

Header and protected plaintext frames: at most 1 MiB each. Keyslots: 1–64,
unique IDs. Parameter bytes: at most 4096. Nonce: at most 64 bytes structurally;
crypto enforces the suite's exact size. Ciphertext: at least a 16-byte tag.
Extensions: at most 64, increasing unique kinds >= 0x8000; unknown optional
extensions are preserved, unknown required extensions are rejected. Lengths are
bounded before allocation. A parsed ciphertext is not authenticated until unlock.
