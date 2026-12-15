# Inode v16 and data-chunk v2 formats

Current inode and chunk schemas; previous inode v1–v15 are rejected. Inode v16 stores independent record
IDs/keys in encrypted extent metadata so clones never retain a future-write key.
It retains UUID packs, authenticated slice extents,
encrypted file extent/version trees, sparse holes, link counts, symbolic links,
numeric POSIX metadata. Header is v10; publication uses the [atomic namespace](atomic-namespace.md).
Code lives in `src/format/{header,inode,data_chunk}.rs`. The
[S3/FUSE layer](s3-fuse.md) implements inline directory entries, conditional
object publication and basic POSIX metadata. Multi-object metadata changes commit through one root CAS.

## Inode envelope

`SMTFSINO` + the 16-byte framing convention in [header format](header-format.md),
version 16, followed by canonical Postcard:

```
InodeObject {
  wrapped_inode_key: SealedRegion,
  protected: SealedRegion,          // profile shared by inode body AND its chunks
  extensions: Vec<Extension>,
}
```

The random 32-byte inode key is wrapped using a master-key-derived wrapping key.
Distinct body and metadata-page keys are derived from that inode key using HKDF.
Each immutable record has a fresh random key and ID stored in its encrypted
extent metadata (flat inode or file-index leaf). Record encryption keys derive
from that record key, never the inode key or a file-wide writer key. Wrapping
and body profiles are independently described by the envelope. Creation currently
uses the selected AEAD for both. Both supported AEADs are allowed for wrapping.

Decrypted body has its own `SMTFSINB` frame, version 16:

```
InodeBody {
  id: [u8;16], kind:u8, generation:u64,
  content: InodeContent,
  metadata: Metadata,
  deleted:bool, nlink:u32,
  mutations:Vec<Mutation>,
  xattrs:UserXattrs,
  access_acl:Option<Acl>, default_acl:Option<Acl>,
  writeback_receipt:Option<[u8;16]>,
  extensions: Vec<Extension>,
}
UserXattrs = Inline(BTreeMap<Vec<u8>,Vec<u8>>)
DataContext { id:[u8;16], key:[u8;32] }
Mutation { generation:u64, size_changed:bool, attribute_fields:u8, ranges:Vec<(u64,u64)> }
InodeContent = Inline(Vec<u8>) | Chunks(ChunkedContent) | Indexed(FileRoot)
ChunkedContent {
  size:u64,
  extents:Vec<ChunkSlice>,
}
ChunkSlice {
  offset:u64, len:u32,               // logical file range
  object:[u8;16], record_offset:u32, // pack UUID and record byte position
  chunk_offset:u32, chunk_len:u32,   // source offset and complete plaintext length
  data:DataContext,                 // this record only; never a future-write key
  lifetime: { owner:[u8;16], birth:u64 }, // original owner and conservative birth generation
}
```

The encrypted body stores a canonical, byte-sorted map of Linux `user.*` names
and binary values. Names are 6–255 bytes including the prefix and exclude NUL.
The Inline variant uses Postcard tag 0. The encoded map fits in 16 KiB excluding
the tag. Each ACL independently holds up to 256 ordered
entries, encoded as a Postcard vector of (tag u16, permissions u16, id u32).
Linux xattr version 2 framing is used only at the API boundary. Access ACLs
must agree with the mode. A three-entry access ACL folds into the mode.
Only directories can carry default ACLs. Symlinks carry neither ACLs nor user
attributes. Empty attributes and two absent ACLs cost four bytes per inode.

Postcard enum tags: Inline=0, Chunks=1, Indexed=2. Kind: file=1, directory=2,
symlink=3 (special device/FIFO/socket kinds via `mknod` are not part of the
format). Chunks and Indexed are regular-file-only. Directory payload encoding
is specified in the [S3/FUSE guide](s3-fuse.md).

Extents are ordered and nonoverlapping, within the authenticated file size.
Gaps read as sparse zeroes and require no objects or hole descriptors. Empty files
use Inline([]); a large all-hole file has an empty extent list. Each slice must
fit its source object (`chunk_offset + len <= chunk_len`); references to the same
record must agree on `chunk_len` and its complete data context (ID/key). A UUID pack can contain independently encrypted
records from several inodes. Nonces live in record headers; inode extents contain
no nonce. See [UUID data packs](data-packs.md) for AAD, range reads and GC.

Flat representation limits: inode frame <=1 MiB, regular-file inline <=256 bytes (directory/symlink payloads <=64 KiB), at most 4,096
extents, logical size <=i64::MAX. A physical chunk has 1 byte through 64 MiB
plaintext (format safety bound); the current writer uses an 8 MiB target by
default and never pads smaller writes. Publication promotes files to the
[file index](file-index.md) before the flat limits are reached. Object extensions
have at most 4,096 bytes each and otherwise follow the header extension rules;
unknown optional extensions on both `InodeObject` and `InodeBody` are preserved
across in-place updates and snapshot copies.

The encrypted `writeback_receipt` field holds the optional 16-byte local
writeback intent UUID on a file inode. The receipt commits atomically with the
inode's data references through the root CAS and can survive later edits.
See [encrypted persistent writeback](encrypted-writeback.md) for recovery rules.

For an 8 MiB record A with a 4 KiB overwrite at 1 MiB, the next inode contains
A's unchanged prefix, a new 4 KiB record B, and A's unchanged suffix. Only B uploads;
writing this patch requires no GET of A. Multiple disjoint dirty ranges can become
independent records in one UUID pack. Concurrent inodes can share a pack as well.
Packs upload before the root CAS publishes their inode extent metadata. Runtime commits retain all data
packs; only exclusive volume-wide offline GC can prove a pack has no remaining
references. Automatic data compaction is not performed on fsync.

AEAD authenticates complete records. A cold read downloads a record's complete
nonce/ciphertext/tag range, then selects its logical slice. It does not require the
other records in that pack. Source records can still be larger than the requested
logical range. Adjacent slices of one record with contiguous source offsets merge.

## Complete object hierarchy

```text
Volume header (v13)
├── filesystem_id, keyslots -> master key
└── encrypted config -> root_inode, global naming config
    └── immutable inode revision (v16; mapped through namespace root CAS)
        ├── wrapped_inode_key
        ├── protected (encrypted InodeBody)
        │   ├── id, kind, generation
        │   ├── metadata: uid, gid, mode, atime, mtime, ctime, created
        │   ├── deleted, nlink
        │   ├── mutations: generation, size_changed, attribute_fields, ranges
        │   ├── content
        │   │   ├── Inline: bytes (small file / directory payload / symlink)
        │   │   ├── Chunks: size, ordered ChunkSlice[] (record IDs/keys)
        │   │   └── Indexed: FileRoot
        │   │       ├── size, allocated, inline
        │   │       ├── extents root -> COW branch/leaf pages -> slice records
        │   │       └── versions root + flags -> mutation generations
        │   └── extensions
        └── extensions

Data pack: independently encrypted records, each nonce | ciphertext | tag
Directory payload: name -> child inode id/kind (inline or directory index)
```

The v13 header requires namespace v10 with canonical embedded revisions and GC state;
directory payload encodings are unchanged. Inode v1–v15 and file-index pages
v1–v4 are rejected. Existing volumes require explicit offline conversion,
recreation, or export/import using separate old and new clients. The filesystem
client has no compatibility reader or automatic migration.

## Compact records and metadata chunks

```
nonce | ciphertext | tag
```

There is **no magic, frame, version, algorithm descriptor, or extension array in
a record frame**. File records use the AAD described in [data packs](data-packs.md).
Metadata page chunks retain the original data-chunk v2 AAD below. The authenticated inode envelope supplies the suite, and its body
supplies the expected plaintext length. This context is mandatory for parsing.
XChaCha20-Poly1305 overhead is 24+16=40 bytes, AES-256-GCM-SIV overhead is 12+16=28.
Chunks are borrowed slices when parsed; authentication produces owned plaintext.

All chunks referenced by an inode use its common encryption profile. Changing
that profile requires rewriting the referenced chunks. Each encryption uses a
fresh OS-generated nonce. Nonce/tag bytes are per record; profile parameters are
fixed per inode. The [UUID sharing service](sharing.md) exports independently
encrypted manifests and pack records; its tickets do not expose source inode IDs
or inode keys.

## Authentication context

AAD is raw domain then canonical Postcard tuple. Version is u16; expected chunk
plaintext length is u32. `metadata` in these contexts excludes the region's own
ciphertext. Every context binds the trusted filesystem ID and exact S3 key.

- `SimultaFS/inode-key\0`: `(16, fs_id, object_key,
  (wrapping_algorithm, wrapping_nonce, extensions))`.
- `SimultaFS/inode-body\0`: `(16, fs_id, object_key,
  (full_wrapped_key_region, body_algorithm, body_nonce, extensions))`.
- `SimultaFS/pack-record\0`: `(2, fs_id, object_key,
  (data_id, record_offset, common_algorithm, record_nonce, plaintext_length))`.
- `SimultaFS/data-chunk\0`: `(2, fs_id, object_key,
  (common_algorithm, chunk_nonce, expected_plaintext_length))`.

Record AAD uses the stable data ID, excluding inode ID and logical file
offset/generation to allow immutable reuse.
AEAD prevents swapping locations or metadata, but does not prevent replay of an
entire old, valid inode/header. Generation alone does not solve rollback.

## Publication boundary

Storage integration uploads immutable packs and metadata revisions before atomically
publishing their B+Tree root. See [atomic namespace](atomic-namespace.md) for
wire schemas, read-set validation, ambiguous outcomes and online/offline reclamation.
File byte-range merge and append conflict rules remain unchanged.

Mutation records form a compact last-writer map, ordered by generation. Byte
intervals do not overlap across records; EOF and each explicit attribute bit have
only one last-writer record. Bits 0..4 identify mode, uid, gid, atime and mtime.
The map has no age cutoff. Small files use the flat inode map; larger maps
promote into the separately encrypted [version tree](file-index.md), with EOF and
attribute generations in its inode descriptor. See the concurrency contract for merge and ABA semantics.
