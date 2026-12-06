# Offline snapshots

Snapshots retain a read-only copy of the entire volume's committed namespace and
metadata. Immutable data records are shared with live files. Ordinary inode CAS,
byte-range conflict checks and background writeback are unchanged; no inode
revision log or writer-wide root CAS is introduced.

## Commands

Use the normal S3 connection environment. Connection, prefix, slot and password
options belong before the snapshot subcommand:

```sh
# First fsync and cleanly unmount ALL clients, including mappings/upload workers.
simultafs snapshot --prefix test/ --password-file /private/password create before-update --offline
simultafs snapshot --prefix test/ --password-file /private/password list

# Read saved metadata/data through the CLI, without making a writable mount.
simultafs snapshot --prefix test/ --password-file /private/password ls before-update /
simultafs snapshot --prefix test/ --password-file /private/password cat before-update documents/file.bin \
  --cache-dir /private/snapshot-cache > recovered.bin

# With ALL clients stopped, recover the saved tree into a NEW directory.
simultafs snapshot --prefix test/ --password-file /private/password restore before-update recovered --offline

# Remove the catalog entry; actual reclamation happens in a later offline GC.
simultafs snapshot --prefix test/ --password-file /private/password delete before-update --offline
simultafs gc --prefix test/ --password-file /private/password --offline --delete
```

Omitting `--password-file` prompts privately. `--slot UUID` selects one of multiple
keyslots. Snapshot selectors accept a name or UUID; an exact name wins. Names are
unique, nonempty, at most 255 UTF-8 bytes, without `/` or NUL, and not `.` or `..`.
Paths are volume-relative with an optional leading slash; `ls /` lists the saved
root. Dot/parent/empty path components are rejected and symlinks are not followed.
`cat` requires a regular file and an explicit private directory for anonymous
plaintext staging files. These commands use the volume's master key/S3 credentials,
as volume administration operations rather than a mounted user's numeric DAC.

Create, delete and restore require `--offline`. This is an operator assertion,
not a distributed lock or client detector. Stop every mount, snapshot reader,
mapping, uploader, collector and other administrator for the whole operation.
Creation includes only successfully committed contents. It does not flush another
process's buffers. Reads/listing need no offline assertion, but do not authorize
GC or protect an open snapshot against concurrent delete/collection.

Restore requires existing parent directories and an unused destination name.
It copies the entire saved root beneath that new directory, preserving numeric
uid/gid/mode, timestamps, hard-link aliases, inline data, sparse holes and raw
symlink targets. IDs and metadata keys are fresh; restored immutable-record keys and
references are shared. Absolute symlink targets stay absolute. Restored
files can be edited independently like COW clones. In-place rollback and read-only
FUSE snapshot mounts are outside this implementation.

## Object layout and encryption

```text
<prefix>header
<prefix><64-hex live inode/index names>
<prefix>packs/<32-hex UUID>                 shared immutable data
<prefix>snapshots/catalog                  encrypted, exact-CAS publication
<prefix>snapshots/<32-hex snapshot UUID>/
    <64-hex inode/index names>             private immutable metadata tree
```

`format` always creates an empty snapshot catalog before publishing the header.
The catalog is required even when there are no snapshots. Missing, malformed or
unauthenticated catalogs fail opening and GC; they are never treated as empty.
No upgrade path is supplied for volumes lacking this required object.

Catalog plaintext uses a canonical `SMTFSSCT` v2 frame containing a name-sorted
vector of up to 1,024 entries and forward-compatible extensions (pre-freeze v1
catalogs are rejected):

```text
Catalog {
  snapshots: Vec<SnapshotInfo>,
  extensions: Vec<Extension>,
}
SnapshotInfo {
  id:[u8;16], name:String, created:Timestamp, root:[u8;16],
  inodes:u64, logical_bytes:u64,
  extensions: Vec<Extension>,
}
```

The `SMTFSSCO` v2 envelope stores the AEAD descriptor, fresh nonce, ciphertext,
and `extensions: Vec<Extension>`.
Its key derives from the master key with filesystem-ID salt and HKDF info
`SimultaFS/v1/snapshot-catalog`. AAD uses domain `SimultaFS/snapshot-catalog\0`,
schema 2, the filesystem ID, full actual catalog key, algorithm, nonce, and
envelope extensions. Extensions follow the object extension rules (at most 64
entries, ascending kinds >= 0x8000, at most 4,096 bytes each; unknown optional
extensions on `CatalogObject`, `Catalog`, and `SnapshotInfo` are preserved
across catalog updates, and unknown required extensions are rejected).
Names and summaries are encrypted; ciphertext is bounded to the existing metadata
limit. Duplicate names/IDs, invalid timestamps, nil IDs and zero inode counts fail
validation before a catalog can be published.

Saved trees retain inode v12, file-index page v4, directory payload v1/v2 and
metadata chunk v2. Each saved inode receives a fresh metadata key. Existing body
IDs are retained within the snapshot namespace, so hard links keep their identity.
File mutation history and POSIX metadata
are preserved. Private index pages are rebuilt rather than retaining live pages
that normal writers can delete. Inode/page AEAD binds the actual snapshot object
key; encrypted objects are resealed, never byte-copied to another S3 key.

Each referenced record's `data_id`/key, cipher suite and extents stay unchanged.
Future live/restored writes use fresh record keys, outside the saved capabilities. Data GETs use
the live pack prefix and original record AAD, even while metadata is read from
the snapshot prefix. Creating or restoring a snapshot performs no data-record
GET/PUT and needs no plaintext file spool. Small inline contents are part of the
copied metadata. Catalog sealing uses the existing AEAD implementations; no new
cryptographic primitive is introduced.

## Capture and publication

1. Authenticate the current header and catalog, reject duplicate names and enforce
   the inventory bound (`--max-objects`, default 100,000).
2. Walk the current root, authenticating inode/index objects, deduplicating hard
   links and checking referenced pack sizes/record bounds against inventory.
   Directory cycles/hard links, dangling inode references and deleted directories
   fail the capture. Symlink target paths are not traversed.
3. Copy each inode and rebuild private indexes under a fresh snapshot prefix.
   Recheck every original inode ETag against the scanned version.
4. Authenticate the completed saved tree and validate its references/summaries;
   recheck original ETags, then publish the catalog entry with one exact CAS.

The catalog and copied tree commit together through the [namespace root
CAS](atomic-namespace.md). Concurrent metadata changes abort an offline scan;
large scans can hit the transaction's bounded read/write sets. Failed preparations
are reclaimed by offline namespace GC. All clients must remain stopped.

Restore scans/authenticates the saved tree, copies it under fresh live inode IDs,
remaps directory entries once per original inode and checks source ETags. The copied metadata and destination attachment publish together with one namespace-root CAS.
Failures can leave unreachable objects for GC. Existing destination names are
never overwritten, and no live volume-root switch is performed.

Work is proportional to saved metadata, not file bytes. Inventory and graph maps
are bounded by `--max-objects`; file indexes use the existing managed memory
budget. Directory listing/materialization retains its existing format limits.
The capture's second inventory includes newly staged objects, so the bound must
also accommodate the metadata copies.

## Collection

Offline GC marks both the live root and every catalog-listed snapshot root.
Each tree's private inodes, file/directory index pages and shared data packs are
retained. Catalog summaries are checked against the authenticated tree. A missing
or corrupt saved dependency aborts the complete scan before any deletion.

Deleting a snapshot only removes its catalog entry by exact CAS. A later exclusive
GC collects unreferenced metadata and packs; a pack is kept if any live file,
snapshot or restored file still references any record in it. Dead records inside
a live pack are not compacted. Reserved snapshot keys are `snapshots/catalog` and
`snapshots/<32 lowercase hex>/<64 lowercase hex>`; unrelated nested keys remain
ignored. GC reports live inode counts separately from retained snapshot inodes.

## Validation

Loopback tests exercise both AEAD suites, zero data GET/PUT during capture/restore,
live overwrite/unlink followed by GC/reopen, snapshot deletion and last-reference
collection, preserved hard links/symlinks/sparse files/attributes, private large
file and directory indexes after live-page retirement, required offline assertions,
inventory bounds, conflicting catalogs, failed publication/restore, cross-volume
catalog authentication and fail-closed missing/corrupt metadata. Codec tests cover
canonical framing, entry limits, duplicate names/IDs and authenticated context.
