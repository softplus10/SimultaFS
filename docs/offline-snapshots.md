# Online snapshots

A snapshot retains an immutable namespace tree reference. Creation and deletion
are online catalog edits, published through the same root CAS as mkdir and fsync.
They do not scan or copy inodes, file indexes or directory pages. Capturing a
large volume therefore does not consume one staged write per metadata object.

## Commands

Use the normal S3 environment; connection/prefix/password options precede the
snapshot subcommand:

```sh
simultafs snapshot --prefix test/ --password-file /private/password create before-update
simultafs snapshot --prefix test/ --password-file /private/password list
simultafs snapshot --prefix test/ --password-file /private/password ls before-update /
simultafs snapshot --prefix test/ --password-file /private/password cat before-update documents/file.bin \
  --cache-dir /private/snapshot-cache > recovered.bin
simultafs snapshot --prefix test/ --password-file /private/password delete before-update

# Stop ALL mounts, snapshot readers, mappings, uploaders and administrators first.
simultafs snapshot --prefix test/ --password-file /private/password restore before-update recovered --offline
simultafs gc --prefix test/ --password-file /private/password --offline --delete
```

Names/UUIDs select snapshots; exact names win. Names are unique, 1–255 UTF-8 bytes,
without slash/NUL, and cannot be `.` or `..`. Listing prints UUID, creation seconds
and name. Inode/byte summaries are intentionally absent: computing them would
require a full scan. Capture does not validate every descendant for preexisting
corruption; fsck/GC remain separate checks.

`ls` and `cat` use a read-only store pinned to the saved tree, including negative
lookups. They never fall back to live metadata. File and pack writes/deletes are
rejected by that store. The CLI exposes no writable snapshot mount. All commands
use volume administration credentials; they do not apply a mounted user's DAC.

Capture includes committed contents only, and does not flush dirty buffers in
other clients. Its successful root CAS is the capture point: any intervening root
commit invalidates the preparation and capture retries from a fresh tree. The
saved reference precedes the catalog edit in that CAS, so no tree points to itself.
There is one publication CAS, plus catalog revision and COW path writes. Work is
independent of volume inode count, but depends on bounded catalog size/tree depth
and contention; this is not a claim of one HTTP request or constant latency.

Deleting an entry is also online. An already open view retains its saved reference
until a later exclusive GC; readers do not hold distributed pins. Stop snapshot
readers as well as writers before physical collection. There is no age-based or
root-ETag substitute for stopping unpublished uploads.

## Format and retention

Header v6 requires snapshot catalog v3; earlier headers/catalogs are rejected.
There is no in-place migration. Export using the old client and import to a fresh
volume. Never point old and new clients at the same volume.

The encrypted logical `snapshots/catalog` lives in the namespace map. `format`
creates it even when empty. Missing/malformed/unauthenticated catalogs fail closed.
Its `SMTFSSCT` plaintext and `SMTFSSCO` envelope use schema 3. Catalog entries are
name-sorted, with unique nonzero IDs, valid timestamps and authenticated references:

```text
SnapshotInfo {
  id: [u8;16], name: String, created: Timestamp, root: [u8;16],
  tree: Reference { id: [u8;16], len: u32 },
  extensions: Vec<Extension>,
}
```

The catalog has at most 1,024 entries and the metadata ciphertext size bound.
Unknown optional extensions on catalog/envelope/entries survive edits; unknown
required extensions are rejected. AEAD binds schema 3, filesystem ID, actual
logical catalog key, algorithm, nonce and extensions. The HKDF key domain remains
`SimultaFS/v1/snapshot-catalog`; the separate namespace revision envelope also
binds the physical revision key.

Snapshots share the original immutable radix pages, logical metadata revisions,
inode keys, index pages and data packs. Live writes use COW paths and revisions;
logical retirement does not delete physical objects. GC marks metadata from the
live tree and every **currently registered** snapshot tree. A shared page is reused
only with identical authenticated reference length and radix path. Traversal and
physical listing limits are enforced before namespace deletion.

Data GC traverses each saved root using its own logical inventory and marks all
referenced packs. The physical pack listing is reused across roots; additional
snapshots do not each trigger a full backing-store LIST. It never checks a saved inode against the live inode's ETag.
Only the current catalog registers retained snapshots. Historical catalog bytes
inside saved trees are ordinary immutable values, not recursive retention roots:
a newer snapshot cannot accidentally pin a snapshot already deleted from the
current registry. Whole packs survive while any retained file references a record;
dead records in a live pack are not compacted.

## Restore and durability boundary

Subtree restore remains an exclusive, single-attempt metadata copy beneath a new
directory, preserving hard links, sparse files, symlinks and POSIX metadata with
fresh inode IDs/keys. It uses the saved tree as source and shares data-record
capabilities. It remains O(N), subject to 1,024 staged writes / 32 MiB ciphertext /
4,096 read keys and the inventory budget. Concurrent metadata changes abort it.
Large batched restores and whole-volume rollback are not implemented.

Whole-volume rollback must preserve current catalog semantics, monotonic generation
and commit receipts, and fence stale writers before resurrecting old revision IDs.
Simply publishing an old root blob is unsafe. Physical GC also remains offline:
there is no distributed writer epoch or maintenance fence in this implementation.

Snapshots provide committed/crash-consistent state, not application quiescence.
With asynchronous rclone writeback, root acknowledgement may precede Drive flush;
snapshot capture does not add a remote durability barrier. Retain gateway cache
state across restart, and independently drain/verify Drive when that is required.
