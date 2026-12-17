# Online snapshots

A snapshot retains an immutable namespace tree reference. Creation and deletion
are online catalog edits, published through the same root CAS as mkdir and fsync.
They do not scan or copy inodes, file indexes or directory pages. Capturing a
large volume therefore does not consume one staged write per metadata object.

Directory restore, collection of retired objects and reservation-based
[orphan collection](online-gc.md) can run while mounted. The full inventory
sweep still requires exclusive offline access.

## Commands

Use the normal S3 environment; connection/prefix/password options precede the
snapshot subcommand:

```sh
simultafs snapshot --prefix test/ --password-file /private/password create before-update
simultafs snapshot --prefix test/ --password-file /private/password list
simultafs snapshot --prefix test/ --password-file /private/password ls before-update /
simultafs snapshot --prefix test/ --password-file /private/password cat before-update documents/file.bin \
  --cache-dir /private/snapshot-cache > recovered.bin
simultafs snapshot --prefix test/ --password-file /private/password restore before-update recovered
simultafs snapshot --prefix test/ --password-file /private/password delete before-update

# Stop ALL mounts, snapshot readers, mappings, uploaders and administrators first.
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
other clients. The snapshot stores the committed tree observed at transaction begin
(T0), which is within the create call. Its successful root CAS publishes that
reference, but intervening unrelated file/namespace commits can rebase without
recapturing it. On rebase, the original T0 generation must be at least the
publishing root's GC floor. A catalog conflict or a floor above T0 restarts
capture with a fresh tree and generation. A floor increase leaves already
registered snapshots intact.
The saved reference precedes the catalog edit, so no tree points to itself.
Each attempt uploads reservation logs, catalog changes, COW pages and a
generation delta before the publication CAS. Work depends on catalog size,
tree depth and contention. Capture never enumerates the volume's inodes.

Deleting an entry is also online. After deletion, an open snapshot view
can return ESTALE if online GC reclaims its objects. Stop snapshot readers,
writers and upload workers before a full offline sweep.

## Format and retention

Header v15 requires snapshot catalog v4. Earlier headers and catalogs are rejected.
There is no in-place migration. Export using the old client and import to a fresh
volume. Never point old and new clients at the same volume.

The encrypted logical `snapshots/catalog` lives in the namespace map. `format`
creates it even when empty. Missing/malformed/unauthenticated catalogs fail closed.
Its `SMTFSSCT` plaintext and `SMTFSSCO` envelope use schema 4. Catalog entries are
name-sorted, with unique nonzero IDs, valid timestamps and authenticated references:

```text
SnapshotInfo {
  id: [u8;16], name: String, created: Timestamp, root: [u8;16],
  tree: Reference { id: [u8;16], len: u32 },
  generation: u64,
  extensions: Vec<Extension>,
}
```

The catalog has at most 1,024 entries and the metadata ciphertext size bound.
Unknown optional extensions on catalog/envelope/entries survive edits; unknown
required extensions are rejected. AEAD binds schema 4, filesystem ID, actual
logical catalog key, algorithm, nonce and extensions. The HKDF key domain remains
`SimultaFS/v1/snapshot-catalog`; the separate namespace revision envelope also
binds the physical revision key.

Snapshots share the original immutable B+Tree pages, logical metadata revisions,
inode keys, index pages and data packs. Live writes use COW paths and revisions.
Logical retirement leaves physical objects in place. Offline GC marks metadata
from the live tree and every **currently registered** snapshot tree. A shared page is reused
only with identical authenticated reference length and key range. The caller mark budget is checked before namespace deletion. In offline mode, physical namespace
LIST results are spooled to anonymous private disk before deletion, so an arbitrarily
large retired history does not exhaust candidate memory or invalidate offset tokens.
GC inventory prunes the physical namespace subtree using S3 delimiters; foreign keys
remain accounted for. Spool creation/write failures abort before namespace deletion; preceding GC
phases may already have reclaimed other orphans. The spool uses `TMPDIR` (default
`/tmp`); choose a disk-backed writable directory for large sweeps, especially if
`/tmp` is a tmpfs.

Offline data GC traverses each saved root using its own logical inventory and marks all
referenced packs. The physical pack listing is reused across roots; additional
snapshots do not each trigger a full backing-store LIST. It never checks a saved inode against the live inode's ETag.
For offline collection, only the current catalog registers retained snapshots. Historical catalog bytes
inside saved trees are ordinary immutable values, not recursive retention roots:
a newer snapshot cannot accidentally pin a snapshot already deleted from the
current registry. Whole packs survive while any retained file references a record;
dead records in a live pack are not compacted.

Online GC checks the captured generation against each object's lifetime.
An object born at generation `b` and first retired at `d` stays protected by
any registered snapshot with `b <= generation < d`. The retention period can
also protect recently deleted snapshots. When live references first reach zero, GC counts snapshot IDs in that
interval. Each deletion reduces the saved count once its delta expires. The
separate orphan pass lists reservation logs. See [online GC](online-gc.md).

## Restore and durability boundary

Restore creates a new directory containing the whole snapshot. The parent
must exist. The CLI resolves it to an inode before starting, so a concurrent
rename of that parent moves the destination with it. The legacy `--offline`
flag is optional and has no effect. Restore preserves hard links, sparse files,
symlinks and POSIX metadata with fresh inode IDs and keys. Packs with a live
owner remain shared. When a pack has lost its last live reference, restore
reads the records it needs and encrypts them into fresh packs. Clipped slices
of one record within a file reuse a single new record. Restoring this data
therefore requires additional transfer and storage.

A small restore publishes in one transaction.
A larger restore prepares detached inodes and their pack references in bounded
batches, then publishes the destination directory entry once. Each batch is
limited to 1,024 staged writes and 32 MiB of staged ciphertext. Each new inode,
including its private index and pack-reference changes, must fit a transaction.
The inventory budget applies to the complete scan.

Each batch checks the original snapshot entry against the live catalog.
Unrelated edits can rebase. A changed read set retries only the uncommitted
batch with the same inode IDs and a bounded retry count. Deleting the snapshot
before publication aborts restore, even if the name is reused. A competing
create at the destination wins if it commits first. Restore never overwrites it.
A failed or interrupted restore can leave committed batches of detached
inodes and their pack references. These remain in the namespace tree until
exclusive offline GC removes them. The reservation sweep can reclaim
unpublished uploads. The destination appears only when the final attachment
commits.
Whole-volume rollback remains unimplemented.

Whole-volume rollback must preserve current catalog semantics, monotonic generation
and commit receipts, and fence stale writers before resurrecting old revision IDs.
Simply publishing an old root blob is unsafe.

Snapshots provide committed/crash-consistent state, not application quiescence.
With asynchronous rclone writeback, root acknowledgement may precede Drive flush;
snapshot capture does not add a remote durability barrier. Retain gateway cache
state across restart, and independently drain/verify Drive when that is required.

Inventory-guarded offline transactions may stage logical deletions up to the caller
inventory budget, so GC can also prune more than 1,024 unreachable inode/index keys
in one root CAS. Ordinary writers and metadata-producing restore transactions keep
the existing staging limits. Root ETag validation remains mandatory for the entire
prune; prepared COW memoization stays bounded independently.
