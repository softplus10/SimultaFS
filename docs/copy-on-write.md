# Whole-file copy-on-write clones

`simultafs clone SOURCE DESTINATION` creates a regular file in the same volume,
sharing the source's committed immutable data records. Both paths are relative
to the volume root; one leading `/` is accepted. For example, with the usual S3
connection environment configured:

```sh
simultafs clone documents/source.bin documents/copy.bin \
  --prefix test/ --password-file /private/password
```

Omitting `--password-file` prompts privately. `--slot UUID` selects a keyslot when
the volume has multiple slots. Parent directories must exist. Existing destination
entries are never replaced. Dot/parent/empty path components are rejected, and
symlinks are not followed. Directory and symlink cloning are unsupported.

The library entry point is `Volume::clone_file(source_id, parent_id, name)`.
The CLI is an authenticated volume administration operation, using the volume's
S3 credentials/master key; it is not governed by a mounted user's local DAC checks.
This first implementation does not add FUSE FICLONE/FICLONERANGE or range-copy
callbacks or sharing grants. Persistent [offline snapshots](offline-snapshots.md)
copy the committed metadata tree separately and reuse the same data records.

## Keys and record identity

Inode v12 extents contain `data: DataContext { id, key }` for each immutable
record. Its key is an independent random 32-byte secret and its ID is a random
UUID. These fields live in the encrypted inode body or file-index leaf, never
in the pack record. There is no inode-wide data key. In-memory contexts redact
keys in Debug and zeroize on drop.

Each clone receives a fresh inode ID and metadata key. It copies the referenced
record capabilities and extents. Record encryption keys derive via HKDF label
`SimultaFS/v1/data-record`; metadata pages retain inode-key-derived keys. Record
AAD schema 2 binds the record data ID, filesystem ID, actual pack key, physical
offset, suite, nonce and length, independently of inode identity/logical slices.

Every new record written by either file receives a fresh key/ID. A recipient
knowing all of a clone's old record keys therefore cannot decrypt future source
records, even if it obtains their ciphertext and descriptors. Reusing an existing
immutable record retains its key; this does not encrypt any new plaintext under it.
A clone starts at generation zero with empty history/link count one; metadata is
copied with new creation/ctime. Inline contents are resealed under the new inode
key; sparse holes remain holes.

## Preparing a sharing copy

A normal administrative COW clone is not an exact-range sharing boundary: a
slice's key opens the complete historical record, which can include overwritten
or truncated bytes outside that slice. A future grant builder must use the
preparation path rather than handing out such source capabilities directly:

```sh
simultafs clone documents/source.bin documents/share.bin --for-share \
  --cache-dir /private/share-cache --prefix test/ --password-file /private/password
```

`Volume::clone_file_for_share` reads the captured committed logical file, merging
its current slices/patches, and writes all visible allocated ranges into fresh
records/keys. No source record key or mutation history is stored in the result.
Contiguous visible ranges are coalesced; holes remain implicit, so a huge sparse
file does not require copying zeroes. Only current inline bytes are resealed for
small files. In contrast to the normal COW clone, this path performs data reads
and re-encryption/uploads. It requires a private staging directory and uses bounded
buffers/commit barriers while building an unlinked destination inode. A barrier
runs after `pack_size` copied bytes (at most 64 MiB plus one record if the sizes
do not divide evenly), and once at the end. Completed target spool ranges are
evicted before the next batch. This bounds staged plaintext without publishing
a new inode version for every record.

The original file is not rewritten. A changed source ETag observed through final
validation aborts publication; failed builds leave unreachable objects for offline
GC. The captured committed version is the sharing boundary, not another mount's
uncommitted buffers: fsync those first. Conflicting application writes still obey
the existing CAS/merge contract. Completion only attaches the independent copy;
it does not serialize a grant, distribute an inode key/S3 permissions, or revoke
an already delivered capability. Future source writes already use independent
record keys, so no source-wide key rotation at sharing time is necessary.

## Publication and concurrency

A normal COW clone loads one committed source version and authenticates its metadata.
If concurrent source updates retire index pages during loading, the normal bounded
missing-page refresh retries against a newer source version. Once metadata is
loaded, later source changes do not alter the copy. Uncommitted writes in another
process or mount are excluded; fsync them before invoking clone if needed.

Data records are neither fetched nor uploaded. Large extent indexes are materialized
under the normal memory budget and rebuilt into private pages with the new inode
key. Cloning is proportional to extent metadata, not file bytes; it is not a
constant-time index-root clone. Index roots/pages are not shared, so normal source
page retirement remains safe.

All clone index pages upload before a create-only inode PUT. Only then is the
destination entry published by the existing directory CAS. Competing creates
cannot overwrite an existing name. A failure can leave an unreachable inode or
index pages for offline GC; there is no cross-object transaction/recovery log.
Clones retain no runtime dependency on the source inode.

## Reclamation and compatibility

Runtime commits retain data packs. Exclusive offline GC marks pack references
from all reachable files, including clones, and only deletes a pack after its
last reachable reference disappears. Deleting or overwriting the source cannot
reclaim records still referenced by a clone. [Offline pack compaction](pack-compaction.md)
can rewrite partially occupied packs that are exclusive to their original inode.

Inode envelopes/bodies are v12 and file-index pages are v4. Record AAD retains
schema 2. Header v6 introduces atomic namespace storage; directory payloads and metadata chunk v2 keep their encodings.
Inode v1–v11 volumes are rejected; no in-place migration is provided.

Loopback tests cover both cipher suites, zero data I/O during clone, overlapping
independent writes, truncate/re-extension, inline/empty/sparse files, clone chains,
reopening a volume, private indexes after source page retirement, failed and
competing publications, and offline GC through the last clone reference.
Security tests additionally give a simulated recipient old clone capabilities
and future source record descriptors/ciphertext, verify decryption fails for both
suites, and verify sharing preparation excludes overwritten source bytes/keys.
