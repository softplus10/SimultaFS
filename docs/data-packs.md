# UUID data packs (inode v16)

Current pack reference tracking and reclamation are specified in [online GC](online-gc.md).
That protocol supersedes the older offline-only reclamation discussion below.

Encrypted extents use a fixed 16-byte pack ID. The first four bytes encode
the upload epoch in big-endian order and the remaining 12 are random. Epoch
zero identifies a logical [journal binding](encrypted-writeback.md). Direct
packs use the [encrypted physical name](design/reservation-gc.md) for their
epoch and ID. References below use UUID as shorthand for this opaque ID.
There is no per-file data naming secret or allocation/index pair in inode v16.

When an unpublished direct pack expires, the file session uses its local
spool to seal the still-needed ranges under a fresh pack ID. The physical
name is authenticated, so the replacement needs new ciphertext. Multiple
slices of the old pack can be repacked together. Extents from a committed
inode stay valid after the upload epoch closes.

## Wire layout and references

```text
packs/<xx>/<yy>/<encrypted suffix>:
  record 0: nonce | ciphertext | authentication tag
  record 1: nonce | ciphertext | authentication tag
  ...

inode A -> object UUID + record byte offset + plaintext length + logical slice
inode B -> the same object UUID + a different record offset + its logical slice
```

**Nonces are in each data record's header, not in the inode.** The authenticated
inode supplies the cipher suite, physical record start and expected plaintext
length. The encoded length is `nonce_size + plaintext_length + 16`. Each record
uses a fresh independent record key, data ID and nonce. The ID/key are stored in
its encrypted extent metadata, including file-index leaves for large files.
No inode-level shared writer key exists. New records always receive new keys,
including writes by a source or clone after their common records were copied.
AAD binds the filesystem, object key, data ID, physical record offset, suite,
nonce and full plaintext length under the `SimultaFS/pack-record\0` domain, schema 2.
Logical clipping does not change the record or nonce; relocating/compacting a
record requires re-encryption.
Whole-file COW clones retain only their referenced immutable-record capabilities,
with private inode keys and index pages;
see [copy-on-write](copy-on-write.md). No wrapped key is added to pack records.

```rust
ChunkSlice {
    offset: u64,           // logical file start
    len: u32,              // referenced plaintext length
    object: [u8; 16],      // pack UUID
    record_offset: u64,    // nonce header's byte offset in the pack
    chunk_offset: u32,     // source offset within the decrypted record
    chunk_len: u32,        // complete authenticated record plaintext length
    data: DataContext,     // independent record ID + secret key
}
ChunkedContent { size: u64, extents: Vec<ChunkSlice> }
```

Gaps between ordered extents are zero-filled holes. Repeated references to a
record must agree on its full plaintext length. Read requests use exact S3 Range
GETs for complete records and authenticate before copying their referenced slices
into the local spool. `Content-Range` and returned lengths are checked. Records
are deduplicated within a read by `(object, record_offset)`. Reading one record
does not download or decrypt other inodes' records. Large individual records still
require complete-record reads; this is not independently authenticated arbitrary
plaintext-range decryption.

## Packing and fsync

A volume-local pack writer combines disjoint dirty ranges from a session into a
single submission. Each new direct pack holds records for one inode.
Clones can subsequently share records. `--chunk-size` bounds each independently
authenticated record (8 MiB by default, up to 64 MiB). `--pack-size` sets the
plaintext target per object, from the chunk size to 8 GiB (default 32 MiB).
The 1,024-record limit means filling 8 GiB requires records averaging at least
8 MiB. Encryption adds up to 40 bytes per record.
Larger writes split into records and packs. Full packs upload immediately.
Partial packs remain open across write calls; there is no fixed flush timer.
A commit/fsync barrier closes its pending pack before waiting for uploads, so
fsync never waits for more writes to fill a pack. An upload window that cannot accept another pack
also closes its pending pack before waiting for a slot.

When snapshot memory runs short, the writer first waits for an existing upload
to release its reservations. If no upload is running, it closes the pending pack
and waits for that upload. A budget too small for a single snapshot still returns
`NoMemory`; accepted local bytes remain available for an explicit retry. Thus the
pack target is an upper bound: barriers, record limits and memory pressure can
produce smaller packs. Both sizes are local writer policies; neither changes
the on-disk format.

### Large direct packs

On a 64-bit host, an example set of mount options for a single large writer is
`--chunk-size 8388608 --pack-size 8589934592 --spool-mib 20480`.
For targets above 64 MiB, the writer encrypts each record to an anonymous
temporary file, releasing the snapshot memory. Budget disk for plaintext and
ciphertext at the same time. One full pack can require more than 16 GiB of
spool. Provide disk-backed temporary space under `TMPDIR` and additional room
for concurrent writers. Local journal bindings and atomic import batches keep
their 64 MiB limit. Restore can split large objects into smaller packs.

Encrypted objects over 16 MiB on this path use 16 MiB multipart uploads with
a conditional `CompleteMultipartUpload` (`If-None-Match: *`). The endpoint
must enforce this condition. The writer checks the digest before completion
and attempts to abort failed uploads. Configure cleanup of incomplete uploads
for crashes. Only confirmed completion allows publication. A lost response
can leave an unreferenced reserved object for orphan GC.

Record positions are unsigned 64-bit integers throughout the extent, index,
range read and authenticated record context. Postcard encodes existing small
positions identically. Upgrade all readers and maintenance clients before
enabling larger packs. Test a disposable MinIO bucket with
`cargo test --release --test volume_minio multipart_pack -- --ignored --test-threads=1`.
Set `SIMULTAFS_TEST_8GIB_PACK=1` for the full 8 GiB round trip (80 MiB otherwise).

### In-memory packs up to 64 MiB

Memory for snapshots, encryption and pack assembly is reserved before accepting
snapshots into the writer and remains charged through upload. Larger packs
retain the sum of their per-record reservations, including assembly space.
These long-lived reservations use the normal memory ceiling, leaving the existing
25% work headroom for reads/commit work. For example, one full 64 MiB pack reserves
about 192 MiB, versus 96 MiB at the 32 MiB default. The writer waits rather than
assuming `parallelism` such packs fit. The smaller default starts uploads earlier
and leaves room for more concurrent PUTs under the shared memory budget.
Session parallelism bounds outstanding pack receipts. Existing full append
records can upload before fsync; overwrite ranges remain locally mutable until their commit barrier.

Publication has two dependent phases:

1. All referenced UUID packs finish their create-only uploads.
2. Each inode independently publishes its metadata with If-Match CAS.

The pack does not implement a multi-inode transaction or a one-PUT durable log
commit. One inode's CAS failure leaves the successful inode committed. Its data
pack remains intact, and retry can reuse already uploaded records. Pack upload
failure reaches all waiting sessions and leaves accepted local plaintext available
for explicit retry. No inode may publish a reference before its pack receipt succeeds.

## Reclamation and coherence

Runtime inode commits **never delete data packs**, including packs that appear
unreferenced by that inode: another inode may still use them. Exclusive offline
GC marks pack UUIDs from every reachable inode, validates record bounds against
listed object sizes, and deletes a pack only when it has no live inode references.
The `packs/<32 lowercase hex digits>` namespace is reserved for filesystem-owned
objects, alongside the existing 64-hex metadata object names.

Dead records inside a live pack remain stored. Pack compaction and an online
cross-inode reference/reclamation protocol are future work. A failed commit can
also leave unreachable whole packs for offline collection.

Old open snapshots may keep reading retained data packs after another writer's
commit. A new clean open validates the inode ETag and refreshes shared local
working state. Retired metadata revisions remain physically present until exclusive offline GC. Offline GC still requires exclusive
access; it is not safe to sweep while mounts are active.

## Compatibility and validation

Inode envelopes and bodies are v16; file-index pages are v5. Header v17 requires a fresh volume; directory payload encodings are unchanged. Metadata/index pages retain compact data-chunk v2 crypto;
File data uses the record AAD above. Inode v1–v15 volumes and schema-1 data records
are rejected, with no automatic migration, as permitted by the development format policy.

Tests cover one pack for 32 disjoint patches, cross-inode sharing and range reads,
per-record nonce placement, data-ID/offset/object/tag authentication for both AEAD
suites, independent inode-CAS failure, shared upload failure/retry, partial slices,
truncate/re-extension, index promotion and last-inode-reference offline GC.

On 2026-12-01, `cargo test --locked --all-targets` passed 150 default tests;
clippy with warnings denied and the debug build also passed. Seven real MinIO
tests, the development FUSE smoke test and async-close checks passed. The mounted
three-client runner passed all 13 mapping scenarios, 1,050 fsync appends, the
1,200-entry indexed-directory checks and the 1 MiB spool-budget checks. Offline
GC removed 365 unreferenced objects (17,418,691 listed bytes); retained contents
were verified after remount.

The controlled patch test observed one data PUT for 32 separated 4 KiB changes:
131,072 plaintext bytes plus 1,280 bytes of XChaCha20 nonce/tag overhead. The
cross-inode test observed one data PUT for two concurrent 96 KiB submissions and
a cold range read of only one owner's 98,344-byte record. These are request-count
and correctness checks. The [paired MinIO IOPS comparison](benchmarks/uuid-packs-minio-iops-2026-12-01.md)
measures final-only and every-write fsync separately. The
[R2 IOPS comparison](benchmarks/uuid-packs-r2-iops-2026-12-02.md) completed 24 measured
profiles and a separate batched-patch/remount SHA-256 probe. R2 results were mixed
under varying remote conditions; they do not establish a consistent performance gain.

The [paced small-write regression](benchmarks/pack-flushing-loopback-2026-12-02.md)
records the timer reproduction, 16/32/64 MiB comparison and default selection.

The [large pack and RC checks](benchmarks/large-packs-rc-2026-12-17.md)
cover an 8 GiB pack on MinIO and the pages read after checkpoint rebuild.
