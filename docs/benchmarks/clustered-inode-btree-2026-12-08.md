# Clustered inode B+Tree on disposable MinIO (2026-12-08)

Historical v8/namespace-v3 results. See the [write-amplification follow-up](metadata-write-amplification-2026-12-08.md) for the current v9/namespace-v4 implementation.

The ordered global metadata tree and immutable birth-directory placement reduce
cold attribute scans even with 10,000 unrelated files. This is a breaking-format
implementation, tested on disposable volumes only. The existing Drive volume and
production rclone service were not changed.

## Setup and interpretation

- Baseline: PR #11, `1d06e46`, including its expanded byte-bounded caches and
  batched READDIRPLUS. Candidate: the clustered implementation in `1a06571`.
- Debug builds, isolated loopback MinIO on tmpfs. Each S3 attempt is given **50 ms
  additional delay** for attribute reads; actual measured HTTP time also includes
  MinIO/proxy service time. These are single-run wall times, not p95 or Drive results.
- Same metadata TTL (20 s), page/revision cache budgets (8 MiB each), upload
  parallelism 2, S3 limit 8 and READDIRPLUS batching. The new revision-cache index
  and Arc-shared decoded nodes also reduce CPU work; wall-time gains cannot be
  attributed solely to the tree layout. Request counts directly show the read reduction.
- Foreground and background are separate directories. Setup uses the same bounded
  64-file atomic library import added to both source trees, without changing the
  baseline's metadata layout or read path. Setup/upload requests are excluded.
- Measured command: `ls -ln target` after starting a fresh FUSE process. Mount
  initialization is excluded and may already warm the root and its inode leaf.
  This is a first directory attribute scan, not an entirely uninitialized volume
  open and not a Nautilus thumbnail workload.
- Repeat scans run after 1.1 s to expire kernel attributes, within the client root
  TTL. Root revalidation still occurs after TTL expiration (including once during
  the slow baseline 1,000-file scan). Warm zero GETs are not indefinite freshness.
- All names/counts were checked. For each nonempty payload workload, first/last
  file contents were read and compared separately from timing the attribute scan.

## First directory attribute scan

| Foreground | Background files | S3 requests, before → after | Wall time, before → after |
| --- | ---: | ---: | ---: |
| 300 empty | 0 | 320 → 7 | 5.947 → 0.621 s |
| 1,000 empty | 0 | 1,265 → 36 | 29.115 → 2.727 s |
| 300 empty | 10,000 | 773 → 18 | 13.627 → 1.422 s |
| 300 × 4 KiB | 10,000 | 760 → 23 | 14.083 → 1.676 s |
| 300 × 32 KiB | 0 | 320 → 12 | 8.711 → 0.719 s |

All scan requests in this table are GETs. No data-pack GET is needed by attribute
listing. The candidate embeds encrypted inode headers in the ordered leaves;
regular-file data above 256 bytes uses existing immutable packs. Directory name
pages remain a separate index. Directory name lists above the small inline limit
are read through that index.

| Workload | Before page / revision / root GET | After page / revision / root GET | Response body bytes, before → after |
| --- | ---: | ---: | ---: |
| 300 empty, 0 background | 19 / 301 / 0 | 7 / 0 / 0 | 108,610 → 94,769 |
| 1,000 empty, 0 background | 263 / 1001 / 1 | 36 / 0 / 0 | 362,275 → 380,980 |
| 300 empty, 10,000 background | 472 / 301 / 0 | 18 / 0 / 0 | 277,701 → 213,546 |
| 300 × 4 KiB, 10,000 background | 459 / 301 / 0 | 23 / 0 / 0 | 1,506,966 → 276,695 |
| 300 × 32 KiB, 0 background | 19 / 301 / 0 | 12 / 0 / 0 | 9,943,253 → 123,038 |

Read grouping survives the unrelated background inodes because inode routes sort
by birth-group/ID instead of SHA-256 of the complete logical name. Fewer requests
do not necessarily mean fewer bytes: each new leaf contains neighboring headers.

## Repeated attribute scan

| Workload | S3 requests, before → after | Wall time, before → after |
| --- | ---: | ---: |
| 300 empty, 0 background | 0 → 0 | 0.739 → 0.368 s |
| 1,000 empty, 0 background | 0 → 0 | 3.236 → 1.373 s |
| 300 empty, 10,000 background | 0 → 0 | 0.468 → 0.317 s |
| 300 × 4 KiB, 10,000 background | 0 → 0 | 0.872 → 0.367 s |
| 300 × 32 KiB, 0 background | 300 → 0 | 8.058 → 0.317 s |

The baseline 32 KiB workload also exceeds its 8 MiB revision-cache budget
(roughly 9.6 MiB of file payloads alone). A sequential repeated scan therefore
misses all 300 inode revisions again. Compact headers avoid that payload-induced
cache churn; both versions retain the same cache byte budgets.

## Forced single-file metadata writes

Alternate `chmod` 100 times on one file, with a 300-file directory and no added
network delay. This workload seeds through FUSE so the files are owned by the
caller; the default library create API intentionally uses uid 0. Each chmod is a
separate durability barrier and root CAS. These are intentionally unbatched writes.

| Version | S3 requests | Uploaded bytes | Pre-GC growth: objects / bytes | Wall time |
| --- | ---: | ---: | ---: | ---: |
| Before | 400 | 630,073 | 300 / 210,373 | 6.250 s |
| After | 402 | 771,896 | 302 / 352,196 | 5.646 s |

The corresponding 300-file FUSE setup performed exactly 300 root publications
on both versions. The first measured setup increased from 1,738 requests /
3,085,356 uploaded bytes to 3,160 requests / 15,431,900 bytes (about **5.0×**).
Its retained S3-listed object bytes before chmod were 2,339,341 → 14,688,207 bytes
(about **6.3×**). This is a substantial creation/storage regression, not a general
write-performance improvement. The repeated chmod profile is reported separately
because its cost and split behavior differ from growing a directory.

Small revisions still retain their external immutable copies as well as leaf
copies. This implementation therefore does not claim to remove the revision PUT.
COW rewrites a complete leaf and its path. Extra bytes and retained pre-GC space
are a real cost of this read optimization; batching nearby mutations can amortize
it, but explicit durability barriers must not be silently delayed. Physical space
reclamation remains exclusive/offline, and snapshots may retain older pages.

## Correctness validation and limits

- Default `cargo test -j 1 --all-targets -- --test-threads=4`: **294 passed**,
  including **214 library tests**; 14 environment/explicit benchmarks ignored.
- `cargo test -j 1 --features sharing --lib -- --test-threads=4`: **217 passed**.
- `cargo clippy -j 1 --all-targets --all-features -- -D warnings` and formatting passed.
- Explicit disposable real MinIO: **12 tests passed**, covering independent
  clients, stale CAS, overlapping/disjoint writes, cached common commit queues,
  snapshot rebase/GC, key administration and >1,024 logical-orphan pruning. The
  100k physical-object stress test was not repeated in this run; bounded scan and
  >4,096-key guard tests are covered in the default suite.
- Added tests cover three-level mixed insert/delete against a reference map,
  same-leaf disjoint rebase, page-upload failure/ordering, cached child-bound
  validation, root collapse with old snapshots sharing the surviving child,
  stable hardlink/rename IDs, destination-group clones, compact 4/32 KiB file
  headers, unchanged logical encryption AAD and atomic batch failure.
- Root CAS remains the sole publication point; conflicts validate logical keys,
  not complete leaf identities. All preparations finish before publication.
  Snapshot restore assigns new birth groups while preserving aliases.

These workloads create foreground files in their measured directory. Renames and
hardlinks preserve IDs and do not recluster them: a directory assembled from many
birth groups can still require O(N) leaf reads. Large optional inode extensions or symlink payloads
can still spill beyond the 2 KiB embedded-value bound. 50,000 background files,
controlled CPU/peak-RSS profiles, release builds, sustained mixed production
loads and Drive throughput were not
measured here. This result does not establish a universal listing-latency bound.

Header v8 / inode v13 / namespace v3 reject previous formats; there is no in-place
migration. Old/new clients must use separate exported/imported volumes.

## Reproduction and artifacts

Build `simultafs` and `--example directory_seed` for each source version. For the
baseline archive, copy only the example and `volume/bulk_create.rs`, adding
`mod bulk_create;` to `volume/mod.rs`; leave its formats/storage algorithms intact.
Then run (generated disposable credentials remain private):

```sh
python3 scripts/bench-namespace-minio.py \
  --binary /path/to/variant/simultafs --seed-helper /path/to/variant/directory_seed \
  --minio /path/to/minio --label variant --work-dir /path/to/fresh/result \
  --directory-entries 300 --background-entries 10000 \
  --directory-file-bytes 4096 --metadata-cache-seconds 20 \
  --latency-ms 50 --rounds 1 --data-parent /dev/shm
```

Use `--metadata-updates 100 --background-entries 0 --directory-file-bytes 0`
for the metadata-write control. The script stops mounts and deletes disposable
MinIO data in its finalizer. Full sanitized request summaries remain in the local
benchmark artifacts; large per-run JSON files are not checked into the repository.

MinIO: `minio version DEVELOPMENT.GOGET (commit-id=DEVELOPMENT.GOGET)`.

- Baseline executable SHA-256: `7e280296f942fc83f411993bbd5f30abb7d2db8e9d2e073f4f3937228f769640`.
- Candidate executable SHA-256: `1c57d61c7bfd529bd54751f240be01144515f311f9f4edef3d3c29e74758d2a3`.
- MinIO executable SHA-256: `190b95f074b747902c178f27b73a94a05aec9cf8f2c20872b0e23de6b12a5edd`.
