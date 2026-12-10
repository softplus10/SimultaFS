# Shared B+Tree engine comparison (2026-12-10)

The later [packing/embedding comparison](btree-policy-tuning-2026-12-10.md)
tunes the shared engine. The measurements below retain the original uniform
128-item / 16 KiB policy and 2 KiB embedded-value limit.

This compares three independent mutation engines with the
[shared immutable engine](../shared-btree.md) and its common packing/merge policy.
Individual deletion and indexed-file updates use fewer requests and uploaded
bytes, while bulk directory creation takes longer. A common engine is viable;
identical packing settings do not improve every workload.
The experiment uses fresh loopback MinIO volumes. It does not access the existing
Drive volume or its rclone gateway.

## Versions and method

- Before: `6e54c93c7a1bbb90ad28eda7b61f524cda730b9b`, header v9 / namespace v4 /
  directory page v1. The same benchmark source was copied into a detached checkout.
- Shared: the working-tree implementation in `src/btree.rs`, header v10 /
  namespace v5 / directory page v2. There is no in-place migration. File-index
  page v4 and inode v13 retain their encodings.
- Both candidates use `cargo build --locked --example btree_bench`, the same
  Cargo.lock and Rust 1.100.1, with the default dev profile: opt-level 0, debug
  assertions and debug information. These timings do **not** establish release
  CPU performance.
- Six sequential runs alternate order: before/shared, shared/before,
  before/shared. Every run starts a new MinIO, bucket, volume and cache directory.
  Tables use each metric's median over three runs; time ranges show min–max.
  UUIDs and inode placement vary between runs. This is a shared eight-CPU x86_64
  Linux host, not a dedicated performance machine.
- MinIO data lives on tmpfs (`/dev/shm`), with no artificial network delay.
  One API client uses writer parallelism 2, S3 request limit 8 and metadata TTL
  20 seconds. A local HTTP proxy records attempts, including conditional GETs,
  retries and conflicts. Uploaded bytes are HTTP request bodies, including
  encryption/framing, excluding headers. They are not retained storage size.
- Setup, password derivation, bucket/volume creation and opening fresh clients
  occur outside phase timers. `directory_cold_*` and `file_index_cold_reads`
  mean a newly opened client **after open**; opening already warms some namespace
  metadata. The repeated directory list uses that same client. Only
  `namespace_cold_scan` explicitly starts with empty namespace caches.
  Recorded peak client RSS includes the whole program, including password
  derivation, rather than isolating tree memory.
- Volume operations exercise the directory/file tree, global metadata tree,
  encryption, data packs and root CAS together. File-phase gains do not isolate
  the file-index algorithm. This compares the refactor **and** policy changes;
  it does not isolate the cost of abstraction alone.
- Each run verifies directory counts and inode kinds, indexed-file sample bytes,
  truncation/EOF, all surviving namespace values and a pinned old namespace tree.
  An executable failure or failed verification aborts the runner.

The common policy allows 128 items, targets 16 KiB by measured Postcard item
size, retains the 64 KiB hard limit, selectively merges changed-neighbor
boundaries and removes empty nodes/single-child roots. The previous directory
limit was 64; namespace branches allowed 32. Bulk builds and incremental edits
now use one packer with the same limits across all three uses. Encryption
ownership, the 2 KiB embedded-revision threshold, caches and root CAS remain
outside the engine.

## Workloads

| Phase | Work |
| --- | --- |
| Directory create | 1,000 empty files in batches of 64 |
| Directory point insert | 32 individually committed names interleaved with existing names |
| Directory delete | Individually unlink 500 alternating original names |
| Directory lists/attributes | List the remaining 532 names; repeat; fresh-client list and inode loads |
| File-index build | Commit 2,048 one-byte sparse extents, one byte apart; require an indexed inode |
| File-index updates | 32 separate write/commit operations at scattered offsets |
| File-index reads | 64 verified byte reads from a new client/file handle |
| File-index truncate | Retain the first 256 extents, commit and verify EOF |
| Namespace build | 1,000 values of 24/512/2,048/4,096 bytes, in batches of 64 |
| Namespace updates | 32 separate conditional replacements with 1,024-byte values |
| Namespace scan | Verify all 1,000 values through an empty-cache namespace view |
| Namespace delete | Delete the first 750 keys in batches of 64; verify survivors and the pinned tree |

## Wall time

Seconds, median (min–max). Changes compare medians; three runs are not a
statistical significance or p95 claim. Small timings with overlapping ranges
should be read alongside the HTTP counts.

| Phase | Before, seconds | Shared, seconds | Change |
| --- | ---: | ---: | ---: |
| `directory_create` | 14.310 (13.838–14.884) | 16.525 (16.465–16.889) | +15.5% |
| `directory_point_insert` | 3.775 (3.727–3.863) | 3.661 (3.443–3.676) | -3.0% |
| `directory_delete` | 64.776 (63.451–65.903) | 58.761 (55.952–60.834) | -9.3% |
| `directory_cold_list` | 0.055 (0.046–0.070) | 0.065 (0.053–0.083) | +18.7% |
| `directory_warm_list` | 0.028 (0.020–0.039) | 0.030 (0.013–0.031) | +9.0% |
| `directory_cold_attributes` | 1.398 (1.391–1.422) | 1.299 (1.258–1.398) | -7.1% |
| `file_index_build` | 1.760 (1.629–1.767) | 1.607 (1.582–1.759) | -8.7% |
| `file_index_point_updates` | 9.295 (8.704–9.647) | 8.383 (8.310–8.878) | -9.8% |
| `file_index_cold_reads` | 1.717 (1.692–1.781) | 1.708 (1.686–1.782) | -0.5% |
| `file_index_truncate` | 0.281 (0.278–0.285) | 0.283 (0.229–0.332) | +0.7% |
| `namespace_build` | 2.612 (2.604–2.615) | 2.702 (2.641–2.762) | +3.4% |
| `namespace_point_updates` | 1.703 (1.702–1.721) | 1.746 (1.721–1.847) | +2.5% |
| `namespace_cold_scan` | 3.795 (3.786–3.822) | 3.945 (3.880–4.208) | +3.9% |
| `namespace_delete` | 0.669 (0.660–0.673) | 0.651 (0.642–0.709) | -2.8% |

## GETs, PUTs and uploaded bytes

Before → shared, medians. Each metric is aggregated independently. MiB means
1,048,576 bytes. The [sanitized raw measurements](shared-btree-2026-12-10.json)
include individual runs, request categories/statuses, downloaded bytes, binary
SHA-256 values, the MinIO binary hash and the shared harness hash.

| Phase | GETs | PUTs | Uploaded MiB |
| --- | ---: | ---: | ---: |
| `directory_create` | 16 → 16 | 312 → 314 | 3.049 → 3.020 |
| `directory_point_insert` | 32 → 32 | 267 → 200 | 1.785 → 1.670 |
| `directory_delete` | 506 → 501 | 4027 → 2792 | 28.478 → 22.167 |
| `directory_cold_list` | 2 → 6 | 0 → 0 | 0.000 → 0.000 |
| `directory_warm_list` | 0 → 0 | 0 → 0 | 0.000 → 0.000 |
| `directory_cold_attributes` | 34 → 37 | 0 → 0 | 0.000 → 0.000 |
| `file_index_build` | 1 → 1 | 27 → 22 | 0.286 → 0.266 |
| `file_index_point_updates` | 32 → 32 | 334 → 222 | 2.205 → 1.623 |
| `file_index_cold_reads` | 84 → 81 | 0 → 0 | 0.000 → 0.000 |
| `file_index_truncate` | 1 → 1 | 7 → 4 | 0.047 → 0.028 |
| `namespace_build` | 16 → 16 | 351 → 344 | 1.838 → 1.806 |
| `namespace_point_updates` | 32 → 32 | 140 → 114 | 0.515 → 0.561 |
| `namespace_cold_scan` | 305 → 309 | 0 → 0 | 0.000 → 0.000 |
| `namespace_delete` | 12 → 12 | 42 → 36 | 0.155 → 0.145 |

Directory deletion reduces total requests 4,533 → 3,293 (27.4%), uploaded bytes
29,861,133 → 23,243,278 (22.2%) and median time 9.3%. Indexed-file updates reduce
requests 366 → 254 (30.6%), bytes 2,311,977 → 1,701,418 (26.4%) and time 9.8%.
Those file operations also pass through the changed global metadata tree.

Publication counts stay identical in every run: 16 roots for the batched
directory build, 32 for point inserts, 500 for individual deletes, 32 for file
updates, and 16/32/12 for namespace build/update/delete. No root CAS conflicts
occurred in these sequential workloads. Request savings do not come from fewer
durability boundaries or earlier acknowledgements.

## Where the tradeoffs appear

The directory leaf limit increases from 64 to 128. With these names, the old
encrypted directory pages fit inside the namespace's unchanged 2 KiB embedded
revision limit; many new pages require external revisions. All three directory
builds change from zero to 15 revision PUTs, and all deletion runs change from
zero to 457. Fewer metadata-page rewrites can offset those requests during
updates, but not every operation benefits.

The post-open directory list consistently changes from two metadata-page GETs
to six external-revision GETs. The repeated list performs zero GETs in both
versions. Bulk creation takes 15.5% longer even though total requests and uploaded
bytes are similar. The changed I/O shape is measured; its precise CPU contribution
to that regression has not been profiled.

The raw namespace point-update test cuts PUTs 140 → 114, while uploading 8.8%
more bytes (540,511 → 588,147). Its scan needs 305 → 309 GETs because the resulting
leaf layout differs after replacements. A common byte target does not minimize
every path rewrite or guarantee fewer read requests. Namespace timings are within
a few percent, and file read/truncate timings show little median change.

The evidence supports keeping one structural engine. If creation or cold-list
cost is a priority, tune packing and embedding together within that engine;
these results do not justify three separate split/merge implementations.
Release builds, added WAN latency, larger trees and multi-client throughput are
not measured by this API comparison.

## Validation

- `cargo test --locked -j 2 --all-targets --all-features -- --test-threads=4`:
  310 passed, 15 environment-dependent/manual cases ignored.
- `cargo clippy --locked -j 2 --all-targets --all-features -- -D warnings` and
  `cargo fmt --all -- --check`: passed.
- The six API benchmark runs completed every content assertion.
- In a separate fresh MinIO bucket,
  `cargo test --locked -j 2 --all-features --test volume_minio -- --ignored --test-threads=1 --skip gc_reclaims_over_100k_retired_objects_with_more_than_4096_live_inodes`:
  13 passed. This covers independent clients/common commit queues, byte-range
  merges, cached metadata, key administration, snapshots under ongoing writers,
  offline GC and rebase across root collapse without reuploading a prepared leaf.
  The manual 100,000-object GC stress case was not run.
- An additional FUSE run created 300 empty files, verified cold/repeated
  attribute listings and performed 20 chmod changes. It completed verification
  and cleanup. This is after-only validation, not a before/after timing result.

The sanitized JSON includes the FUSE validation report and test outcomes.
All MinIO servers and data directories were created for these experiments and
cleaned up afterward.

## Reproduction

Build the identical `examples/btree_bench.rs` against both source versions. For
example, from the shared implementation checkout:

```sh
git worktree add --detach /tmp/simultafs-btree-before 6e54c93
cp examples/btree_bench.rs /tmp/simultafs-btree-before/examples/
cargo build --manifest-path /tmp/simultafs-btree-before/Cargo.toml --locked -j 2 --example btree_bench
cargo build --locked -j 2 --example btree_bench
python3 scripts/bench-btree.py \
  --candidate before=/tmp/simultafs-btree-before/target/debug/examples/btree_bench \
  --candidate shared=target/debug/examples/btree_bench \
  --minio /path/to/minio \
  --work-dir .runtime/btree-comparison-reproduction \
  --rounds 3 --items 1000
```

Use a new output directory for every invocation. The runner creates generated
credentials and fresh loopback-only servers, and removes their temporary data
on completion. API benchmarks do not require a FUSE mount.
