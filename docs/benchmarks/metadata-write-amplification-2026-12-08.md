# Reducing metadata write amplification on MinIO (2026-12-08)

This compares the initial clustered B+Tree against canonical embedded revisions,
selective/deferred COW planning with the original 16 KiB page target. The production Drive
volume and rclone gateway were not accessed. All volumes were disposable.

The later [single-gateway Drive-cache comparison](drive-gateway-cache-2026-12-08.md)
measures foreground copy/list latency without waiting for remote uploads.

## Versions and method

- Before: the same retained v8/namespace-v3 executable used by the initial
  [clustered B+Tree report](clustered-inode-btree-2026-12-08.md), core `1a06571`
  and report head `828b2a9`. It kept external copies of embedded ciphertext.
- After: header v9 / namespace v4; inode v13 and file data formats are unchanged.
  The new header rejects old clients whose cache-miss reads assumed a duplicate
  external object. There is no in-place migration and no deployment here.
- Debug builds; loopback MinIO, tmpfs data, one FUSE client, parallelism 2, S3
  request limit 8, 20 s root TTL, unchanged 8 MiB page/value-cache budgets.
- Writes have **no artificial network delay**. Attribute scans add 50 ms per HTTP
  attempt, matching the earlier report. Counts include all HTTP attempts; uploaded
  bytes are request bodies, not headers or Drive traffic.
- FUSE setup creates 300 files with eight threads. Empty-file create acknowledgements
  each require their root CAS. Nonempty FUSE files explicitly fsync before close.
  The seed phase includes normal unmount/writeback drain, then remounts for reads.
- Atomic import uses the identical library seeder on both versions, in 64-file
  transactions. The 7 root commits are two directory creates plus five file batches.
- Metadata updates are either 100 alternating chmods on one file, or one real mode
  change per file across all 300 files. The latter averages out hot-leaf placement.
  The fsync loop repeatedly overwrites the same 18-byte file; its final bytes are
  verified. Nonempty imports verify first/last file contents separately from listing.
- These are local single-run workloads, not production or p95 claims. Random inode
  IDs influence tree occupancy. Three identical empty-create seeds are included.

## Requests and uploaded bytes

| Workload | Requests, before → after | Uploaded bytes, before → after | Applied root CAS, before → after |
| --- | ---: | ---: | ---: |
| Create 300 empty files | 3,038 → 1,193 | 14,068,027 → 8,036,780 | 300 → 300 |
| Create 300 empty files (repeat) | 2,801 → 1,137 | 12,344,675 → 7,502,297 | 300 → 300 |
| Create/write/fsync 300 × 4 KiB | 4,190 → 1,814 | 20,935,178 → 13,518,718 | 325 → 304 |
| Atomic 64-file imports: 300 × 4 KiB | 723 → 368 | 2,019,067 → 1,715,271 | 7 → 7 |
| 100 chmods on one file | 400 → 300 | 1,931,944 → 1,496,369 | 100 → 100 |
| 100 overwrite + fsync barriers | 400 → 300 | 1,909,222 → 1,654,439 | 100 → 100 |
| One chmod on each of 300 files | 1,208 → 900 | 5,497,451 → 5,317,493 | 300 → 300 |

Across the three 300-empty-file seeds, mean requests were 2,884.0 →
1,174.3 (59.3% fewer), and mean uploaded
bytes were 13,035,065 → 7,826,534 (40.0% lower).
Each run still applied exactly 300 roots. The nonempty FUSE workload has different
root counts because the existing common queue can combine file data publication
and independent creates. Durability is unchanged: every fsync completes after the
root publishing its data. No acknowledgement was moved before publication.

## What disappeared

| Workload | Revision PUTs | COW page PUTs | Data pack PUTs |
| --- | ---: | ---: | ---: |
| Create 300 empty files | 1129 → 16 | 1609 → 877 | 0 → 0 |
| Create 300 empty files (repeat) | 1129 → 16 | 1372 → 821 | 0 → 0 |
| Create/write/fsync 300 × 4 KiB | 1429 → 16 | 2136 → 1194 | 300 → 300 |
| Atomic 64-file imports: 300 × 4 KiB | 326 → 4 | 79 → 46 | 300 → 300 |
| 100 chmods on one file | 100 → 0 | 200 → 200 | 0 → 0 |
| 100 overwrite + fsync barriers | 100 → 0 | 200 → 200 | 0 → 0 |
| One chmod on each of 300 files | 300 → 0 | 608 → 600 | 0 → 0 |

Nonempty ciphertext up to 2 KiB is authoritative inside the leaf. Only spills and
zero-length generic values need external objects. The remaining 16 revision PUTs
in the empty FUSE setup are directory-index spills, not duplicate compact inode
objects. Every ordinary logical rewrite still gets a fresh UUID, so equal bytes
and ABA retain their conflict semantics.

Draft pages allocate references locally. Intermediate merges, discarded root
wrappers and untouched sparse-sibling pairs do not produce PUTs. Finalized nodes
share the bounded upload queue with external spills; every needed upload finishes
before root CAS. Memo entries are bounded by tracked draft/decoded/key bytes and
entry count. Failed-CAS or unknown-outcome preparations are never deleted online;
only exclusive offline GC reclaims unreachable physical pages.

The atomic import also removes most revision requests. Required leaf/ancestor
COW and the root CAS remain; eliminating duplicate revision bodies has a larger
effect on request counts than bytes for already-small metadata.

## Retained growth before GC

Only the mutation phase is shown; setup was measured before/after with `s3 usage`.
These are listed S3 object payload bytes, excluding filesystem block overhead.
Mutable root overwrites contribute uploaded bytes but do not accumulate new objects.

| Mutation workload | Additional objects | Additional listed bytes |
| --- | ---: | ---: |
| 100 chmods on one file | 300 → 200 | 1,512,244 → 1,076,669 |
| 100 overwrite + fsync barriers | 300 → 200 | 1,489,522 → 1,234,739 |
| One chmod on each of 300 files | 908 → 600 | 4,238,351 → 4,058,393 |

## Read tradeoff

| First attribute scan | GETs, before → after | Wall time, before → after |
| --- | ---: | ---: |
| 300 empty files | 9 → 11 | 0.769 → 0.720 s |
| 300 × 4 KiB after FUSE setup | 12 → 13 | 0.983 → 1.000 s |
| 300 × 4 KiB after atomic setup | 13 → 11 | 0.919 → 0.719 s |

All listed repeat scans needed zero S3 GETs within the root TTL. The 16 KiB page target and cache byte budgets are retained. Random placement
and selective merging can change leaf counts; freshness checks are unchanged. These timings include a 50 ms added delay
per HTTP attempt and exclude setup/mount initialization.

## Concurrency and integrity

The root CAS remains the sole namespace publication point. Read sets compare
logical key/revision UUIDs, including missing keys. Shared-leaf neighbors are not
false conflicts, and rebase preserves their independent writes. Memo identity uses
immutable base UUID/length plus changes; child bounds are validated independently
so a prepared leaf can move to the root after another writer collapses the tree.

Regression tests prove that eviction of the value cache cannot turn an embedded
value into a missing-object read, pinned roots retain old bytes, and sweep drops
unreferenced duplicate objects while preserving live/snapshot leaves. A sparse
sibling deletion writes only its changed leaf and parent. Chained merges/root
collapse upload only the final leaf. A stale writer rebasing after root collapse
reuses the already-uploaded leaf, confirmed against actual MinIO as well as memory
CAS tests. Independent clients, common commit queues, partial upload failures,
unknown responses, negative reads, equal-byte/ABA writes, snapshots and GC retain
their existing invariants.

Final validation: `cargo test -j 1 --all-targets --all-features -- --test-threads=4`
passed **304 tests** (222 library tests), with 15 environment/explicit tests ignored.
All-target/all-feature Clippy with `-D warnings`, formatting and Python request
accounting tests passed. **13 explicit real MinIO tests passed**, including the
new root-collapse/CAS-reuse/snapshot-sweep case. The 100k physical-object stress
integration test was not repeated; default scan-budget regressions passed.
Full sanitized reports and executable hashes are retained locally; large per-run JSON is intentionally not checked in.

## Reproduction

Use the initial B+Tree executable as before and a current build as after:

```sh
cargo build --bin simultafs --example directory_seed
python3 scripts/bench-namespace-minio.py \
  --binary /path/to/simultafs --minio /path/to/minio \
  --label create-chmod --work-dir /path/to/fresh/results \
  --directory-entries 300 --metadata-updates 100 \
  --metadata-cache-seconds 20 --latency-ms 50 --data-parent /dev/shm
```

Replace `--metadata-updates 100` with `--file-updates 100` for fsync, or
`--metadata-updates 300 --update-files 300` for aggregate metadata edits.
Add `--directory-file-bytes 4096 --seed-fsync --metadata-updates 1` for the FUSE
copy control. For atomic import, omit mutation flags and pass
`--directory-file-bytes 4096 --seed-helper /path/to/directory_seed`.

- MinIO: `minio version DEVELOPMENT.GOGET (commit-id=DEVELOPMENT.GOGET)`.
- Before executable SHA-256: `1c57d61c7bfd529bd54751f240be01144515f311f9f4edef3d3c29e74758d2a3`.
- Measured after executable SHA-256: `6345a99537d11805e0332cb8d0b962c44a527c6ff5ababbcb27af6bb835fbd8c`.
- MinIO SHA-256: `190b95f074b747902c178f27b73a94a05aec9cf8f2c20872b0e23de6b12a5edd`.

## Page-size control

The same canonical/deferred implementation was also measured with an 8 KiB
target. The selected 16 KiB target preserves fewer requests and faster first
listing, at the cost of more uploaded bytes than the smaller-page variant:

| Target | Create requests | Create uploaded bytes | First-list GETs / time |
| --- | ---: | ---: | ---: |
| 8 KiB | 1,505 | 6,797,107 | 21 / 1.479 s |
| 16 KiB (selected) | 1,193 | 8,036,780 | 11 / 0.720 s |

Both variants retain the same root-CAS durability and cache budgets. This is
a measured policy tradeoff, not a further format change. Format v9/v4 is needed
for canonical embedded values independently of the page-size target.
