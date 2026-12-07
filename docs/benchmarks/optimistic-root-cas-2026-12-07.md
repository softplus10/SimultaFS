# Optimistic root CAS without preflight, 2026-12-07

Baseline: `5fb564f`, including concurrent revision/page uploads. All active
clients still use the same encrypted namespace format and strongly conditional
S3 endpoint. No volume-format change, root TTL, or production restart is involved.

## Commit behavior

The transaction reads one authenticated root at begin and stages its logical
changes locally. Commit uploads immutable revisions and COW pages against this
pinned root, waits for every upload, then sends the root PUT with the original
ETag. Successful CAS validates the original snapshot without a preflight GET.

After a 409/412, commit fetches the latest root and validates every read,
including negative reads and full-scan guards. Disjoint changes reuse uploaded
revisions and unaffected prepared subtrees, then retry against the new ETag.
Changed reads reject the preparation so the high-level operation reruns. Stale
preparations may become orphan objects; offline GC reclaims them. Physical data
and metadata deletion still waits for the metadata commit.

Root PUTs disable SDK automatic retries and skip backend exact-byte readback on
409/412. This is necessary to distinguish a definitive failed conditional PUT
from a retry after a lost successful reply. A definitive failure can safely rebase
even if more than 256 commits occurred since begin. Transport/server errors still
check exact-byte readback and namespace receipts; an unresolved error is surfaced,
not silently replayed. Automatic retries for other objects are unchanged. Custom
stores that cannot guarantee definitive conflicts retain the conservative
receipt-history guard via the ObjectStore capability's safe default.

Read-only operations still fetch a fresh root at begin; offline read-only scans
also retain their end-of-scan root check. Metadata conflict/ABA rules, root CAS
publication, bounded upload concurrency and fsync acknowledgements are unchanged.

## Measurements

Both builds use request limit 8 and parallelism 2. MinIO runs use disposable tmpfs
volumes, independent FUSE clients, 100 ms added S3 request delay and one round per
contention case. Drive runs use private UUID prefixes, four 64 KiB seed files,
100 ms added S3 delay, the patched gateway and 60-second VFS writeback. Before and
after are sequential within each backend; MinIO and Drive benchmarks may overlap.
The test explicitly drains its queue and independently reads bytes/attributes
through a fresh cache-disabled gateway before removing only its own prefix.
Drain timings verify persistence, not the natural writeback timer duration.

Timings and conflict counts are single-run observations, subject to FUSE, host,
backend and scheduling variation. Request counts are measured HTTP attempts,
including conflicts and retries, rather than a fixed syscall request budget.
Production services, cached user data and installed clients are unchanged.

### MinIO: foreground operations

| Operation | S3 requests before → after | Seconds before → after |
| --- | ---: | ---: |
| `mkdir_root` | 7 → 6 | 0.577 → 0.455 |
| `mkdir_nested` | 9 → 8 | 0.789 → 0.692 |
| `create_empty_file` | 9 → 8 | 0.790 → 0.678 |
| `write_inline_fsync` | 11 → 10 | 1.132 → 1.007 |
| `write_128k_fsync` | 12 → 9 | 1.363 → 1.020 |
| `chmod` | 9 → 8 | 0.896 → 0.786 |
| `truncate_fsync` | 10 → 9 | 1.113 → 0.996 |
| `read_file_warm` | 7 → 7 | 0.784 → 0.783 |
| `stat_cached` | 2 → 2 | 0.225 → 0.225 |
| `stat_expired` | 4 → 4 | 0.465 → 0.460 |
| `list_names_warm` | 7 → 7 | 0.672 → 0.674 |
| `rename_file_same_parent` | 9 → 8 | 0.790 → 0.685 |
| `rename_file_cross_parent` | 11 → 9 | 0.904 → 0.682 |
| `link_file` | 13 → 12 | 1.243 → 1.136 |
| `unlink_one_link` | 9 → 8 | 0.792 → 0.681 |
| `rename_directory_cross_parent` | 11 → 9 | 0.903 → 0.691 |
| `unlink_final_link` | 8 → 7 | 0.675 → 0.568 |
| `rmdir_empty` | 7 → 6 | 0.564 → 0.455 |
| `copy2_64k_fsync` | 38 → 34 | 4.121 → 3.702 |
| `list_stat_cold_4` | 18 → 18 | 1.585 → 1.589 |
| `list_stat_repeat_4` | 12 → 12 | 1.133 → 1.133 |

### Actual Drive

| Operation | S3 requests before → after | Seconds before → after |
| --- | ---: | ---: |
| `mkdir_root` | 7 → 6 | 0.584 → 0.510 |
| `mkdir_nested` | 9 → 8 | 0.814 → 0.768 |
| `seed` | 67 → 59 | 6.665 → 5.810 |
| `copy2_64k_fsync` | 38 → 34 | 4.205 → 3.774 |
| `list_stat_cold` | 22 → 22 | 2.204 → 2.212 |
| `list_stat_repeat` | 16 → 16 | 1.852 → 1.863 |
| `mkdir_after_flush` | 7 → 6 | 0.571 → 0.461 |
| `overwrite_fsync_after_flush` | 15 → 14 | 1.933 → 1.819 |
| `flush_to_drive` | 0 → 0 | 26.166 → 23.523 |
| `flush_after_updates` | 0 → 0 | 6.071 → 6.570 |

For the 64 KiB copy in **both backends**, the exact request breakdown was:

| S3 request | Before | After |
| --- | ---: | ---: |
| `GET root` | 25 | 21 |
| `PUT revision` | 5 | 5 |
| `PUT page` | 4 | 4 |
| `PUT root` | 4 | 4 |

The four root publications and immutable uploads were unchanged. Removing one
preflight GET per commit saved four round trips: 38 → 34 total requests. Root
GETs were all 304 responses; reads still contacted S3. Both Drive copy phases
made zero foreground Drive API calls. The cache-disabled final verifier passed
for file bytes, preserved mode/mtime and directory/link counts, with zero queued
upload errors after both explicit drains. Timing differences in asynchronous
Drive flushing should not be interpreted as a change in provider API performance.

### MinIO: independent clients

| Scenario / clients | S3 requests before → after | CAS 412 before → after | Seconds before → after |
| --- | ---: | ---: | ---: |
| `disjoint_1` | 9 → 8 | 0 → 0 | 0.825 → 0.707 |
| `same_parent_1` | 8 → 7 | 0 → 0 | 0.681 → 0.570 |
| `same_name_1` | 7 → 6 | 0 → 0 | 0.568 → 0.457 |
| `disjoint_2` | 21 → 18 | 0 → 0 | 1.153 → 1.027 |
| `same_parent_2` | 28 → 24 | 1 → 1 | 1.808 → 1.474 |
| `same_name_2` | 15 → 18 | 0 → 1 | 0.949 → 1.142 |
| `disjoint_4` | 59 → 51 | 3 → 3 | 2.321 → 2.045 |
| `same_parent_4` | 180 → 157 | 6 → 6 | 5.947 → 4.635 |
| `same_name_4` | 45 → 56 | 1 → 3 | 1.470 → 1.479 |
| `disjoint_8` | 213 → 204 | 15 → 18 | 5.416 → 5.956 |
| `same_parent_8` | 404 → 398 | 19 → 26 | 10.345 → 8.885 |
| `same_name_8` | 132 → 118 | 7 → 7 | 1.766 → 1.524 |

All scenarios passed: disjoint and same-parent creates retained every success,
same-name races had exactly one winner, independent clients observed successful
creates, and final listings/nlinks matched. This does not imply universal latency
improvement. The 8-client disjoint sample regressed 5.42 → 5.96 seconds, while
8-client same-parent completion improved 10.35 → 8.89 seconds despite more CAS
failures (19 → 26). In the same-parent sample, root GETs fell 133 → 83, but revision
PUTs rose 54 → 68 and page PUTs rose 80 → 100. Thus immutable upload attempts grew
134 → 168 (about 25%), even though total requests fell 404 → 398. These extra
preparations are the explicit tradeoff for removing preflight under contention;
results also vary with scheduling and radix shape. Drive contention was not
benchmarked; the multi-client measurements above are from MinIO.

## Correctness and reproducibility

`cargo test --locked --all-targets -j 2`: 253 passed, 12 ignored by default.
Five ignored MinIO integration tests were explicitly run and passed: stale
conditional PUT rejection, sparse/COW/conflict persistence, three-client disjoint
slice merges and pinned readers, atomic namespace creates/move-cycle prevention,
and online snapshots through offline GC. Formatting and Clippy with warnings
denied passed.

Regression tests verify no GET during uncontended commit, only one root GET for
a standalone attribute update, stale read-set rejection after CAS failure,
revision/subtree reuse after rebasing, late transactions after more than 256
commits, fail-closed unknown outcomes, lost commit receipts, and root PUTs issuing
one SDK attempt while avoiding redundant readback on definitive 412. Existing
upload failure, negative read/ABA, snapshot and offline scan/GC checks remain green.

Run the same tracked scripts on each frozen binary:

```sh
python3 scripts/bench-namespace-minio.py --binary /path/to/simultafs \
  --minio /path/to/minio --label before-or-after --work-dir /private/new-directory \
  --rounds 1 --latency-ms 100 --data-parent /dev/shm

# S3 credentials must already be set in the environment.
python3 scripts/bench-directory-drive.py --binary /path/to/simultafs \
  --rclone /path/to/rclone-drive-s3-fixed --label before-or-after \
  --work-dir /private/another-new-directory --entries 4 --small-bytes 65536 \
  --latency-ms 100 --writeback-seconds 60
```

Sanitized reports and binary hashes: `/home/hkim/.local/state/simultafs/optimistic-cas-20261207T054416Z/{minio,drive}-{before,after}/report.json`. Raw header logs contain credentials and remain private.
