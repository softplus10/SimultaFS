# Small-file metadata round trips, 2026-12-07

## Scope and method

Compared the pre-change `c63b6f3` client with this branch using debug builds,
`--parallelism 2`, and `--s3-requests 8`. Both runs add 100 ms per S3 request
through the same loopback proxy, close proxy connections, and disable TCP delayed
ACK effects with TCP_NODELAY. The live client's TCP RTT was approximately 98–105 ms.
These are controlled single-run comparisons, not a throughput guarantee for the
user's book collection. FUSE can issue slightly different request counts between
runs; report the measured counts rather than assuming a fixed operation budget.

MinIO runs use disposable tmpfs-backed volumes and eight independent FUSE clients.
Drive runs use separate UUID prefixes, the patched rclone gateway with persistent
full VFS caching and 60-second writeback, and four 64 KiB seed files. They unmount,
explicitly drain the test queue, start a fresh cache-disabled gateway, and verify
file bytes, preserved mode/mtime, directory existence, and link counts. The drain
measurements are explicit flushes, not measurements of the natural 60-second timer.
Production data, the live gateway, and installed client packages were not changed.

## Bottleneck and changes

A 20-second live gateway profile sampled about 5.2% of one CPU and 13.81 ms of
sampled mutex delay. One stack sample waited on a Drive directory LIST. CPU and
mutex contention were not the main observed bottleneck. In the cached Drive copy
phase, individual S3 requests averaged 106–111 ms and issued no foreground Drive
API calls: repeated network round trips dominate this workload.

* FUSE lookup now reads the directory entry and inode attributes in one pinned
  namespace transaction. Each later operation still fetches the current root;
  there is no new metadata TTL or stale-root cache.
* Attribute updates keep read/prepare/publication in one write transaction. The
  original baseline and overlapping-field/ABA conflict checks remain intact.
* At request limit 8, metadata has four reserved slots instead of one (four data
  slots remain reserved). The total request bound is unchanged; default limit 64
  still reserves four metadata slots.
* Immutable COW page uploads use a bounded queue of four, instead of waiting for
  each child upload before starting its parent. Every upload must finish
  successfully before publishing the new root CAS. Read-set validation,
  preflight checks, rebase rules and conflict receipts are unchanged.

## MinIO, 100 ms added RTT

| Operation | S3 requests before → after | Seconds before → after | Reduction |
| --- | ---: | ---: | ---: |
| `mkdir_root` | 7 → 7 | 0.796 → 0.681 | 14.5% |
| `mkdir_nested` | 10 → 9 | 1.131 → 0.905 | 20.0% |
| `create_empty_file` | 10 → 9 | 1.153 → 0.933 | 19.1% |
| `write_inline_fsync` | 13 → 11 | 1.476 → 1.247 | 15.5% |
| `write_128k_fsync` | 14 → 12 | 1.712 → 1.489 | 13.0% |
| `chmod` | 11 → 9 | 1.229 → 1.011 | 17.7% |
| `truncate_fsync` | 14 → 10 | 1.679 → 1.218 | 27.5% |
| `read_file_warm` | 9 → 7 | 1.022 → 0.784 | 23.2% |
| `stat_cached` | 3 → 2 | 0.338 → 0.224 | 33.7% |
| `stat_expired` | 6 → 4 | 0.761 → 0.452 | 40.6% |
| `list_names_warm` | 7 → 7 | 0.907 → 0.672 | 25.9% |
| `rename_file_same_parent` | 10 → 9 | 1.138 → 0.904 | 20.6% |
| `rename_file_cross_parent` | 16 → 11 | 1.823 → 1.030 | 43.5% |
| `link_file` | 16 → 13 | 1.807 → 1.388 | 23.2% |
| `unlink_one_link` | 11 → 9 | 1.241 → 0.921 | 25.8% |
| `rename_directory_cross_parent` | 13 → 11 | 1.483 → 1.035 | 30.2% |
| `unlink_final_link` | 11 → 9 | 1.247 → 0.922 | 26.1% |
| `rmdir_empty` | 9 → 7 | 1.033 → 0.683 | 33.9% |
| `copy2_64k_fsync` | 43 → 40 | 5.519 → 4.931 | 10.7% |
| `list_stat_cold_4` | 20 → 18 | 2.273 → 1.623 | 28.6% |
| `list_stat_repeat_4` | 16 → 12 | 1.816 → 1.153 | 36.5% |

## Actual Drive, 100 ms added RTT

| Operation | S3 requests before → after | Seconds before → after | Reduction |
| --- | ---: | ---: | ---: |
| `mkdir_root` | 7 → 7 | 0.831 → 0.709 | 14.7% |
| `mkdir_nested` | 10 → 9 | 1.168 → 0.938 | 19.7% |
| `seed` | 75 → 67 | 9.019 → 7.711 | 14.5% |
| `copy2_64k_fsync` | 44 → 39 | 5.778 → 4.837 | 16.3% |
| `list_stat_cold` | 27 → 22 | 3.271 → 2.212 | 32.4% |
| `list_stat_repeat` | 20 → 16 | 2.523 → 1.877 | 25.6% |
| `overwrite_fsync_after_flush` | 18 → 15 | 2.374 → 2.083 | 12.2% |

In the Drive 64 KiB copy phase, root GETs fell from 31 to 26. The four root PUTs,
five revision PUTs and four page PUTs were unchanged. Warm list/stat root GETs
fell from 20 to 16. Both phases made **zero foreground Drive calls**. Delayed flush
of the initial workload still took 123 Drive requests (82 LIST + 41 uploads) in
both versions, 24.58 → 22.48 seconds. A later flush took 6.06 → 9.09 seconds with
the same 17 Drive requests. This patch reduces client round trips and overlaps
independent uploads; it does not reduce physical metadata objects or reliably
improve Google-side latency. Independent cache-disabled readback made eight
Drive downloads in both runs and verified all tested data and attributes.

## Concurrent clients

One mkdir per client per scenario; counts include failed CAS attempts and retries.
The single-run conflict totals depend on scheduling, so these numbers establish
observed behavior rather than a stable conflict-rate improvement.

| Scenario / clients | S3 requests before → after | Root 412 before → after | Seconds before → after |
| --- | ---: | ---: | ---: |
| `disjoint_1` | 10 → 9 | 0 → 0 | 1.163 → 0.969 |
| `same_parent_1` | 9 → 9 | 0 → 0 | 1.030 → 0.915 |
| `same_name_1` | 9 → 9 | 0 → 0 | 1.024 → 0.914 |
| `disjoint_2` | 26 → 25 | 1 → 1 | 1.932 → 1.701 |
| `same_parent_2` | 30 → 28 | 1 → 1 | 2.404 → 2.031 |
| `same_name_2` | 22 → 21 | 1 → 1 | 1.712 → 1.475 |
| `disjoint_4` | 71 → 57 | 5 → 3 | 3.076 → 2.652 |
| `same_parent_4` | 180 → 172 | 6 → 5 | 8.121 → 5.426 |
| `same_name_4` | 65 → 47 | 3 → 1 | 2.202 → 1.611 |
| `disjoint_8` | 233 → 231 | 18 → 15 | 6.673 → 5.181 |
| `same_parent_8` | 445 → 398 | 24 → 18 | 13.215 → 10.517 |
| `same_name_8` | 136 → 123 | 7 → 6 | 2.238 → 1.783 |

All 1/2/4/8-client scenarios passed: disjoint and shared-parent creates retained
every successful entry; same-name creates had exactly one winner; other clients
observed successful entries; final listings and directory link counts matched.
Tests also block four page uploads before asserting the old root is unchanged,
reject a page upload and check the root is never published, verify parallel
metadata capacity while data slots are saturated, and check lookup observes
another client's chmod and unlink without adding a root TTL.

## Validation

`cargo fmt --all -- --check` and `cargo clippy --locked --all-targets -- -D warnings`
passed. `cargo test --locked --all-targets` passed 248 tests
(12 tests ignored by default). Five additional ignored integration tests were explicitly run against a
fresh disposable MinIO instance: stale conditional PUT rejection, sparse/COW and
metadata conflict handling, three-client disjoint slice merge with reader
snapshots, independent namespace creates/move-cycle prevention, and online
snapshot preservation through offline GC. All five passed.

## Reproduce

```sh
python3 scripts/bench-namespace-minio.py --binary /path/to/simultafs \
  --minio /path/to/minio --label after-100ms --work-dir /private/new-directory \
  --rounds 1 --latency-ms 100 --data-parent /dev/shm

# S3 credentials must already be set in the environment; use the patched gateway.
python3 scripts/bench-directory-drive.py --binary /path/to/simultafs \
  --rclone /path/to/rclone-drive-s3-fixed --label after-cached-100ms \
  --work-dir /private/another-new-directory --entries 4 --small-bytes 65536 \
  --latency-ms 100 --writeback-seconds 60
```

Raw Drive header logs contain credentials and must remain private. Only aggregate
reports should be shared. Local sanitized source reports for this run are under
`~/.local/state/simultafs/metadata-opt-20261206T181249Z/{minio,drive}-{before,after}-100ms/report.json`.
No on-disk format or client environment changes are required. The client binary
must be updated on each device to use these optimizations; a gateway restart
alone cannot activate them.
