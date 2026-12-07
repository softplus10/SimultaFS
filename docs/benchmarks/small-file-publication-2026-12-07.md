# Small-file publication follow-up, 2026-12-07

This follows `071063a` (metadata round trips). The client protocol, on-disk
format, root freshness and fsync durability boundary remain unchanged.

## Changes

Immutable inode revisions and their COW namespace pages now share the same
bounded four-upload queue. UUIDs, ciphertext lengths and page references are
known before I/O, so these uploads do not depend on one another. The root CAS
still waits for every revision and page to succeed. Failure aborts publication;
preparatory orphan objects are handled by the existing offline collector.
Preflight/read-set validation and prepared-subtree reuse remain unchanged.

Standalone metadata updates capture their baseline in the first transaction's
pinned root rather than fetching another root before the transaction begins.
A OnceCell retains this original baseline and desired metadata across retries;
overlapping attribute edits and ABA checks are preserved. The request-budget
regression test now requires two root GETs instead of three.

The Drive benchmark now waits up to 120 seconds for gateway readiness and checks
for early process exit. Its previous ten-second startup window could reject a
slow cache-disabled verifier even though the preceding writes had succeeded.

## Validation and measurements

Measurements use debug clients, 100 ms added S3 round-trip delay, request limit 8,
parallelism 2, isolated MinIO volumes or UUID Drive prefixes. Drive uses the
patched gateway with full VFS cache and 60-second writeback, explicit queue drains,
and a fresh cache-disabled gateway for final data/attribute verification.
Performance samples are single runs, subject to FUSE request and host/Drive
latency variation; they are not a guarantee for a whole directory copy.

An initial MinIO run passed all concurrency checks but overlapped compilation;
it is retained for diagnostics and excluded from the latency comparison. The
first Drive baseline's independent verifier exceeded its ten-second startup
window; that failed run is excluded. The baseline was repeated with the longer
readiness window, and the optimized client was measured after compilation.

Production services and installed clients were not changed. These optimizations
require a new client binary on each device; there is no environment flag or server
restart needed to enable them.

### MinIO vs the preceding optimization

The baseline is the preceding recorded `071063a` benchmark build (matching
binary SHA-256), not the original pre-optimization client. Both use the same
script/settings. Benchmark execution times differ; repeat runs are needed to
estimate a stable improvement distribution.

| Operation | S3 requests before → after | Seconds before → after |
| --- | ---: | ---: |
| `mkdir_root` | 7 → 7 | 0.681 → 0.578 |
| `mkdir_nested` | 9 → 9 | 0.905 → 0.808 |
| `create_empty_file` | 9 → 9 | 0.933 → 0.804 |
| `write_inline_fsync` | 11 → 11 | 1.247 → 1.128 |
| `write_128k_fsync` | 12 → 12 | 1.489 → 1.358 |
| `chmod` | 9 → 9 | 1.011 → 0.931 |
| `truncate_fsync` | 10 → 10 | 1.218 → 1.068 |
| `copy2_64k_fsync` | 40 → 40 | 4.931 → 4.449 |

### Actual Drive

| Operation | Fresh baseline S3 requests → optimized | Fresh baseline seconds → optimized | Earlier stable baseline seconds |
| --- | ---: | ---: | ---: |
| `mkdir_root` | 7 → 7 | 0.698 → 0.589 | 0.709 |
| `mkdir_nested` | 9 → 9 | 0.987 → 0.829 | 0.938 |
| `seed` | 67 → 67 | 7.632 → 6.646 | 7.711 |
| `copy2_64k_fsync` | 40 → 38 | 5.231 → 4.258 | 4.837 |
| `overwrite_fsync_after_flush` | 15 → 15 | 2.205 → 1.945 | 2.083 |

The fresh baseline overlapped the end of compilation and shows extra host/Drive
latency in some phases; do not attribute the entire fresh-baseline reduction to
the patch. The earlier stable baseline and MinIO comparison provide context.
File copy still requires roughly 40 requests and four root publications. This
patch overlaps preparatory I/O; it does not coalesce separate syscalls, add a
writeback delay, or change fsync acknowledgements.

### Contention and correctness

| Scenario / clients | S3 requests before → after | Root 412 before → after | Seconds before → after |
| --- | ---: | ---: | ---: |
| `disjoint_2` | 25 → 21 | 1 → 0 | 1.701 → 1.139 |
| `same_parent_2` | 28 → 28 | 1 → 1 | 2.031 → 1.805 |
| `same_name_2` | 21 → 15 | 1 → 0 | 1.475 → 0.961 |
| `disjoint_4` | 57 → 68 | 3 → 5 | 2.652 → 2.791 |
| `same_parent_4` | 172 → 180 | 5 → 6 | 5.426 → 5.624 |
| `same_name_4` | 47 → 46 | 1 → 1 | 1.611 → 1.587 |
| `disjoint_8` | 231 → 218 | 15 → 16 | 5.181 → 5.607 |
| `same_parent_8` | 398 → 404 | 18 → 18 | 10.517 → 9.675 |
| `same_name_8` | 123 → 105 | 6 → 4 | 1.783 → 1.632 |

All 1/2/4/8-client scenarios retained successful creates, allowed exactly one
same-name winner, and matched cross-client listings and directory link counts.
Some 4-client cases and the 8-client disjoint case were slower and had
more CAS retries in this sample; this is not a contention optimization. Single-run
conflict totals depend on scheduling and are not a contention-rate guarantee. Both Drive runs passed independent cache-disabled readback of bytes,
mode, mtime and link counts. Explicit drains verify Drive persistence, not the
natural writeback-timer duration.

`cargo test --locked --all-targets -j 2`: 250 passed, 12 ignored by default.
Five ignored real-MinIO integration tests were explicitly rerun and passed.
Formatting and Clippy with warnings denied passed. New tests block a revision
and its referencing page concurrently and assert the old root remains unchanged;
a rejected revision also leaves the old root unchanged. Existing page failure,
CAS/rebase, ambiguous outcome, metadata ABA, snapshot and GC checks remain green.

Sanitized reports and benchmark binary hashes: `/home/hkim/.local/state/simultafs/smallfile-opt-20261207T044646Z/{minio-after-clean,drive-before-clean,drive-after-clean}/report.json`; the MinIO baseline is `minio-previous-report.json`.
