# Immutable metadata caching and contention preparation

Measured 2026-12-06 (Asia/Tokyo). This compares atomic-namespace runtime `1c6e1ae` with optimized runtime `dcde72c`, using the same debug build settings, MinIO executable and five-round FUSE workload as the [previous profile](minio-namespace-2026-12-06.md). The [sanitized JSON](minio-namespace-cache-2026-12-06.json) records every final phase, binary hashes, independent medians/ranges/totals and the baseline artifact hash.

Baseline observations are the previously recorded XFS/tmpfs runs, not fresh paired replays. Each final run starts a fresh loopback MinIO, bucket and volume, and eight independent FUSE clients. Runs are sequential with no local builds/tests running during measurement. Random object identities/map shape, FUSE attribute expiry and host load can change results. These are observed end-to-end results, not fixed per-operation protocol costs or statistically isolated causal estimates. Exploratory XFS runs informed backoff placement; all five batches of each final workload are retained.

## Changes and consistency

- Cache immutable ciphertext revisions by physical revision name, with 128-entry / 8 MiB / 256 KiB-per-object limits. The current authenticated root still selects the revision, and root reads always contact S3. Old pinned snapshots retain their selected revisions.
- Replace UUID-ordered page eviction with a bounded LRU, so frequently read live pages survive long write histories.
- Fetch the latest root and validate the complete read set before uploading preparations. Reject known-stale work with zero revision/page/root PUTs; unrelated winners can be rebased before the first upload.
- Keep the final root CAS, negative-read/ABA checks, ambiguous-outcome receipts and prepared COW reuse. After real CAS failures, already-uploaded revisions and unaffected COW subtrees are retained while the read set remains valid. Changed parent bodies are rebuilt.
- After two failures, online operation retries wait before acquiring a fresh snapshot, avoiding starvation with continuous writers. A single collision retries immediately, including same-name EEXIST resolution. Online namespace retries have a separate bounded 64-attempt budget; file-level byte/attribute CAS keeps its existing policy. Rebasable CAS losers refresh/validate again after waiting.
- Start offline integrity scans with cold namespace caches. GC now uses a single-attempt scan transaction and fails on conflict instead of silently rescanning.

No second lock or lease was added. Preflight alone is not atomic: races after it are still resolved by the root CAS. HTTP 412 counts below exclude read-set retries rejected before CAS; fewer 412s do not mean all logical contention disappeared.

## Single operations on XFS

Each row is one syscall sequence in a small single-leaf namespace. GET includes 304; all mutations below had zero root conflicts. PUT counts depend on namespace/index shape, while GET counts also depend on FUSE callbacks and TTL expiry.

| Operation | GET before → after | Total requests before → after | Wall ms before → after |
| --- | ---: | ---: | ---: |
| `mkdir_root` | 5 → 3 | 9 → 7 | 210.3 → 186.3 |
| `mkdir_nested` | 11 → 6 | 15 → 10 | 260.6 → 328.1 |
| `create_empty_file` | 9 → 5 | 13 → 9 | 280.0 → 236.0 |
| `write_inline_fsync` | 13 → 8 | 16 → 11 | 278.8 → 217.4 |
| `write_128k_fsync` | 11 → 7 | 15 → 11 | 413.6 → 496.1 |
| `chmod` | 13 → 8 | 16 → 11 | 250.7 → 233.1 |
| `truncate_fsync` | 12 → 8 | 15 → 11 | 348.8 → 332.8 |
| `read_file_warm` | 12 → 6 | 12 → 6 | 118.7 → 67.1 |
| `stat_cached` | 6 → 3 | 6 → 3 | 57.8 → 33.0 |
| `stat_expired` | 12 → 6 | 12 → 6 | 120.4 → 71.1 |
| `list_names_warm` | 14 → 7 | 14 → 7 | 136.8 → 75.1 |
| `rename_file_same_parent` | 7 → 3 | 11 → 7 | 1049.1 → 200.8 |
| `rename_file_cross_parent` | 22 → 4 | 27 → 9 | 519.3 → 328.3 |
| `link_file` | 19 → 6 | 23 → 10 | 363.8 → 255.6 |
| `unlink_one_link` | 10 → 5 | 14 → 9 | 254.7 → 301.9 |
| `rename_directory_cross_parent` | 19 → 8 | 24 → 13 | 407.7 → 315.7 |
| `unlink_final_link` | 10 → 5 | 14 → 9 | 304.1 → 253.6 |
| `rmdir_empty` | 4 → 2 | 8 → 6 | 208.9 → 219.3 |
| `list_stat_cold_4` | 24 → 17 | 24 → 17 | 240.3 → 165.3 |
| `list_stat_repeat_4` | 26 → 13 | 26 → 13 | 265.4 → 155.5 |

Small-namespace mkdir still needs four PUTs: child/parent revisions, one COW leaf and one root CAS. A revision update still needs its own upload; this optimization removes repeated reads and avoidable losing preparations, rather than weakening publication. Unlink/rmdir still defer physical deletion to offline GC.

## Eight clients: five batches per case

Numbers are independent medians across five barrier-started batches; they need not describe the same individual batch. Each distinct-name batch successfully created eight directories. Each same-name batch had exactly one winner and seven EEXIST outcomes. All clients agreed on final listings and nlinks. No EAGAIN, I/O failure or lost successful creation was observed.

| Storage / workload | Requests before → after | GET before → after | Revision PUT before → after | Root 412 before → after | Batch ms before → after |
| --- | ---: | ---: | ---: | ---: | ---: |
| xfs / `disjoint_8` | 340 → 203 | 232 → 118 | 16 → 16 | 28 → 17 | 2596.4 → 2464.8 |
| xfs / `same_parent_8` | 607 → 374 | 394 → 201 | 72 → 58 | 28 → 21 | 5444.7 → 4386.0 |
| xfs / `same_name_8` | 260 → 136 | 213 → 89 | 16 → 16 | 7 → 7 | 1251.0 → 882.5 |
| tmpfs / `disjoint_8` | 258 → 185 | 166 → 106 | 16 → 16 | 20 → 14 | 990.4 → 1346.5 |
| tmpfs / `same_parent_8` | 491 → 322 | 319 → 188 | 62 → 48 | 23 → 16 | 2021.5 → 2207.4 |
| tmpfs / `same_name_8` | 180 → 123 | 132 → 79 | 14 → 16 | 6 → 7 | 601.0 → 427.0 |

For eight distinct mkdirs the minimum revision count is 16 (one child and one parent per successful operation). Revision PUTs beyond 16 measure retry amplification, including full operation rebuilds; they are not 16 unique operations. The JSON also separates page PUTs, root attempts and applied roots. Same-name losers may have prepared objects before a winner became visible.

## Every contention level

All cells are before → after medians. Per-batch ranges, per-client outcomes and total attempts across all five batches are in JSON.

| Storage / workload | Requests | Root 412 | Batch ms |
| --- | ---: | ---: | ---: |
| xfs / `disjoint_1` | 9 → 7 | 0 → 0 | 259.7 → 238.5 |
| xfs / `same_parent_1` | 9 → 7 | 0 → 0 | 245.9 → 228.0 |
| xfs / `same_name_1` | 13 → 7 | 0 → 0 | 301.2 → 275.0 |
| xfs / `disjoint_2` | 35 → 27 | 1 → 1 | 619.3 → 540.7 |
| xfs / `same_parent_2` | 37 → 32 | 1 → 1 | 695.1 → 727.2 |
| xfs / `same_name_2` | 32 → 26 | 1 → 1 | 471.7 → 452.0 |
| xfs / `disjoint_4` | 100 → 77 | 6 → 5 | 1195.3 → 1376.3 |
| xfs / `same_parent_4` | 142 → 117 | 6 → 6 | 1942.1 → 2407.7 |
| xfs / `same_name_4` | 74 → 59 | 3 → 3 | 702.7 → 607.3 |
| xfs / `disjoint_8` | 340 → 203 | 28 → 17 | 2596.4 → 2464.8 |
| xfs / `same_parent_8` | 607 → 374 | 28 → 21 | 5444.7 → 4386.0 |
| xfs / `same_name_8` | 260 → 136 | 7 → 7 | 1251.0 → 882.5 |
| tmpfs / `disjoint_1` | 9 → 7 | 0 → 0 | 98.2 → 83.8 |
| tmpfs / `same_parent_1` | 9 → 7 | 0 → 0 | 100.1 → 85.5 |
| tmpfs / `same_name_1` | 9 → 7 | 0 → 0 | 99.3 → 84.1 |
| tmpfs / `disjoint_2` | 34 → 26 | 1 → 1 | 243.5 → 186.7 |
| tmpfs / `same_parent_2` | 36 → 31 | 1 → 1 | 300.9 → 266.7 |
| tmpfs / `same_name_2` | 30 → 25 | 1 → 1 | 232.7 → 195.9 |
| tmpfs / `disjoint_4` | 91 → 84 | 6 → 5 | 455.1 → 685.2 |
| tmpfs / `same_parent_4` | 145 → 114 | 6 → 5 | 830.9 → 815.9 |
| tmpfs / `same_name_4` | 73 → 58 | 3 → 3 | 314.6 → 255.1 |
| tmpfs / `disjoint_8` | 258 → 185 | 20 → 14 | 990.4 → 1346.5 |
| tmpfs / `same_parent_8` | 491 → 322 | 23 → 16 | 2021.5 → 2207.4 |
| tmpfs / `same_name_8` | 180 → 123 | 6 → 7 | 601.0 → 427.0 |

## Interpretation and regressions

On xfs, eight different-parent mkdirs changed median requests 340 → 203 and root 412s 28 → 17; same-parent requests changed 607 → 374, revision PUTs 72 → 58 and root 412s 28 → 21. Median batch times were 2596.4 → 2464.8 ms for different parents and 5444.7 → 4386.0 ms for one parent.

On tmpfs, eight different-parent mkdirs changed median requests 258 → 185 and root 412s 20 → 14; same-parent requests changed 491 → 322, revision PUTs 62 → 48 and root 412s 23 → 16. Median batch times were 990.4 → 1346.5 ms for different parents and 2021.5 → 2207.4 ms for one parent.

Same-parent XFS excess revision PUTs above the minimum successful count of 16 fell from 56 to 42 (25%). Repeated four-file listing/stat halved GETs (26 → 13). However, tmpfs different-parent and same-parent median completion regressed despite fewer requests, while some lower-concurrency XFS mutations also became slower. Retry jitter and extra preflight/validation reads trade delay for fewer losing preparations. These observations support request-amplification reduction, not universally faster operations.

The tmpfs same-name median also prepared more revisions (14 → 16) and had more root 412s (6 → 7), even though overall requests and time decreased: faster preparations can reach CAS before a winner becomes visible. Ranges and all five batches are retained in JSON; independent medians should not be summed or treated as one representative batch.

The single mutable root and same-parent read invalidations remain serialization limits. Real Drive was measured separately: [Drive/writeback follow-up](drive-namespace-cache-2026-12-06.md). It shows that fewer S3 requests alone do not improve the write-through Drive critical path.

## Limits and validation

Both versions use debug builds and connection-closing HTTP proxies, not direct release-mode S3 throughput. tmpfs removes persistent disk sync latency but includes encryption, FUSE, SDK and proxy overhead. A single mutable root still serializes commits; same-parent operations still invalidate each other. Cold reads, large namespaces and other workloads can behave differently. A separate post-optimization Drive experiment is linked above. No production-volume conversion was performed.

Local Rust regressions, format/clippy checks, profiler tests and the disposable MinIO mounted-client verification cover this change. Deterministic tests force both transactions past preflight, then verify that the CAS loser uploads no second revision and reuses its unchanged leaf. Separate tests reject stale read sets without any PUT, check latest-root visibility through independent caches, retain pinned snapshots, enforce read limits, and exercise negative reads/ABA/lost replies.

All test mounts and MinIO servers stopped. Generated passwords and temporary backend data were removed; reports retain no credentials or signed headers.

## Reproduction

```sh
cargo build --locked
python3 scripts/bench-namespace-minio.py --binary target/debug/simultafs \
  --minio /path/to/minio --label optimized-xfs --work-dir .runtime/optimized-xfs --rounds 5
python3 scripts/bench-namespace-minio.py --binary target/debug/simultafs \
  --minio /path/to/minio --label optimized-tmpfs --work-dir .runtime/optimized-tmpfs \
  --data-parent /dev/shm --rounds 5
```
