# Atomic namespace through rclone / Google Drive

Measured on 2026-12-06 (Asia/Tokyo). Lease baseline: `4f726db`; final atomic runtime: `1c6e1ae`. Later commits only adapt integration assertions, document resource bounds and record these results. The final binary SHA-256 is in the [sanitized aggregate JSON](atomic-namespace-2026-12-06.json).

Header v5/inode v12 use [one namespace-root CAS](../atomic-namespace.md). Existing production data was untouched. All runs used new UUID prefixes, isolated loopback gateways and independent Linux FUSE processes on the same host. These are concurrent clients, not eight physical devices or a LAN latency benchmark.

## Contention

One mkdir per active client per scenario, at 1/2/4/8 clients. Eight mount processes were opened before the sequence. Times are whole-phase wall time; request counts include every HTTP attempt starting in that phase. “Created” excludes EEXIST. EAGAIN is an unsuccessful call, not a successful serialized operation. For same-name races one creation and the remaining EEXIST outcomes are expected.

### Different parents

| Clients | Created, lease → atomic | Wall seconds, lease → atomic | S3 requests | Drive requests | HTTP 412 responses |
| ---: | --- | --- | --- | --- | --- |
| 1 | 1 → 1 | 15.007 → 11.959 | 12 → 15 | 24 → 18 | 0 → 0 |
| 2 | 2 → 2 | 29.109 → 21.627 | 29 → 34 | 66 → 49 | 1 → 1 |
| 4 | 4 → 4 | 60.466 → 39.089 | 81 → 90 | 194 → 136 | 5 → 6 |
| 8 | 8 → 8 | 105.013 → 119.519 | 263 → 332 | 647 → 693 | 28 → 28 |

### Same parent, different names

| Clients | Created, lease → atomic | Wall seconds, lease → atomic | S3 requests | Drive requests | HTTP 412 responses |
| ---: | --- | --- | --- | --- | --- |
| 1 | 1 → 1 | 15.191 → 10.289 | 9 → 9 | 24 → 17 | 0 → 0 |
| 2 | 1 → 2 | 15.523 → 26.557 | 33 → 34 | 37 → 56 | 1 → 1 |
| 4 | 1 → 4 | 16.568 → 63.613 | 81 → 114 | 58 → 190 | 3 → 6 |
| 8 | 1 → 8 | 16.748 → 165.301 | 177 → 514 | 95 → 1010 | 7 → 28 |

### Same parent and same name

| Clients | Created, lease → atomic | Wall seconds, lease → atomic | S3 requests | Drive requests | HTTP 412 responses |
| ---: | --- | --- | --- | --- | --- |
| 1 | 1 → 1 | 15.962 → 10.592 | 9 → 9 | 25 → 17 | 0 → 0 |
| 2 | 1 → 1 | 15.287 → 15.589 | 33 → 29 | 34 → 40 | 1 → 1 |
| 4 | 1 → 1 | 27.039 → 15.144 | 83 → 69 | 76 → 74 | 3 → 3 |
| 8 | 1 → 1 | 19.133 → 19.402 | 177 → 174 | 94 → 212 | 7 → 7 |

Baseline same-parent and same-name races returned EAGAIN for all losers at 2/4/8 clients. Exact outcome counts, per-client elapsed times, successful throughput, nearest-rank p50/p95 and derived root-commit request summaries are in JSON. With at most eight samples, p95 is effectively the maximum and is not a tail-latency estimate.

## Single-client directory operations

The lease column below is the mean of the two earlier optimized-lease runs recorded in [the original profile](directory-drive-2026-12-06.md). The atomic column is one new run of the same original profiler: four fsynced 512-byte files, cold remount followed by repeated attribute listing. The FUSE attribute TTL is expired before each listing.

| Operation | Lease seconds → atomic seconds | S3 requests, lease range → atomic | Drive requests, lease range → atomic |
| --- | --- | --- | --- |
| Mkdir in root | 9.229 → 10.336 | 6 → 9 | 14 → 17 |
| Nested mkdir | 15.117 → 11.074 | 12 → 15 | 24 → 19 |
| Cold listing + stat | 5.982 → 6.613 | 25 → 50 | 6 → 6 |
| Repeated listing + stat | 0.148 → 0.276 | 15 → 30 | 0 → 0 |

## Findings and limits

The change provides an atomic publication point, removes expiring directory/root leases and makes independent read-set validation the only distributed commit protocol. It does not remove global commit serialization. Different-parent mutations still share the root; same-parent mutations also invalidate one another’s read sets and must rebuild their directory edit.

The first uncommitted COW prototype placed each inode’s revisions in a separate backing directory and recreated every COW path on rebase. Its eight-client observations are retained separately in JSON (139.106s different-parent, 198.237s same-parent, 33.094s same-name). The final layout shares the normal revision directory and memoizes prepared subtrees by base reference, hash path and change digest. A unit regression proves a disjoint loser reuses its prepared leaf while retaining the winner’s update. Prototype timings are exploratory, not a versioned baseline.

The remaining costs are immutable revision/page uploads, rereading changed roots and validating read sets, root CAS retries, and full-operation retries after parent changes. The JSON preserves page/revision categories and derives root attribution for the timed empty-directory workload. The eight-client result must be assessed together with successful calls and request amplification: atomicity is a correctness improvement, not a claim that every contention level became faster.

At eight different parents, there were 36 root PUT attempts (eight applied,
28 HTTP 412 responses), 99 immutable-page PUTs and 16 revision PUTs. Root PUTs
averaged 3.083 seconds, page PUTs 2.639 seconds and revision PUTs 2.796 seconds.
At one shared parent, 36 root attempts accompanied 104 page PUTs and 72 revision
PUTs: parent read-set conflicts caused complete operation restarts and orphan
preparations. This is measured request amplification, not a quota-throttling claim.

The original S3 root classifier missed SDK `?x-id=...` query parameters. Raw
“other” method aggregates remain in JSON. During empty-directory timed phases,
all unmatched GET/PUT requests target the root (other metadata keys are pages or
revisions; headers/packs are not accessed), so root counts/timing can be derived.
Root PUT totals equal applied creations plus observed HTTP 412s in every case.
The root GET status split is unavailable. The profiler classifier is corrected
and has a query-parameter regression; these phases were not rerun just for labels.

Possible next optimizations preserve the single commit protocol: avoid preparing against a known-stale root and measure conflict backoff against the observed multi-second PUT latency; parallelize independent COW page preparation with a bounded request budget; improve immutable page/revision caching after root validation. A lower-latency metadata object store while keeping encrypted data packs on Drive is a larger architectural option. These are follow-up options, not behavior implemented by this PR.

Timed windows exclude verification and unmount. Baseline validation redundantly statted every success from every active client; the final run checks each success through an independent observer and compares every client’s final shared-directory listing/nlink. This reduces untimed cold-stat traffic and can change cache warm-up. Namespace growth (including the initial radix split), random key placement, backend latency and a single sample per contention case limit statistical comparisons. Root and nested single-client profiles use the unchanged original workload.

S3 timing covers the complete proxied response; Drive timing ends at response headers. Sums overlap when requests run concurrently and are not phase wall time. HTTP 412 is an actual storage precondition failure; EAGAIN can also result from local lease/retry rules without an HTTP 412.

## Validation and reproduction

- Rust: 221 tests passed locally, eight external/root-dependent tests intentionally ignored in that run; the dedicated S3 CI runs the disposable MinIO cases.
- Namespace tests cover atomic multi-object visibility, failed preparation/publication, ambiguous root responses, negative reads, ABA, radix splits/deletes, disjoint subtree reuse and concurrent move cycles.
- Seven disposable MinIO cases and the three-mounted-client workload passed in GitHub Actions.
- Two native FUSE clients on disposable local rclone S3 verified file content/attribute refresh, creation races, cross-directory directory rename, rmdir and nlink.
- The revision-aware gated FUSE harness passed locally: asynchronous close, independent-file progress, fsync barriers, unmount and INT/TERM/HUP drains, deferred errors, explicit retry and shutdown deadlines.
- Actual Drive contention verifies observed creations through independent clients and all clients’ final shared-directory agreement.
- No raw HTTP headers, Drive IDs, OAuth/S3 credentials, private configuration copies or user volume contents are included in the artifacts.

```sh
# Load S3_* credentials privately, then run from a checkout of the corresponding runtime.
cargo build --locked
python3 scripts/bench-namespace-contention.py --binary target/debug/simultafs \
  --label atomic --work-dir .runtime/contention-reproduction
python3 scripts/bench-directory-drive.py --binary target/debug/simultafs \
  --label atomic --work-dir .runtime/directory-reproduction
```

The profilers copy rclone configuration into private work directories, use a separate loopback gateway and remove only their own UUID volume after successful completion. On failure, their private cleanup metadata identifies the test prefix; all mounts must be stopped before cleanup. Never point a formatting test at an existing volume.
