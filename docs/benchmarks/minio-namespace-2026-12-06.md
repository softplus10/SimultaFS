# Local MinIO: namespace operation requests and contention

Measured 2026-12-06 (Asia/Tokyo) using the same debug runtime `1c6e1ae` as the [Drive experiment](atomic-namespace-2026-12-06.md). MinIO was built from `github.com/minio/minio@v0.0.0-20250422221226-0d7408fc9969` (the CI-pinned April 2025 source). Binary hashes, every phase, method/category/status counts and per-client outcomes are in the [sanitized JSON](minio-namespace-2026-12-06.json).

Two fresh, standalone loopback MinIO servers were tested sequentially: workspace XFS storage and `/dev/shm` tmpfs. Each used generated test credentials, an isolated bucket/prefix and eight independent Linux FUSE processes. No rclone or Drive endpoint was used. All mount processes and servers stopped, and test data/passwords were removed. tmpfs excludes persistent-storage sync latency and is not a durable-storage benchmark.

## Single-operation S3 requests

These are single XFS observations through FUSE, in a small namespace with a single radix leaf. GET includes HTTP 304. They are observed syscall costs, not universal constants: pathname depth, attribute expiry, open-file state, namespace size and prior operations change the GET count. Every mutating example below completed one successful namespace root commit and had no HTTP 412.

| Operation | GET | PUT | Total | XFS wall ms | tmpfs wall ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Mkdir in root | 5 | 4 | 9 | 210.3 | 93.6 |
| Nested mkdir | 11 | 4 | 15 | 260.6 | 168.9 |
| Create/open/close empty file | 9 | 4 | 13 | 280.0 | 134.9 |
| Inline write + fsync | 13 | 3 | 16 | 278.8 | 160.6 |
| 128 KiB write + fsync | 11 | 4 | 15 | 413.6 | 285.2 |
| chmod | 13 | 3 | 16 | 250.7 | 103.4 |
| Shrink 128 KiB to 8 B + fsync | 12 | 3 | 15 | 348.8 | 256.2 |
| Open/read/close 8 B file | 12 | 0 | 12 | 118.7 | 180.5 |
| Immediate stat | 6 | 0 | 6 | 57.8 | 60.2 |
| Stat after attribute TTL | 12 | 0 | 12 | 120.4 | 119.7 |
| List two names | 14 | 0 | 14 | 136.8 | 136.3 |
| Same-parent file rename | 7 | 4 | 11 | 1049.1 | 115.4 |
| Cross-parent file rename | 22 | 5 | 27 | 519.3 | 153.5 |
| Hard link | 19 | 4 | 23 | 363.8 | 170.2 |
| Unlink one of two links | 10 | 4 | 14 | 254.7 | 141.7 |
| Cross-parent directory rename | 19 | 5 | 24 | 407.7 | 164.7 |
| Unlink last name | 10 | 4 | 14 | 304.1 | 101.4 |
| Rmdir empty directory | 4 | 4 | 8 | 208.9 | 84.0 |
| Cold listing + stat, four files | 24 | 0 | 24 | 240.3 | 239.5 |
| Repeated listing + stat, four files | 26 | 0 | 26 | 265.4 | 262.4 |

The request columns describe XFS; tmpfs had different GET counts for some operations because cache expiry differed. The JSON contains each run separately. All DELETE counts were zero: unlink/rmdir update namespace/nlink/tombstone metadata; physical object deletion is deferred to exclusive offline GC.

A small-namespace mkdir’s four PUTs are two immutable inode revisions (new child and updated parent), one COW radix leaf, and one root CAS. A one-inode update such as chmod or inline fsync needs three PUTs. A cross-parent rename updates both parents and the moved inode: five PUTs in this example. An existing branched radix map typically adds more copied pages. Directory/file indexes add their own revision writes when promoted.

The nested mkdir GET breakdown was five root reads plus six revision reads. FUSE pathname/attribute callbacks and the high-level transaction each validate metadata; duplicate reads remain. The warm stat/listing cost shows this is worth optimizing even when backing I/O is fast.

## Contention: five batches per case

Each batch starts one mkdir per active client using a barrier. Times are median whole-batch completion, not per-client averages. The request range is per batch. Names grow across batches; the initial radix split is not excluded from timing. All different-name calls succeeded, and every same-name batch had exactly one winner with EEXIST for the losers. No EAGAIN/I/O failures or lost successful creations were observed. Every client agreed on the final shared-directory names and nlink.

### Different parents

| Clients | XFS median ms | tmpfs median ms | XFS requests/batch | tmpfs requests/batch | XFS root 412/batch | tmpfs root 412/batch |
| ---: | ---: | ---: | --- | --- | --- | --- |
| 1 | 259.7 | 98.2 | 9–15 | 9–15 | 0 | 0 |
| 2 | 619.3 | 243.5 | 31–43 | 32–42 | 1 | 1 |
| 4 | 1195.3 | 455.1 | 93–105 | 86–102 | 5–6 | 3–6 |
| 8 | 2596.4 | 990.4 | 322–348 | 253–269 | 26–28 | 14–20 |

### Same parent, different names

| Clients | XFS median ms | tmpfs median ms | XFS requests/batch | tmpfs requests/batch | XFS root 412/batch | tmpfs root 412/batch |
| ---: | ---: | ---: | --- | --- | --- | --- |
| 1 | 245.9 | 100.1 | 9–13 | 9–13 | 0 | 0 |
| 2 | 695.1 | 300.9 | 33–46 | 35–46 | 1 | 1 |
| 4 | 1942.1 | 830.9 | 134–176 | 116–157 | 6 | 4–6 |
| 8 | 5444.7 | 2021.5 | 583–751 | 449–577 | 28 | 21–24 |

### Same parent, same name

| Clients | XFS median ms | tmpfs median ms | XFS requests/batch | tmpfs requests/batch | XFS root 412/batch | tmpfs root 412/batch |
| ---: | ---: | ---: | --- | --- | --- | --- |
| 1 | 301.2 | 99.3 | 9–24 | 9–23 | 0 | 0 |
| 2 | 471.7 | 232.7 | 29–35 | 29–37 | 1 | 1 |
| 4 | 702.7 | 314.6 | 67–98 | 72–96 | 3 | 3 |
| 8 | 1251.0 | 601.0 | 240–290 | 161–222 | 7 | 4–7 |

## Interpretation

- Removing the Drive gateway/API latency makes creation much faster, but does not eliminate protocol amplification or the shared root.
- On XFS, eight same-parent requests hit the worst-case 28 root CAS conflicts in every batch: eight successful commits plus 28 losing attempts. Rebuilding after changed parent read sets also reuploads inode revisions and COW pages.
- In the root-mkdir samples, XFS root/page/revision PUT means were about 30–41 ms; tmpfs was about 3–4 ms. GET means stayed about 2–3 ms. Thus backing write/sync costs materially affect contention.
- tmpfs still needed about 0.99 s for eight different-parent creations and 2.02 s for eight same-parent creations. Debug execution, HTTP/FUSE/proxy overhead, repeated validation and root retries remain; this is not an optimized release-build or direct-S3 microbenchmark.
- Request totals include preparatory writes from losing transactions. A count near 600 requests for eight same-parent creations is not 600 successful mutations. Baseline steady-state batching, cache policy and avoiding work against a known-stale root are follow-up optimization targets.

## Reproduction

```sh
cargo build --locked
python3 scripts/bench-namespace-minio.py --binary target/debug/simultafs \
  --minio /path/to/minio --label xfs --work-dir .runtime/minio-xfs --rounds 5
python3 scripts/bench-namespace-minio.py --binary target/debug/simultafs \
  --minio /path/to/minio --label tmpfs --work-dir .runtime/minio-tmpfs \
  --data-parent /dev/shm --rounds 5
```

The script starts/stops MinIO, creates its own credentials and bucket, measures through separate per-client HTTP proxies, unmounts all clients and deletes only its own temporary MinIO data. Proxies preserve signed paths/headers and close connections, matching the earlier Drive profiler’s connection policy. Final request counts are selected by request start time after clients drain so fast responses cannot fall between accounting windows. Reports contain no credentials, signed headers or object paths.
