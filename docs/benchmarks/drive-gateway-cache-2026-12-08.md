# Single-gateway cache performance on Drive (2026-12-08)

The operating model is **one shared gateway**, with Drive allowed to lag far behind.
This measures client-to-gateway operations rather than waiting for remote durability.
Compare the initial clustered B+Tree (`828b2a9`, header v8 / namespace v3) with
canonical compact revisions and deferred COW (`fc6ed87`, header v9 / namespace v4).
Both use inode v13. This is the same write-optimization comparison as the
[MinIO report](metadata-write-amplification-2026-12-08.md); both already have the
ordered inode B+Tree, so the earlier radix-to-B+Tree read gains are not measured again.

## Isolation and method

- A new UUID root under Drive's Buckets folder, with independent disposable
  before/after buckets and volume prefixes. Test gateways expose only this root.
  Existing user buckets, volume passwords and objects were not opened or modified.
  The production service and its cache were not restarted, cleared or reconfigured.
- Matched debug builds, loopback S3, parallelism 2, S3 limit 8, metadata TTL 20 s,
  inode polling 3600 s and unchanged page/value-cache byte budgets.
  Both gateways enable the same verbose/header instrumentation; production uses
  a quieter log level, so foreground timings include benchmark logging overhead.
- Patched `v1.76.0-simultafs-writeback3` gateway, full VFS cache, 24 h directory
  cache and default 100 ms Drive API pacing. **The test-only writeback delay is
  3600 s**, so immutable data is not uploaded during these short workloads.
  Production remains at 60 s. No artificial S3/network delay is added.
- GNU `cp --preserve=mode,timestamps` copies 300 × 4 KiB files (1,228,800 source
  bytes). Every target is explicitly fsynced afterward. Copy, fsync and their
  combined interval are reported separately.
- Clients unmount normally. A new FUSE process measures first and repeated
  directory scans with `os.scandir` and all 300 `entry.stat()` calls. The kernel
  attribute TTL expires before repeat scans; mount initialization is separate.
- Another fresh client verifies **all 300 file contents, sizes, modes and mtimes**
  against the pending objects through the same live gateway cache, with four readers.
- This does **not** claim Drive readback or power-loss durability. In this gateway,
  S3 PUT closes the VFS file without calling its Sync method, and cache metadata
  replacement also lacks a file/directory fsync barrier. Client fsync waits for
  root publication acknowledged by the gateway; it is not proof that a sudden
  server power loss cannot discard acknowledged cache state. A gateway used as
  primary storage needs a durable local commit protocol in addition to root CAS.
- After verification, test clients and gateways stop and only disposable UUID
  volumes/caches are removed. The separate [remote flush/readback run](drive-clustered-metadata-2026-12-08.md)
  has also completed; it observes a slower cache-disabled first scan in one run.
- Production already had a large upload backlog. A separate test volume was also
  draining in the background during both selected runs. These are single runs on
  a shared host/account/network, not controlled-WAN or p95 claims.

## Results

| Measurement | Before → after |
| --- | ---: |
| GNU cp seconds | 81.215 → 47.255 |
| Explicit fsync seconds | 5.091 → 10.917 |
| Copy + fsync seconds | 86.307 → 58.172 |
| Files/s including fsync | 3.48 → 5.16 |
| Application KiB/s including fsync | 13.90 → 20.63 |
| Copy + fsync S3 attempts | 4,252 → 1,795 |
| Copy + fsync S3 uploaded wire-body bytes | 21,836,341 → 12,938,733 |
| Applied root PUTs | 306 → 304 |
| Conflicting root PUTs | 0 → 0 |
| Drive API attempts during copy | 3 → 3 |
| Drive data-upload attempts during copy | 0 → 0 |

S3 requests: **57.8% fewer**. S3 upload bytes: **40.7% fewer**. Copy + fsync: **32.6% shorter**, or 1.48× throughput.

The fsync-only loop was slower in this single run. It made only 7 → 4 S3 attempts,
whose summed HTTP time was 0.094 → 0.198 s, while the loop took 5.091 → 10.917 s.
That remaining wait needs client/FUSE/queue profiling; these measurements do not
establish a Drive bottleneck or a stable fsync regression. The combined copy and
barrier interval is the comparison that includes all required publication work.

| Copy PUT category | Before → after |
| --- | ---: |
| revision | 1,425 → 0 |
| page | 2,221 → 1,191 |
| pack | 300 → 300 |
| root | 306 → 304 |

All 300 data packs remain real S3 writes; no data or fsync was omitted. Small
root-count differences arise from scheduling by the existing common commit queue.
The first pack-directory creation can still require a few Drive metadata API calls,
even when data uploads are delayed. Request counts include all HTTP attempts;
uploaded wire-body bytes exclude headers and are not application payload bytes.

| Cache-backed operation | S3 attempts, before → after | Drive API attempts, before → after | Seconds, before → after |
| --- | ---: | ---: | ---: |
| mount_cold | 6 → 5 | 0 → 0 | 4.139 → 3.834 |
| list_stat_cold | 12 → 10 | 0 → 0 | 0.470 → 0.512 |
| list_stat_repeat | 0 → 0 | 0 → 0 | 0.304 → 0.310 |
| verify_all_cached_files | 312 → 310 | 0 → 0 | 3.936 → 3.801 |

The first scan has a cold client and a populated server cache. Repeat scans
benefit from the 20 s client TTL. Both builds already cluster same-birth-directory
inodes; this optimization chiefly removes writes, so similar listing performance
is expected. Thumbnails, arbitrary mixed-origin directories, cold Drive downloads
and clients with WAN round trips are outside this measurement.

## Implications

Drive flush latency is not the foreground bottleneck in this operating model.
Hundreds of sequential local S3/VFS metadata operations still cost time even with
zero Drive data uploads. A durable local S3 origin with asynchronous Drive backup
is a suitable direction if the gateway disk is intended to hold the primary copy.
Keep the root CAS for independent-client conflict detection; local fsync/WAL and
recovery are separate requirements, not replacements for logical concurrency control.

## Reproduction and validation

With disposable UUID-rooted buckets and a private cloned OAuth config:

```sh
python3 scripts/bench-directory-drive.py \
  --binary /path/to/versioned/simultafs --label before-or-after \
  --work-dir /private/fresh/results --rclone /path/to/rclone-drive-s3-fixed \
  --drive-config /private/cloned-rclone.conf \
  --drive-remote drive-buckets:UUID-TEST-ROOT/ --bucket TEST-BUCKET \
  --copy-directory --entries 300 --small-bytes 4096 --cache-only \
  --writeback-seconds 3600 --metadata-cache-seconds 20 --gateway-dir-cache-time 24h
```

The three Python parser/accounting tests and compilation pass. Filesystem code is
unchanged from the version whose full suite passed 304 tests and 13 real MinIO
tests. `verified` in these reports refers to gateway-cache readback;
`drive_readback_without_cache` is explicitly false. Raw headers, generated
passwords and OAuth config files are not committed.

- Before executable SHA-256: `1c57d61c7bfd529bd54751f240be01144515f311f9f4edef3d3c29e74758d2a3`.
- After executable SHA-256: `6345a99537d11805e0332cb8d0b962c44a527c6ff5ababbcb27af6bb835fbd8c`.
