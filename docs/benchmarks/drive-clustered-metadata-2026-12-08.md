# Small-file copies and directory reads on Drive (2026-12-08)

Compare the initial clustered B+Tree (`828b2a9`, header v8 / namespace v3) with
canonical embedded revisions and deferred COW (`fc6ed87`, header v9 / namespace v4).
Both use inode v13. This is the same before/after write-optimization comparison
as the [MinIO report](metadata-write-amplification-2026-12-08.md), not the older
radix format. These are actual Drive round trips, with no artificial delay. The independent
[single-gateway cache control](drive-gateway-cache-2026-12-08.md) measures the
operating model where remote persistence may lag behind foreground operations.

## Isolation and method

- A new UUID folder under Drive's Buckets root, containing independent disposable
  buckets and volume prefixes. Test gateways were rooted at that UUID folder,
  outside the existing user buckets. No existing volume was opened, formatted,
  migrated or cleared. The production gateway and cache were not restarted or changed.
- Matched debug executables and verbose/header instrumentation, loopback S3,
  client parallelism 2, S3 limit 8,
  metadata TTL 20 s, inode polling 3600 s and unchanged cache byte budgets.
- Patched `v1.76.0-simultafs-writeback3` gateway, full VFS cache, 60 s writeback,
  directory cache 24 h, four upload transfers during the copy.
- Both private test OAuth config copies retain Drive's default 100 ms API pacing,
  matching production. Only the explicit verification drain
  raises test-gateway transfers to 32 and forces queued expiry. These test settings
  were not applied to production, so flush times are not production-drain forecasts.
- GNU `cp --preserve=mode,timestamps` copies **300 × 4 KiB** files (1,228,800
  application bytes), followed by explicit fsync on every target. Copy and fsync
  are timed separately and together. With delayed gateway writeback, that barrier
  acknowledges publication in the gateway cache; server power-loss durability was not tested. Actual Drive persistence is checked later.
- Normal unmount, a fresh FUSE process for cache-backed listing, then complete
  upload drain with the mutable root held behind dependencies. A new cache-disabled
  gateway and fresh FUSE process measure the first real Drive-backed listing.
- Listings use `os.scandir` plus `entry.stat()` for all 300 files, with the kernel
  attribute TTL expired before repeats. Mount initialization is separate. This does
  not measure Nautilus thumbnails or file-content reading during the listing.
- Finally, **all 300 contents, sizes, modes and mtimes** are checked through the
  cache-disabled gateway using four readers. Only the UUID test folder is removed
  after both versions pass. The raw signed headers/OAuth files stay private.
- Single runs, randomized inode placement and a shared account/network. Production
  was already uploading a large queue throughout; these are not p95 or isolated-WAN claims.

## Copy and fsync

| Measurement | Before → after |
| --- | ---: |
| GNU cp seconds | 75.368 → 45.577 |
| Explicit fsync seconds | 5.649 → 5.252 |
| Copy + fsync seconds | 81.018 → 50.829 |
| Files/s including fsync | 3.70 → 5.90 |
| Application KiB/s including fsync | 14.81 → 23.61 |
| S3 HTTP attempts | 4,116 → 1,605 |
| S3 uploaded wire-body bytes | 20,958,929 → 10,900,873 |
| Applied root PUTs | 304 → 303 |
| Conflicting root PUTs | 0 → 0 |
| Drive API attempts during copy + fsync | 150 → 3 |

S3 requests: **61.0% fewer**. uploaded S3 bytes: **48.0% fewer**. Elapsed copy + fsync: **37.3% shorter** (1.59× throughput).

| Copy PUT category | Before → after |
| --- | ---: |
| revision | 1,425 → 0 |
| page | 2,087 → 1,002 |
| pack | 300 → 300 |
| root | 304 → 303 |

The 300 data packs remain real uploads; no file data or fsync was omitted.
Root-count differences, if present, are scheduling by the existing common queue,
not an earlier acknowledgement. Drive API attempts inside the copy window are
only part of the cost because background uploads continue afterward.

## Directory reads and Drive verification

| Phase | S3 attempts, before → after | Drive API attempts, before → after | Wall seconds, before → after |
| --- | ---: | ---: | ---: |
| list_stat_cold | 8 → 11 | 5 → 4 | 0.439 → 0.455 |
| list_stat_repeat | 0 → 0 | 0 → 0 | 0.274 → 0.269 |
| mount_without_gateway_cache | 6 → 5 | 14 → 11 | 14.129 → 11.968 |
| list_stat_drive_cold | 8 → 11 | 8 → 11 | 3.520 → 6.695 |
| list_stat_drive_repeat | 0 → 0 | 0 → 0 | 0.269 → 0.261 |
| verify_all_drive_files_without_cache | 304 → 304 | 301 → 301 | 79.412 → 78.546 |

`list_stat_cold` is a fresh client with the server VFS cache populated. In contrast,
`list_stat_drive_cold` uses a newly started cache-disabled gateway after the queue
is empty. Repeat scans still benefit from the client metadata TTL. The expected
large-directory clustering improvement was already present in the before build;
this follow-up mainly removes redundant writes, so first-list gains are not
expected to scale with the drop in write requests.

The cache-disabled first scan **regressed in this run**: 8 → 11 page GETs and
3.520 → 6.695 s. Each S3 page GET averaged about 1.040 s on both versions; no
external revision or data-pack GET was needed by that scan. Page layout/occupancy
and request dependencies differed between the separately seeded trees. This is
not a controlled attribution to one planner change, but it prevents claiming
unchanged cold-Drive latency. The server-cache scans remained about 0.45 s and
repeat scans made no S3 requests within the configured TTL.

## End-to-end Drive API work

Counts cover format, copy, flush, all remounts and readback. Cleanup is excluded.
HTTP latency is time to response headers; summed concurrent latencies are not wall time.

| Drive API category | Before → after |
| --- | ---: |
| GET download | 313 → 315 |
| GET list | 7,674 → 2,636 |
| POST create | 6 → 4 |
| POST upload | 3,824 → 1,308 |
| All Drive API attempts | 11,817 → 4,263 |
| HTTP statuses | 200: 11,504, 206: 313 → 200: 3,948, 206: 315 |

Verification drain seconds (forced expiry / 32 transfers): 1124.586 → 384.131. Uploads may already have run during copy. Do not treat this as whole-copy remote-durability latency or a prediction for the four-transfer production queue.

All final queues reported zero pending/in-progress uploads, zero errored files and
no out-of-space condition before independent Drive readback. Final queue metrics:

| Version | Objects retained in test cache | Cache bytes | Queued / uploading / errors |
| --- | ---: | ---: | ---: |
| Before | 3,824 | 20,198,389 | 0 / 0 / 0 |
| After | 1,308 | 10,143,191 | 0 / 0 / 0 |

Background production queue at the start of each selected run: before-clean: 21,506 queued / 4 uploading / 0 errors; after: 18,941 queued / 4 uploading / 0 errors; the existing queue was never flushed or edited by this test.

## Reproduction and validation

Prepare a new UUID test root and empty child buckets using the private connection
profile. Clone the OAuth config privately, retain the same Drive pacing for both
runs, then run each executable with a different fresh work directory and bucket:

```sh
python3 scripts/bench-directory-drive.py \
  --binary /path/to/versioned/simultafs --label before-or-after \
  --work-dir /private/fresh/results --rclone /path/to/rclone-drive-s3-fixed \
  --drive-config /private/cloned-rclone.conf \
  --drive-remote drive-buckets:UUID-TEST-ROOT/ --bucket TEST-BUCKET \
  --copy-directory --entries 300 --small-bytes 4096 \
  --writeback-seconds 60 --metadata-cache-seconds 20 \
  --gateway-dir-cache-time 24h --flush-transfers 32 --flush-timeout-seconds 1800
```

The benchmark's three parser/accounting regression tests and Python compilation
pass. This run changes the harness and documentation, not the tested filesystem
code. Large raw per-request logs and credentials are not committed.

- Before executable SHA-256: `1c57d61c7bfd529bd54751f240be01144515f311f9f4edef3d3c29e74758d2a3`.
- After executable SHA-256: `6345a99537d11805e0332cb8d0b962c44a527c6ff5ababbcb27af6bb835fbd8c`.
