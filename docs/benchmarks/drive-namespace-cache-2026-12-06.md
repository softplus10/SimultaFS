# Drive metadata caching and optional gateway writeback

Measured 2026-12-06 (Asia/Tokyo), runtime `dcde72c`, using the installed rclone v1.76.0 build and separate loopback gateways. The [sanitized JSON](drive-namespace-cache-2026-12-06.json) records binary SHA-256, every phase, methods/statuses/latencies, per-client outcomes, raw-HTTP pairing counts and baseline artifact hash. All test volumes used fresh UUID prefixes. Production configuration, installed device packages and existing volumes were not changed.

The [initial atomic-namespace profile](atomic-namespace-2026-12-06.md) is the before baseline (`1c6e1ae`). These are sequential single observations, not paired trials or stable p95 measurements. Random identities/radix shape, gateway cache state and API latency can change counts/times. Clients ran locally on the Linux server; inter-device/VPN latency is additional. Four 512-byte files exercise metadata, not bulk data-transfer throughput.

## Client optimization with write-through Drive

The immutable revision LRU and corrected page LRU eliminate redundant S3 reads while retaining fresh root checks. Preflight rejects stale read sets before uploads, and CAS retries preserve prepared work when its read set stays valid. All metadata still publishes through one root CAS. Online namespace operations now have a separate bounded 64-attempt budget, and wait before pinning a retry snapshot to avoid starvation under continuous writers.

| Operation | Seconds before → after | S3 requests before → after | Drive requests before → after |
| --- | ---: | ---: | ---: |
| `mkdir_root` | 10.336 → 10.898 | 9 → 7 | 17 → 17 |
| `mkdir_nested` | 11.074 → 12.115 | 15 → 10 | 19 → 19 |
| `seed` | 83.023 → 80.590 | 108 → 76 | 130 → 130 |
| `list_stat_cold` | 6.613 → 6.786 | 50 → 31 | 6 → 6 |
| `list_stat_repeat` | 0.276 → 0.163 | 30 → 15 | 0 → 0 |

The warm listing becomes faster because half the S3 requests disappear; both versions issue zero Drive calls for it. New-directory latency stays around 11–12 seconds because the actual Drive request count is unchanged. Each of the four files in `seed` is created, written and fsynced separately.

## Independent-client contention, cache disabled

One mkdir per active client per scenario. Different-name batches all completed successfully; same-name races had one creator and EEXIST losers. Every independent client agreed on final shared names and nlink. Baseline root counters were derived after a query-string classifier bug; the baseline artifact retains that attribution. New root counters are directly categorized.

| Scenario | Seconds before → after | S3 requests before → after | Drive requests before → after | Root 412 before → after |
| --- | ---: | ---: | ---: | ---: |
| `disjoint_1` | 11.959 → 11.131 | 15 → 10 | 18 → 18 | 0 → 0 |
| `same_parent_1` | 10.289 → 10.329 | 9 → 7 | 17 → 17 | 0 → 0 |
| `same_name_1` | 10.592 → 10.807 | 9 → 7 | 17 → 17 | 0 → 0 |
| `disjoint_2` | 21.627 → 22.594 | 34 → 27 | 49 → 49 | 1 → 1 |
| `same_parent_2` | 26.557 → 26.589 | 34 → 28 | 56 → 56 | 1 → 1 |
| `same_name_2` | 15.589 → 16.643 | 29 → 22 | 40 → 40 | 1 → 1 |
| `disjoint_4` | 39.089 → 40.233 | 90 → 78 | 136 → 136 | 6 → 6 |
| `same_parent_4` | 63.613 → 59.457 | 114 → 99 | 190 → 194 | 6 → 6 |
| `same_name_4` | 15.144 → 15.524 | 69 → 52 | 74 → 77 | 3 → 3 |
| `disjoint_8` | 119.519 → 126.717 | 332 → 320 | 693 → 699 | 28 → 28 |
| `same_parent_8` | 165.301 → 170.164 | 514 → 487 | 1010 → 1015 | 28 → 28 |
| `same_name_8` | 19.402 → 23.332 | 174 → 139 | 212 → 232 | 7 → 7 |

This runtime does not improve the eight-client Drive critical path: different-parent creation changed 119.5 → 126.7 seconds, and same-parent creation 165.3 → 170.2 seconds. Both retained 28 root 412s. Fewer S3 requests did not translate to fewer Drive requests or faster writes. Small, bounded retry waits are short compared with multi-second remote preparation, and immutable revision/page uploads still dominate. This report does not present the client optimization as a Drive write-speed improvement.

## Optional full disk cache with 60-second idle writeback

The same runtime was then tested with a separate gateway using `--vfs-cache-mode full`, `--vfs-write-back 60s`, a fresh persistent-disk cache directory, `--vfs-cache-max-age 168h` and a 1 GiB test cache target. The acknowledgement boundary changes: successful S3 PUT/fsync means accepted into the server cache; Drive upload occurs later. This is explicitly described in [rclone’s documentation](https://rclone.org/commands/rclone_serve_s3/#multipart-uploads-and-the-vfs-cache). It is not a RAM-only buffer.

| Operation | Write-through seconds | First writeback trial seconds | Drive calls during writeback operation |
| --- | ---: | ---: | ---: |
| `mkdir_root` | 10.898 | 0.289 | 0 |
| `mkdir_nested` | 12.115 | 0.583 | 0 |
| `seed` | 80.590 | 2.842 | 0 |
| `list_stat_cold` | 6.786 | 0.882 | 0 |
| `list_stat_repeat` | 0.163 | 0.443 | 0 |

The remounted client’s `list_stat_cold` is cold only at the FUSE client; the gateway disk cache is warm. Repeated listing was slower with full caching in this observation (0.163 → 0.443 seconds), despite the large write-latency improvement. The first writeback run queued 32 objects, drained them in 22.134 seconds, then verified all file bytes through a new cache-disabled gateway. Foreground latency is not Drive-durable latency.

After the initial flush, the second trial resumed ordinary work:

| Steady-state action | Seconds |
| --- | ---: |
| `mkdir_after_flush` | 0.121 |
| `overwrite_fsync_after_flush` | 0.619 |
| `flush_after_updates` | 7.081 |
| `verify_drive_data_without_cache` | 7.766 |

The second trial’s initial flush took 23.166 seconds; its later update flush took 7.081 seconds. The cache-disabled verifier found both the new directory and the exact overwritten bytes. Both runs ended with zero queued/in-progress uploads and no errored files before independent verification.

## NAS interpretation and operating boundary

The observed cached timings are usable for light personal-NAS experimentation. The write-through configuration remains too slow for frequent interactive creation. These are finite small-file tests, not multi-day reliability, power-failure or bulk-transfer certification. Core Rust checks and native MinIO/FUSE integration passed for this runtime; a separate local rclone probe verified eight-way CAS (one winner/seven 412s), process-kill recovery using the same cache, stale-token rejection after restart, and eventual backend flush.

With writeback, the server disk is the authoritative location for pending data. All devices must use the same S3 gateway; independent gateway caches are not a distributed CAS protocol. Keep cache state on persistent storage and preserve it across restarts. Losing that disk before uploads drain can lose acknowledged updates. rclone does not understand namespace-page dependencies, so an in-progress Drive copy is not guaranteed to be a complete recovery checkpoint. This test quiesces clients, holds any queued root while dependencies drain, drains the root and verifies from Drive; that finite check does not turn live asynchronous replication into write-through durability.

`--vfs-write-back 60s` means eligible after idle use, not an upload every 60 seconds. `--vfs-cache-max-age` retains clean cached objects; it does not set the dirty-write delay. Cache size targets are soft while files are open/dirty/uploading. See the [cache timing and retention reference](https://rclone.org/commands/rclone_mount/#vfs-file-caching). Server-side cache objects remain SimultaFS ciphertext. The benchmark cache has been removed after verified draining; the production gateway remains unchanged.

## Example server cache profile

For a server with sufficient free persistent storage, append these flags to its existing authenticated `rclone serve s3` command. This example has not been applied to the production service:

```sh
--vfs-cache-mode full \
--cache-dir "$HOME/.local/state/rclone/simultafs-cache" \
--vfs-write-back 60s \
--vfs-cache-max-age 168h \
--vfs-cache-max-size 50G \
--vfs-cache-min-free-space 10G
```

This is a server-side cache shared by all clients of that gateway. The experiment used a smaller 1 GiB target. Preserve pending cache state and provide server-disk backup; the cloud copy is asynchronous. The benchmark's unauthenticated RC listener was bound to loopback for the disposable test only; it is not a production RC configuration.

The tested filesystem runtime is the PR's new-format binary, not an automatic update of installed device packages. New-format volumes require matching clients; existing volumes were not migrated. See the [format and migration boundary](../atomic-namespace.md).

## Reproduction

```sh
python3 scripts/check-rclone-writeback.py --rclone "$HOME/.local/bin/rclone" \
  --work-dir .runtime/local-writeback-check
# S3 credentials must already be present in the environment; do not print them.
python3 scripts/bench-directory-drive.py --binary target/debug/simultafs \
  --label writeback --work-dir .runtime/drive-writeback --entries 4 --writeback-seconds 60
python3 scripts/bench-namespace-contention.py --binary target/debug/simultafs \
  --label optimized --work-dir .runtime/drive-contention
```

The optional writeback benchmark uses a separate loopback-only test RC endpoint, drains its own queue before cleanup, resumes work after the first flush and checks updated plaintext through a new cache-disabled gateway. It purges only its own UUID volume. Failed runs retain private cache/config/password and cleanup metadata for investigation; do not delete a dirty cache to clear an error. The local probe never reads an rclone configuration or accesses Drive.
