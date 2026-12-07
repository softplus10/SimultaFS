# Twenty-second metadata read cache, 2026-12-07

New mounts default to `--metadata-cache-seconds 20`; zero disables this cache.
The library stays uncached until configured explicitly. Remote lookup/stat/reopen
results may lag until expiry and a new access. Confirmed local commits refresh the
cached root immediately, while read hits never extend its age. This deliberately
changes read freshness; CAS write validation, stale-precondition guards, recovery
and offline administration still use fresh roots. See [policy and configuration](../metadata-read-cache.md).

## Measurement

The **same frozen binary** runs once per policy/backend, with client metadata TTL
zero versus 20 seconds, 100 ms added S3 RTT, request limit eight and parallelism two.
All runs enable sanitized request attribution. Before/after run sequentially per
backend, with the two backends measured in parallel. No compilation occurs during
timing. MinIO uses disposable tmpfs storage and `--copy-only`. Drive uses isolated
UUID prefixes, a separate patched rclone gateway, persistent VFS caching and
60-second writeback. Production services and installed clients are not changed.

`cp_batch_8_files_fsync` runs real GNU cp preserving mode/timestamps on eight 4 KiB
files, then fsyncs every destination. `copy2_64k_fsync` copies/preserves/fsyncs one
64 KiB file. Every run verifies bytes, mode and mtime. Single-run observations are
subject to host/backend and kernel callback variation, not a throughput guarantee.

| Backend / operation | S3 requests: 0 s → 20 s | Seconds: 0 s → 20 s |
| --- | ---: | ---: |
| minio / `copy2_64k_fsync` | 21 → 7 | 2.196 → 0.635 |
| minio / `cp_batch_8_files_fsync` | 148 → 42 | 14.454 → 2.572 |
| drive / `copy2_64k_fsync` | 21 → 7 | 2.340 → 0.757 |
| drive / `cp_batch_8_files_fsync` | 148 → 42 | 14.740 → 2.710 |
| drive / `list_stat_repeat` | 16 → 0 | 2.668 → 0.153 |

Both backends reduce eight-file cp from 148 to 42 requests (about 72%). Root GETs
fall 106 → 0 during the measured copy; nine root PUTs, nine page PUTs and 24 inode
revision PUTs remain. Own-mount CAS conflicts stay zero. The measured copy completes
about 5.4–5.6 times faster. Kernel callback counts can also change as the copy gets
faster, but all remaining warm metadata callbacks reuse a coherent cached root.

Zero root GETs in this warm, short phase is not a promise of zero reads indefinitely.
Cold roots, expired windows, misses in immutable-object caches, conflicting writers
and strict write/error validation can still issue GETs. A confirmed local write is
a real CAS validation and updates the cached root; read hits do not renew its age.
Other clients can make a cached reader stale, as explicitly allowed by the policy.

The warm Drive listing makes zero S3 requests in this sample. These are client-to-S3
gateway savings, not equivalent counts of Google API calls: foreground gateway reads
can already be served from rclone's disk cache.

## Correctness and persistence

The full default all-target suite passed **276 tests**, with 14 ignored by default.
Formatting and Clippy with warnings denied passed in default and sharing builds.
New cache regressions verify stale remote reads and expiry, no sliding renewal on
hits, immediate local create/rename/delete visibility, stale same-name write
conflicts, refresh errors without expired fallback, concurrent refresh coalescing,
and file merges/conflicts with cached versions. Zero TTL restores backend read
validation. Immutable per-operation views preserve a coherent metadata tree.

Seven explicitly enabled MinIO checks passed on a fresh server. The new cached
case uses two independent 20-second clients and a strict observer: 32 concurrent
creates are retained, same-name creation has one winner, opposite directory moves
cannot form a cycle, and disjoint file updates retain both clients' bytes. Existing
conditional PUT, persistence/COW/conflict, three-client/pinned-reader, namespace
cycle and snapshot/GC tests also pass. One first attempt failed with an incomplete
HTTP response in the existing uncached persistence scenario. The unchanged tests
all passed after recreating the temporary server; production retry policy was not
changed. Both initial and repeated logs are retained.

Both Drive policies explicitly drained pending uploads with zero upload errors,
then started a new client through a fresh cache-disabled gateway and verified file
content, mode, mtime and namespace/link state. The new verification process acquires
a fresh root from Drive before applying its client cache policy; it does not reuse
the producer's in-memory root. This verifies persistence independently of the
producer cache. The explicit drain does not measure the natural 60-second timer.

Private sanitized reports and binary hash: `/home/hkim/.local/state/simultafs/metadata-cache-20261207T091016Z/{minio,drive}-{strict,cached}/report.json`. Credentials and raw gateway headers remain private.
