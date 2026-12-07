# Automatic FUSE small-file writeback batches, 2026-12-07

Ordinary `cp`, file managers and existing applications use this path automatically
on the updated mounted client. No import command or format migration is needed.
Production services, cached user data and installed clients were not changed.

## Behavior and boundaries

Background closes and dirty-file attribute updates use a 2,000 ms quiet window,
with eligibility capped at three windows, and at most 32 candidates per worker.
`--writeback-delay-ms` accepts 0–5,000; `--writeback-batch-files` accepts 1–64.
Fsync/fdatasync, directory/mount-wide barriers, shutdown and resource pressure
bypass waiting. Close is still asynchronous; persistence requires a successful
barrier as before. Worker/network delays are additional to the eligibility timer.

Eligible files have inline baselines and size at most 64 KiB, no pending pack
uploads, and bounded simple history. Other files follow individual publication.
Preparing a batch computes final bodies while retaining dirty sessions. One root
transaction publishes their inode revisions; only CAS/receipt success advances
session bases and clears edits. Active local sessions retain pending data and
attributes through close, allowing copy-and-preserve-attributes to coalesce.

Insufficient batch memory falls back to individual commits. Read-set conflicts
fall back to existing per-file byte/attribute merge and ABA rules. A rejected
inode revision is marked failed without silently retrying that member; healthy
members can proceed. An unknown root outcome fails the batch closed and retains
every dirty generation. Page/root failures may affect the whole batch. Known
failures stay latched until an explicit retry observes them, including after the
last descriptor closes.

Inode mutexes run in bounded blocking workers. Candidates unable to participate
are requeued before a worker waits on network or a busy primary, allowing another
worker to service their fsync. Old requeued jobs cannot overwrite newer completion
counters. Closed jobs release session references before pruning bookkeeping.

Create, mkdir, unlink, rename and clean-file attribute changes retain their
synchronous completion boundaries. This patch does not batch every namespace
operation. A common coordinator could include these with pending data, but must
reply only after CAS and retain each operation's atomicity. A sequential copy
cannot issue its next dependent syscall before the previous reply. Read-only
operations still fetch the current root; no freshness TTL was introduced.

## Measurement setup

Baseline is `70ebdc5` (optimistic CAS without preflight). Both clients use the same
tracked scripts, 100 ms added S3 delay, request limit 8 and parallelism 2. MinIO
uses disposable tmpfs volumes and independent FUSE mounts. Drive uses private UUID
prefixes and the patched gateway with persistent VFS cache/writeback 60 seconds.
New mount options are left at defaults. Before/after run sequentially within each
backend; the two backends may be measured concurrently.

`copy2_64k_fsync` copies one 64 KiB file with mode/timestamps and explicitly fsyncs.
`cp_batch_8_files_fsync` runs real GNU `cp --preserve=mode,timestamps` on eight
4 KiB files and fsyncs every destination before ending the timing window. Bytes,
mode and mtime are verified. Drive queues are explicitly drained and a fresh
cache-disabled gateway verifies every copy before removing only its test prefix.
Drain timings establish persistence, not natural writeback-timer duration.
These are single-run observations, subject to host/backend/scheduling variation.
Independent test volumes can have different radix shapes.

A 500 ms prototype did not reliably collect sequential WAN copies and could add
own-client CAS contention. Its reports are retained under `*-prototype` and are
excluded below. Final comparisons use the 2-second defaults and busy-candidate
reservation fix. Source files were not modified during final timing runs.

## Results at 100 ms added delay

| Backend / operation | S3 requests before → after | Seconds before → after |
| --- | ---: | ---: |
| minio / `copy2_64k_fsync` | 34 → 23 | 3.705 → 2.361 |
| minio / `cp_batch_8_files_fsync` | 178 → 175 | 15.986 → 14.881 |
| minio / `mkdir_root` | 6 → 6 | 0.482 → 0.457 |
| minio / `list_stat_repeat_4` | 12 → 12 | 1.150 → 1.142 |
| drive / `copy2_64k_fsync` | 34 → 23 | 3.810 → 2.410 |
| drive / `cp_batch_8_files_fsync` | 190 → 180 | 18.082 → 15.924 |
| drive / `mkdir_root` | 6 → 6 | 0.477 → 0.475 |
| drive / `list_stat_repeat` | 16 → 16 | 1.867 → 1.873 |

The single-copy/preserve/fsync workload improves about 36–37%, with 34 → 23 S3
requests. Its successful root publications fall 4 → 2: create remains synchronous,
while data and final attributes coalesce. GNU cp already applies attributes before
closing its descriptor, so it has less headroom: eight-file elapsed time improves
about 7% on MinIO and 12% on Drive. Request reductions are correspondingly modest.
This patch does not turn arbitrary cp syscalls into a single atomic import.

For eight-file MinIO cp, successful root commits fall 16 → 12. Eight creates
remain; four remaining commits publish the eight files' data/attributes, compared
with eight previously. Total root PUT attempts are 16 → 15 because own-client CAS
conflicts increase 0 → 3. Drive root PUT attempts fall 19 → 16, with three HTTP 412
responses in either run. The independent foreground namespace path and background
writeback still contend for the same root. Integrating create/rename/delete with
the writeback coordinator could reduce this cost further, but is not implemented
here and must not acknowledge namespace changes before their root CAS.

Both backends verified all file contents, mode and mtime. Drive's final independent
cache-disabled reader also verified the copied data and directory/link state;
queues drained with zero upload errors. The drain is explicit and does not measure
the natural 60-second timer. No mounted production volume was modified.

## Independent-client contention (MinIO)

These directory mutations retain their existing synchronous path. The extra copy
workload changes the namespace before these cases; counts/timings can vary with
radix shape and scheduling. The batching patch is not a directory-contention fix.

| Scenario | S3 requests before → after | Root 412 before → after | Seconds before → after |
| --- | ---: | ---: | ---: |
| `disjoint_2` | 53 → 55 | 1 → 1 | 2.046 → 2.033 |
| `same_parent_2` | 33 → 32 | 1 → 1 | 2.020 → 1.918 |
| `same_name_2` | 24 → 23 | 1 → 1 | 1.457 → 1.363 |
| `disjoint_4` | 72 → 67 | 4 → 4 | 2.919 → 2.499 |
| `same_parent_4` | 102 → 112 | 5 → 6 | 3.626 → 4.074 |
| `same_name_4` | 51 → 54 | 3 → 3 | 1.366 → 1.474 |
| `disjoint_8` | 194 → 208 | 17 → 20 | 5.478 → 5.436 |
| `same_parent_8` | 370 → 367 | 23 → 23 | 7.859 → 8.385 |
| `same_name_8` | 118 → 119 | 7 → 7 | 1.608 → 1.545 |

All cases retained successful creates, produced exactly one same-name winner, and
matched cross-client listings and directory link counts. No universal speedup is
claimed: several directory cases regress in this sample.

## Validation and use

`cargo test --locked --all-targets -j 2`: 260 passed, 12 ignored by default.
The 12 focused writeback regressions were rerun after tuning the final defaults
and passed. Formatting and Clippy with warnings denied passed. Five ignored real
MinIO integration checks also passed (conditional PUT, sparse/COW/conflict
persistence, three-client merges/pinned readers, namespace creates/move cycles,
and snapshots through offline GC).

Regressions cover a shared root CAS for two queued files and final attributes,
fsync bypassing a five-second timer, dirty-state retention after failed root PUT,
no silent retry of a rejected revision, healthy-member isolation, disjoint rebase,
resource-pressure bypass, release of closed-job bookkeeping, and a busy candidate
not reserving another inode's fsync slot. Existing close/error/unmount tests pass.

Existing mount scripts need no new arguments to enable this behavior once the
client binary is updated. Optional controls:

```sh
simultafs mount /path/to/mount --cache-dir /private/cache \
  --writeback-delay-ms 2000 --writeback-batch-files 32 [existing S3/volume options]

# Compatibility with immediate individual close jobs:
simultafs mount /path/to/mount --cache-dir /private/cache \
  --writeback-delay-ms 0 --writeback-batch-files 1 [existing S3/volume options]
```

Sanitized timing reports and binary hashes: `/home/hkim/.local/state/simultafs/fuse-batch-20261207T064140Z/{minio,drive}-{before,after}/report.json`. Raw header logs remain private.
