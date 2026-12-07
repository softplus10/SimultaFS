# Common mount mutation batches, 2026-12-07

Mounted create/mkdir, unlink/rmdir, rename, hard link, symlink, metadata updates
and file-index/data publication now use one mount-local commit coordinator.
Existing `cp` and file-manager operations take this path without a new command or
format migration. Standalone/offline administration keeps its existing transaction
path. This does not make offline GC safe alongside mounted writers.

## Publication and concurrency

The coordinator drains up to 32 ready commands, applies them in FIFO order in a
single pinned namespace transaction and publishes the final write set with one
root-pointer CAS. Namespace calls reply only after CAS success or receipt-confirmed
publication; queued/staged changes are not acknowledged as durable or exposed to
independent clients. Metadata arrivals ask the writeback worker to prepare already
queued close writes. Prepared file publications may join while the initial root
GET is in flight. Later metadata arrivals wait for the next transaction so their
read baselines remain inside their invocation intervals.

Each operation has a staging savepoint. Failure rolls back that operation's reads,
writes and accounting before unrelated operations continue. Root read-set conflicts
replay the commands from a fresh root, retaining attribute-update baselines across
retries. File publications retain their expected inode revision; stale revisions
return to the existing per-file byte/attribute merge and ABA checks. Successful
file replies include later changes to the same inode within the batch, preserving
link counts and final attributes. No read-only freshness TTL was added.

File publications upload their immutable revisions before joining the queue; a
stalled revision PUT delays only its own file, never unrelated commands in the
lane. A known rejected immutable revision fails its owning commands without silently
retrying those commands. Other commands are replayed in a new transaction. Root
or page errors with an unresolved outcome fail the batch closed; dirty file state
remains retained by writeback. The namespace layer still resolves ambiguous root
outcomes using exact bytes/commit receipts before acknowledging success.

One coordinator serializes this mount's root publication, removing foreground
versus background root-CAS races. Independent mounts still race by CAS and validate
their read sets. Directory move-cycle checks run inside the transaction on every
replay. Frozen snapshot and transaction views bypass the live queue and preserve
their existing write restrictions.

The queue admits at most 256 pending commands (further callers wait for space), with at most 32 active commands.
Namespace staging retains its 4,096-read / 1,024-write / 32 MiB bounds. A combined
batch that exhausts staging/resources commits its valid prefix and defers the tail
in FIFO order; a single oversized operation still fails. Savepoints temporarily
copy bounded staged ciphertext, outside the managed file-working-memory budget.
Data packs still use bounded streaming uploads: a multi-gigabyte copy is not held
entirely in RAM until a final flush. Shutdown drains writeback before stopping the
publication worker; fsyncdir drains writeback and passes a common-queue barrier.

Sequential syscalls depend on prior replies. Consequently, eight sequential file
creates cannot all be gathered into one root CAS while retaining synchronous
visibility. A pending file's completed data can join the next create, and
concurrent namespace requests can share a batch. The batch is the atomic unit,
not an entire arbitrary recursive copy.

## Validation and measurement

The comparison uses the previous `c194fe3` client and the new coordinator with
unchanged default writeback settings, 100 ms added S3 round-trip delay, request
limit 8 and upload parallelism 2. `cp_batch_8_files_fsync` invokes real GNU
`cp --preserve=mode,timestamps` on eight 4 KiB files and fsyncs every destination.
`copy2_64k_fsync` copies/preserves/fsyncs one 64 KiB file. Contents, mode and mtime
are verified. MinIO uses disposable tmpfs storage. Drive uses isolated UUID
prefixes and a separate patched rclone gateway with 60-second persistent writeback;
its uploads are explicitly drained and checked through a new cache-disabled reader.
Production volumes and installed clients are not modified. Timings are single-run
observations and depend on scheduling, backend delay and radix shape.

## Results

| Backend / operation | S3 requests before → after | Seconds before → after |
| --- | ---: | ---: |
| minio / `copy2_64k_fsync` | 23 → 23 | 2.340 → 2.391 |
| minio / `cp_batch_8_files_fsync` | 175 → 157 | 14.855 → 15.274 |
| minio / `mkdir_root` | 6 → 6 | 0.457 → 0.486 |
| drive / `copy2_64k_fsync` | 23 → 23 | 2.382 → 2.456 |
| drive / `cp_batch_8_files_fsync` | 178 → 157 | 15.508 → 15.625 |
| drive / `mkdir_root` | 6 → 6 | 0.472 → 0.475 |

For eight-file cp, MinIO root PUT attempts fall 15 → 9 (successful publications
12 → 9), and Drive attempts fall 16 → 9 (successful publications 13 → 9, derived
from PUT attempts minus HTTP 412). Both runs remove three own-mount CAS conflicts.
Each updated run publishes eight creates and one remaining data flush, with earlier
files joining the next create. Page PUTs fall to nine. Inode revision PUTs remain
24: batching publication does not eliminate required distinct inode/parent values.

Total S3 requests fall about 10% on MinIO and 12% on Drive. End-to-end elapsed time
does **not** improve in these samples: MinIO regresses about 3%, and Drive is nearly
unchanged (+0.8%). Batching serializes publication dependencies that previously
partly overlapped. Root GETs still dominate (115/157 requests, about 73%; before:
121 MinIO / 122 Drive). These measurements establish lower request volume and
own-mount contention, not a throughput speedup. Reducing read amplification remains
separate work and must preserve current cross-client freshness guarantees.

The single copy remains two publications and 23 requests; its slight timing change
is within this sample's backend/scheduling variation. A lone synchronous namespace
operation also has no other request to gather.

## Independent-client contention (MinIO)

All scenarios preserve cross-client listings, directory link counts, successful
independent creates and a single same-name winner. Different random trees and
scheduling affect contention, so these one-round results are not universal gains.
The coordinator only serializes writers inside one mount.

| Scenario | Requests before → after | Root 412 before → after | Seconds before → after |
| --- | ---: | ---: | ---: |
| `disjoint_2` | 53 → 52 | 1 → 1 | 1.923 → 1.927 |
| `same_parent_2` | 33 → 33 | 1 → 1 | 2.021 → 2.031 |
| `same_name_2` | 24 → 25 | 1 → 1 | 1.468 → 1.584 |
| `disjoint_4` | 73 → 66 | 4 → 4 | 2.749 → 2.632 |
| `same_parent_4` | 110 → 113 | 6 → 6 | 4.403 → 4.082 |
| `same_name_4` | 56 → 57 | 3 → 3 | 1.479 → 1.593 |
| `disjoint_8` | 208 → 198 | 16 → 17 | 4.763 → 5.279 |
| `same_parent_8` | 400 → 418 | 27 → 28 | 9.293 → 8.297 |
| `same_name_8` | 120 → 124 | 7 → 7 | 1.524 → 1.645 |

## Correctness checks

- `cargo test --locked --all-targets -j 2`: 268 passed, 13 ignored by default.
- Eight focused common-coordinator tests passed again after Clippy cleanup.
- `cargo clippy --locked --all-targets -j 2 -- -D warnings` and formatting passed.
- Six ignored integration checks passed against fresh real MinIO: conditional
  PUT, sparse/COW/conflict persistence, three-client merge/pinned-reader behavior,
  namespace creates/move cycles, snapshot preservation through offline GC, and
  the same independent-client/move-cycle scenario with both common queues enabled.
- FUSE comparisons verified bytes/mode/mtime. Drive queues drained without upload
  errors, then a fresh cache-disabled gateway verified persisted file content and
  directory/link state. MinIO cleanup reported no errors. Draining explicitly
  verifies persistence; it does not measure the natural 60-second timer.

Focused regressions cover mixed create/rename/link/unlink publication with a failed
cycle move, no success or independent visibility before root publication, whole
batch failure on a rejected root PUT, shared-parent creates across independent
queues, data plus create/link in one CAS with final inode revisions returned,
rejected-member isolation and retained dirty errors, read-only snapshot isolation,
and shutdown draining/rejecting new requests.

Private reproducibility artifacts: `/home/hkim/.local/state/simultafs/common-commits-20261207T080811Z/{minio,drive}-{before,after}/report.json`. Reports contain sanitized aggregate counts and binary hashes; OAuth/header logs remain private.
