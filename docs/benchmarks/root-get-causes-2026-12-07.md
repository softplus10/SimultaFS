# Root GET attribution and removal, 2026-12-07

## Measured cause

The previous common-coordinator implementation (`1cccdfd`) issued 157 S3 requests
in MinIO for GNU `cp --preserve=mode,timestamps` on eight 4 KiB files, followed by fsync on
every destination. Opt-in client attribution reproduced its 115 logical root
reads and matched the HTTP proxy's 115 root GETs:

| Origin | Root GETs |
| --- | ---: |
| FUSE getattr | 53 |
| FUSE lookup | 45 |
| FUSE open | 8 |
| Common write-transaction begin | 9 |
| Total | 115 |

The other requests were 24 immutable inode revision PUTs, nine radix page PUTs
and nine root PUTs. No read-only freshness TTL was added. A root HTTP 304 still
costs a network round trip; it saves response bytes, not request latency.
Most getattr/lookup entries are separate kernel callbacks, not repeated inode
payload downloads inside one callback. Removing their validation blindly would
hide remote commits. The actionable first target is the nine write-begin reads.

## Changes and consistency

The namespace remembers one authenticated root snapshot, updated by successful
root reads and confirmed root CAS responses. Only the common **write** coordinator
may begin optimistically from it. Ordinary reads, standalone transactions and
administrative operations continue to acquire a fresh root. The remembered root
is bounded protocol metadata and is not a read-cache TTL.

A successful root CAS validates the whole speculative base. On a definitive CAS
conflict, existing namespace validation compares the read set (including missing
keys), rebases disjoint updates and reuses immutable uploads. Changed read sets
replay the commands from a fresh root. Commit receipts and ambiguous-outcome
handling are unchanged; an uncertain outcome is not blindly replayed.

Errors computed from a cached base need additional care. Cached EEXIST/ENOENT,
permission or other precondition failures may predate the invocation. If an
optimistic batch has any such error, it guards the **entire root** before returning
results. A changed root causes a fresh replay, including failed commands, so stale
errors cannot hide remote creates or deletes. No-op batches also retain their
root guard. Fresh retries with successful writes retain ordinary read-set rebase
behavior. Metadata-update commands whose conflict baseline must be inside the
invocation always start from a fresh root instead of the cached snapshot.

Removing the initial GET also removes its incidental preparation interval for
pending close writes. When a namespace command actually flushes queued writeback,
the coordinator waits for a prepared publication or another queued command, with
a 100 ms ceiling, then gathers ready publications in FIFO order. It does not sleep
for that full interval when the publication is ready, and never acknowledges a
namespace operation before its root publication. Large/stalled preparations remain
bounded by that ceiling rather than blocking the metadata queue indefinitely.

Changed cached opens and clean-session validation now check the inode revision
and load its changed body from one fresh immutable root view. They do not fetch
a second root after detecting a change. Missing-data recovery can still acquire
a newer view if necessary, and dirty sessions retain their edits/error state.

Polling all currently pinned inode versions also uses one fresh immutable view
per poll, with bounded worker concurrency. Nine pinned inodes, including a changed
one, are validated with **one** root GET; an empty poll uses none. Frozen views
avoid introducing a 4,096-entry transaction read-set limit into large polls.
Existing open readers keep their pinned bytes. Polling remains disabled during
copy benchmarks (`--inode-poll-seconds 3600`), so polling savings are not credited
to the cp results.

## Reproduction

Set `SIMULTAFS_TRACE_REQUESTS=1` on a client to record static FUSE operation names,
root-read call sites and timing. The trace contains no paths, object keys, passwords,
OAuth values or request headers. It is disabled by default. Callback scopes are
thread-local on synchronous FUSE threads; root-read guards capture the scope before
awaiting network I/O. Background commits are attributed separately. Logical root
reads and HTTP attempts are distinct metrics if the backend retries a request.

Both benchmark scripts summarize these records per phase when present. MinIO's
`--copy-only` option stops after verifying the eight-file copy, retaining cleanup
and sanitized reporting. The full after run also exercises independent clients.

## Final comparison

Both versions use opt-in attribution, 100 ms added S3 RTT, request limit eight and
upload parallelism two. Before is `1cccdfd` plus instrumentation only; the frozen
profile binary predates all behavior changes. After uses the optimizations above.
Each backend runs before and after sequentially; the two backends can run in
parallel. There is no compilation during timing. These are single-run observations,
subject to host/backend delay and kernel callback variation. MinIO uses disposable
tmpfs volumes; its before run stops after the verified cp workload, while its after
run additionally checks independent-client contention. Drive uses isolated UUID
prefixes and a separate patched gateway with persistent cache/writeback 60 seconds.
Production services and installed clients are not modified.

| Backend / operation | S3 requests before → after | Seconds before → after |
| --- | ---: | ---: |
| minio / `mkdir_root` | 6 → 5 | 0.524 → 0.353 |
| minio / `mkdir_nested` | 8 → 7 | 0.710 → 0.582 |
| minio / `copy2_64k_fsync` | 23 → 21 | 2.504 → 2.239 |
| minio / `cp_batch_8_files_fsync` | 157 → 148 | 16.326 → 14.451 |
| drive / `mkdir_root` | 6 → 5 | 0.495 → 0.368 |
| drive / `mkdir_nested` | 8 → 7 | 0.733 → 0.594 |
| drive / `copy2_64k_fsync` | 23 → 21 | 2.638 → 2.429 |
| drive / `cp_batch_8_files_fsync` | 159 → 148 | 16.929 → 15.200 |

Eight-file cp request breakdown:

| Backend / request | Before | After |
| --- | ---: | ---: |
| minio / GET root | 115 | 106 |
| minio / PUT revision | 24 | 24 |
| minio / PUT page | 9 | 9 |
| minio / PUT root | 9 | 9 |
| drive / GET root | 117 | 106 |
| drive / PUT revision | 24 | 24 |
| drive / PUT page | 9 | 9 |
| drive / PUT root | 9 | 9 |

The Drive before run issued one extra getattr and one extra lookup compared with
MinIO: 54 + 46 + 8 + 9 = 117 root GETs, hence 159 total S3 requests. After both
backends issued 53 + 45 + 8 = 106 root GETs. Nine saved reads come directly from
the write-begin change; the other two in Drive are kernel callback variation and
are not credited as an additional structural optimization.

Both cp runs keep nine successful root publications and zero own-mount HTTP 412
responses. The write-begin GET removal preserves data/metadata coalescing rather
than trading fewer reads for extra root commits. Ordinary getattr/lookup/open
callbacks remain validated against fresh roots. Their remaining requests are
reported rather than treated as redundant: removing them needs a separate coherent
read-batching/invalidation design, or an explicitly different freshness policy.

These are S3 gateway request savings. Cached foreground Drive operations need not
issue Google API requests, so S3 GET reduction is not equivalent to Drive API cost
reduction. Both Drive runs explicitly drained queued uploads and verified bytes,
mode, mtime and namespace/link state using a new cache-disabled gateway. Queued and
in-progress uploads and errored files ended at zero. The explicit drain tests
persistence, not the natural 60-second timer. MinIO cleanup reported no errors.

## Validation

The full all-target suite passed 272 tests (13 ignored by default), including new
stale EEXIST/ENOENT, warm zero-read mutation, changed-open single-root and multi-inode
single-root-poll regressions. Six ignored real MinIO integration checks passed,
including common queues on independent clients, create/move-cycle collisions,
conditional PUT, file merges/persistence and snapshot survival through offline GC.
The full after FUSE benchmark additionally verified 1/2/4/8-client disjoint,
shared-parent and same-name creates, including cross-client listings and link
counts. Formatting and Clippy with warnings denied passed for default and sharing
feature builds. Python scripts compiled and trace phase-window aggregation was
checked. The mixed stale-error regression was strengthened to use separate parents
and rerun after benchmarking, proving the full-root error guard is necessary even
when the healthy member's read set is disjoint.

Private artifacts: `/home/hkim/.local/state/simultafs/root-causes-20261207T082924Z/{minio,drive}-{before,after}/report.json`. Reports include aggregate attribution and frozen binary hashes; credentials and raw gateway headers remain private.

The subsequent [20-second read-cache comparison](metadata-read-cache-2026-12-07.md)
uses the newly accepted bounded-staleness policy and removes the remaining warm
root GETs. New mounts now default to 20 seconds; zero selects the strict policy
measured above.
