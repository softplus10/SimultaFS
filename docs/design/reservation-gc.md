# Batch reservations and generation-based garbage collection

This design is implemented in the [atomic namespace](../atomic-namespace.md)
on the reservation GC branch. See [operations](../online-gc.md) and
[the checked models](../../formal/gc/RUST-MAPPING.md).

Two jobs can run at different intervals. Orphan GC finds abandoned uploads from
reservation logs. Used-object GC retires objects that were published and later
lost their last reference. Both read the same authenticated publication history.
Neither job can infer ownership from age or a successful PUT alone.

## One reservation immediately before each upload batch

1. Finalize the batch of new immutable objects and allocate their physical names.
   PUT **one** independent, create-only, authenticated and encrypted log containing
   an upload deadline (the epoch, in Unix seconds) and a list of keys, sizes
   and SHA-256 ciphertext digests. A fresh UUID names the log. The first
   ready writer schedules a flush after one scheduler yield. At most 128
   members share one log. The default window is one hour. Include
   packs, external revisions, COW pages, RC deltas and GC tree pages as applicable.
   Embedded revisions have no separate physical key. Both mutable registers and the
   reservation itself need no reservation.
2. Wait for the log PUT to succeed before starting **any** member PUT. On an
   unresolved result, stop the batch. Upload members in parallel within existing
   resource limits. An additional batch gets a new log. A pack flush or external
   preupload can precede the final COW batch. The number of batches need not
   equal the number of root commits or the number of in-flight requests.
3. Require successful uploads for all new dependencies before publishing the
   namespace tree and its exact delta by one root CAS. A batch can have a mix of
   committed, abandoned and never-uploaded members. A commit receipt for one
   member cannot release the entire log.

Use a monotonically increasing closed-through epoch in the root. After the upload
deadline, orphan GC closes the epoch by root CAS **before** deciding what was
abandoned. A writer that wins first is reflected in the root GC must read.
If GC wins first, the old ETag fails. Every attempt, including a rebase, checks
the epoch of each proposed first publication against its CAS base. Discard
expired preparations and reserve fresh IDs for replacement uploads. Resolve an
uncertain earlier commit before retrying. An already published positive reference
can still be shared through the normal RC rules.

This closes a race even when every PUT completes on time. A writer can upload,
pause, then try to publish after GC. A separate limitation remains by design.
An in-flight object PUT can arrive after GC confirmed absence and removed its log.
That object can leak until an independent inventory sweep. No additional protocol
for late PUTs is proposed. On a writeback gateway the ordering guarantee applies
only where PUT success is acknowledged. Remote durability requires separate
ordering of log, members and root.

## Publication and compaction

The namespace register R names the delta head, GC floor, active scan and
closed epoch. A separate register G names both RC trees and the pending deletion
queue. Its generations satisfy `cleaned <= applied <= floor <= current`. Each winning delta identifies its root
generation and predecessor. Two contenders for the same generation can produce
different objects. Follow only the chain selected by the root. Account for every
content generation. Maintenance CAS updates have a separate control revision. Reject
missing history, invalid authentication, overflows and inconsistent checkpoints.

Count live references to packs and logical inodes, and track the physical
lifetimes of namespace pages and external revisions. A live inode can change
physical revisions many times. A hard link adds an inode reference without
duplicating its pack edges. Shared packs must retain all contributing owners.
Diff the final old and new trees, excluding abandoned preparations.

| Effective state at the CAS base | Allowed operation |
| --- | --- |
| Absent (`null`) | First publication of a freshly created identity with a valid creation record |
| Positive | Add or drop references, with no underflow |
| Zero | Retain until eligible for deletion. Never increment or create again under this identity |

Effective state includes the RC checkpoint **and all subsequent winning deltas**.
Aggregate changes within a root commit. Replay commits in generation order so
that a decrement to zero followed by an increment cannot cancel across commits.
Enforce the rule when publishing. Discovering resurrection during compaction is
too late. A writer may prove an existing positive edge from the validated live
tree. A stale handle, an upload receipt or a missing RC entry cannot prove birth.
A shared pack gets one birth. The pack writer groups records for one inode.
Its first publication consumes the upload receipt. Another inode can share
the pack only on evidence of a live owner. On removal of the last owner, an
empty OCC row blocks sharing until physical deletion. The encrypted local WAL uses [durable reservations](../encrypted-writeback.md)
for its replayable packs and external revisions. These keys cannot be
safely renewed once a timed collector has selected them for deletion.

Allocate fresh IDs without recycling. Create-only PUT detects a key that still
exists. Once deleted, the key no longer records its past. Non-reuse of random
identities is an assumption. Orphan GC compares size and ciphertext digest
before deleting untracked members. A failed create-only PUT must never authorize
deletion of another owner's bytes. Log and GC record collisions allocate new IDs.
Page and revision conflicts fail preparation. A failed pack upload invalidates
its pieces. An explicit retry prepares a new ID and reseals records because
the physical key is part of the authenticated data.

## Used-object GC and snapshots

A snapshot records its source tree and generation. Every publication attempt
requires `source_generation >= floor`, including rebases. Previously registered
snapshots below the floor remain valid. The collector saves an immutable scan,
then raises the floor to the captured generation and links that scan by R CAS.
Writers continue to append deltas. Replay starts after G.applied and stops at
the first retained generation. The floor can therefore be ahead of applied.
This conservative choice also fences older in-flight writers on an idle
collection. An unexpired transition blocks all later ones.
The oldest unconsumed delta can have a dangling predecessor. Never fetch it.

One contiguous lifetime runs from first publication `b` to first zero `d`.
While live RC is positive, snapshot RC stays zero. At death the collector
sorts catalog source generations together with sources of drops still in the
retained suffix. Two binary searches give the number of IDs in `[b,d)`.
A snapshot at birth counts, one at death does not. If two IDs pin generation
8 of a pack live from 5 through 9, its snapshot RC becomes two. Each drop in a
subsequent expired prefix subtracts one. Live edge multiplicity does not
multiply the number of snapshots. A delayed release records the generation
that removed the edge. The last logical loss across owners determines death.

Live entries and snapshot-only entries occupy separate trees. The fold
loads touched hash paths from both. A snapshot drop also scans all pinned
entries. A first zero with surviving pins moves from the live tree to the
snapshot-only tree. A final drop removes it. Both path copies form one
proposal, so a reader never observes half a move.

G publishes both RC references, applied generation, scan ID and pending
queue with one CAS. The proposal depends on the G revision read before
rechecking the R scan. Even an idle scan changes that revision before closing
R. This prevents a stalled installer from publishing after orphan GC resumes.
A restart seeing the same installed scan closes R without replaying drops.
A zero row without pins hands off to the queue in this CAS. It names exact
physical keys for dead packs, metadata, consumed deltas, completed jobs,
the scan and replaced RC pages. Shared pages stay reachable. G itself is
overwritten in place. Successful DELETEs can be repeated. Only acknowledgment
of the same queue advances cleaned and clears pending. Reservation logs
cover abandoned preparations and interrupted cleanup of queue pages.

Restore copies records from retired packs under new identities. A stale view
can return `ESTALE` after collection. The floor protects snapshot registration
and publication, without promising indefinite reader lifetime.

## Orphan GC and RC pages

Finish listing first, close expired epochs, then read a consistent root.
Defer under a scan or pending queue. Before deletion, verify that the
closed epoch still covers the candidates and the GC revision is unchanged.
Ordinary commits can advance the namespace ETag. The epoch fence prevents
new first publications of expired keys. Later sharing requires an existing
positive source that was already protected at capture. An active scan or
a changed GC revision invalidates the plan.
A size or digest mismatch keeps that key and its log for investigation.
Other members can proceed. Authentication and transport errors abort the pass.

- For ordinary objects, consult the checkpoint plus winning delta suffix. Hand
  off **both positive and zero** entries to used-object GC. Only an untracked,
  owned key can be an orphan. A missing delta or unreadable tree aborts deletion.
- For GC metadata, traverse both published RC trees once per orphan pass
  and mark the required delta suffix and release jobs. Snapshots retain
  namespace trees only. RC pages never count themselves. The RC tree
  routes on successive SHA-256 nibbles of tagged identities. Branches have
  up to 16 children and leaves hold up to 128 entries. Ordinary compaction
  reads touched paths and rewrites only changed pages. A drop scans only
  the snapshot-only partition in addition to the paths needed by the delta.
  Orphan marking fetches up to eight pages concurrently and retains counts
  only for candidates and rows needed to replay the suffix. It retains the
  page names for reachability. Exclusive rebuilds still use a full census.
- Retain the log for a marked GC page or delta until it is superseded and
  deleted, unless a separate durable retirement record takes responsibility.
  Dropping the last log while a control page is live would lose its future
  cleanup candidate. Unpublished pages from a failed compaction are ordinary
  unmarked candidates.
- Delete owned orphans and confirm absence, including members never uploaded.
  After a partial failure keep the log and retry idempotently. Delete the log
  only when **every** member is confirmed absent or durably handed off. Finish
  paginated listing before deleting logs to avoid skipping keys.

## Request budget

For `B` actual upload batches, add `B` log PUTs and eventually `B` log DELETEs.
Each batch adds one ordered PUT before its payloads. A full scan of `N` pending
logs needs `N` GETs and about `ceil(N / 1000)` LISTs with full pages (at least
one LIST). Decoding work scales with the total number of member keys. This
excludes delta and tree I/O, object checks, deletion and retries.

At a steady rate of `r` batches per second, upload window `D` seconds and scan
period `T` seconds, expect roughly `r × (D + T)` pending logs just before GC,
plus any backlog. Only `r × T` newly expire per pass.
At one batch per second, a one-hour deadline and ten-minute GC period, a
steady-state scan sees about 4,200 logs (five full-or-partial LISTs and 4,200
GETs) if each expires and clears on its first eligible pass. Only 600 are newly
eligible. A future epoch prefix could avoid reading open batches. Today the
collector authenticates all listed reservations. Long-lived
control pages and failed cleanup add to the backlog.

With the default 300-second schedule and the same write rate, that estimate
is 3,900 GETs and four LISTs per scan. The default 100,000-member budget
applies to **all** scanned members, including open reservations. Even without
a backlog, 26 new members per second over 3,900 seconds exceeds this budget.
Increase the limit for busy volumes. A scan that exceeds the limit fails
closed and will need sufficient budget on a subsequent run.

### Local MinIO measurements

These reservation-only measurements used the prior v14 draft on an isolated
loopback MinIO server backed by tmpfs, using the
debug build, a two-thread Tokio runtime, eight requests in flight at most
and writer parallelism two. Format each volume first, count physical objects
before and after the workload, then run `collect_orphans(false)` three times
before any deadline expires. The added logs and ciphertext bytes exclude
formatting. The scans include formatting logs.

| Writes | Added logs | Added log bytes | GETs per scan | Scan time range |
| --- | ---: | ---: | ---: | ---: |
| 300 files of 4 KiB in five atomic imports plus two directory creates | 43 | 36,891 | 44 | 146–198 ms |
| 300 empty files created in separate commits | 821 | 194,721 | 823 | 2.72–4.98 s |

Each scan needed one LIST. The atomic case used groups of 64, 64, 64, 64
and 44 files. A private import writer stages the encrypted packs, reserves
them together and dispatches PUTs within the writer limit. This reduced
additional logs from 336 to 43 in this run. The workload published 300
packs, 35 pages or spills, seven deltas and seven root changes. The 43
additional PUTs add about 12% to those 349 writes. The scheduler can group
other ready uploads differently across runs. Serial commits offer fewer
opportunities to batch. These local timings exclude remote network latency,
the work to authenticate expired candidates and index traversal.

Run `scripts/check-gc-tla.sh` for the five bounded models and negative controls.
