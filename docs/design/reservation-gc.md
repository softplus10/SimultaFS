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
   the current epoch and a list of keys, sizes and SHA-256 ciphertext
   digests. The log path contains the encrypted epoch group and a fresh
   UUID. The first ready writer schedules a flush after one scheduler yield.
   At most 128 members from one epoch share a log. Include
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

R starts with `current_epoch = 1` and `closed_epoch = 0`. A new address uses
the current epoch. A root CAS can publish a batch spanning any open epochs.
Recheck the oldest dependency, including the tail of each release job, and
the newest grant against the CAS base. Resolve an uncertain previous commit
before enforcing closure.

After the reservation log PUT succeeds, the batch signals a mounted
collector before releasing the payload writers. A local monotonic clock
limits signals to one per 60 seconds. No timer issues count requests on
idle mounts. The asynchronous LIST stops at the target (default 4,000 log
objects). Already assigned addresses retain their original epoch. A mutating
orphan command can also check the count. A root CAS advances allocation
once at the target after at least 60 seconds, or after an hour regardless
of count. A used-object scan only checks time. Losing writers reread R and G.
There is no shared counter or extra request on the upload path.

R stores allocation end times for `closed_epoch + 1 .. current_epoch`
(exclusive upper bound). Each maintenance pass closes the oldest consecutive
epochs that have had at least two hours of grace, including on passes that
issue no new epoch. At most 120 timestamps are needed. A delayed pass gives
the newly retired epoch its own full grace period. A v14 root with a previous
open epoch uses the current epoch's start time for that retirement. Dry runs
do not advance either boundary.
An exclusive offline sweep closes all prior epochs before removing their logs.

A writer that wins first is reflected in the root GC must read.
If GC wins first, the old ETag fails. Every attempt, including a rebase, checks
the epoch of each proposed first publication against its CAS base. Discard
expired preparations and reserve fresh IDs for replacement uploads. An
already published positive reference can still be shared through the normal RC rules.

For example, a file session has staged packs from epochs 7 and 8 when R
advances to 9 and closes 7. After a definitive refusal, the session removes
the staged pieces from 7, retains the pack from 8 and seals the uncovered
ranges from the local spool under new addresses in 9. The commit rebuilds
dependent metadata and validates every grant again. This also works if an
orphan sweep already removed the old pack. The session never uses a generic
`ESTALE` or a lost CAS reply as proof of expiry.

This closes a race even when every PUT completes on time. A writer can upload,
pause, then try to publish after GC. A separate limitation remains by design.
An in-flight object PUT can arrive after GC confirmed absence and removed its log.
That object can leak until an independent inventory sweep. No additional protocol
for late PUTs is proposed. On a writeback gateway the ordering guarantee applies
only where PUT success is acknowledged. Remote durability requires separate
ordering of log, members and root.

## Publication and compaction

The namespace register R names the delta head, GC floor, active scan and
current and closed epochs. A separate register G names both RC trees and the pending deletion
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
empty OCC row blocks sharing until physical deletion. The [encrypted local WAL](../encrypted-writeback.md)
binds its pending payloads at remote flush.

## Epoch-qualified addresses

Derive separate name-encryption and nonce keys from the master-protected
namespace secret with HKDF-SHA256 and the filesystem ID. Encode a kind byte,
big-endian u64 epoch and 16-byte ID. The first 12 bytes of the keyed HMAC-SHA256
of that input form the deterministic nonce. AES-256-GCM-SIV authenticates the
input with AAD `SimultaFS/name/v1`. Encode nonce and ciphertext as lowercase
hex, splitting off the first two pairs as directories. Decoding verifies
the canonical spelling and path type. A nonce collision alone cannot alias two
addresses because the entire authenticated message must decode to one tuple.
The backend can distinguish the [prefixes](../atomic-namespace.md), group logs
from one epoch and observe sizes and access patterns.

Normal pack IDs fit existing 16-byte extents by using a u32 epoch and 96
random bits. Epoch exhaustion stops advancement. Zero is reserved for WAL
logical bindings. Namespace and GC records carry their epoch separately.
Direct pack record AAD uses its physical name. WAL data uses a stable logical
key and every spill attempt can choose a new physical address.

A reservation proves intent only. Two writers can reserve the same address,
but only a successful create-only PUT can grant first publication. Never
adopt a conflicting object, even on byte equality. Retry log and control
collisions with fresh IDs. Other collisions can fail preparation. The
successful history creation identifies an attempted root CAS in its receipt
window. After closure no new first publication is legal in that epoch.
Repeating a stale DELETE cannot touch the same UUID in another epoch.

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
loads touched key ranges from both. A snapshot drop also scans all pinned
entries. A first zero with surviving pins moves from the live tree to the
snapshot-only tree. A final drop removes it. Both path copies form one
proposal, so a reader never observes half a move.

G publishes both RC references, applied generation, scan ID and pending
queue with one CAS. The proposal depends on the G revision read before
rechecking the R scan. Even an idle scan changes that revision before closing
R. This prevents a stalled installer from publishing after orphan GC resumes.
A restart seeing the same installed scan closes R without replaying drops.
A zero row without pins leaves the index in this CAS. Closed objects go
to the queue by exact physical key. A WAL binding goes to the queue as a
logical key for a checked namespace CAS. Open physical objects, including
replaced RC pages and the scan record, still have their original reservation
logs because orphan GC ignores open cohorts. They remain create-only until
orphan collection can delete them after closure. This also prevents a
delayed DELETE from targeting a reused address within the same epoch. Shared pages stay reachable. G itself is
overwritten in place. Successful DELETEs can be repeated. Only acknowledgment
of the same queue advances cleaned and clears pending. Reservation logs
cover abandoned preparations and interrupted cleanup of queue pages.

Restore copies records from retired packs under new identities. A stale view
can return `ESTALE` after collection. The floor protects snapshot registration
and publication, without promising indefinite reader lifetime.

## Orphan GC and RC pages

Capture R after epoch closure. Defer under a scan or pending queue. List
reservations and authenticate the epoch group before reading any log. Before
deletion verify that closure has not moved backwards and the GC revision is unchanged.
Ordinary commits can advance the namespace ETag. The epoch fence prevents
new first publications of expired keys. Later sharing requires an existing
positive source that was already protected at capture. An active scan or
a changed GC revision invalidates the plan.
A size or digest mismatch keeps that key and its log for investigation.
Other members can proceed. Authentication and transport errors abort the pass.

- For ordinary objects, consult the checkpoint plus winning delta suffix. Hand
  off **both positive and zero** entries to used-object GC. Only an untracked,
  owned key can be an orphan. A missing delta or unreadable tree aborts deletion.
- For control records, mark the required delta suffix and release jobs.
  Snapshots retain namespace trees only. RC pages never count themselves.
  Before uploading an RC page, the writer reserves its physical key,
  ciphertext length and digest together with its partition and first key.
  It obtains the latter two from the completed local page. Only an empty
  live root can lack a first key.
- Each authenticated branch lists ordered, disjoint inclusive child bounds,
  heights, partitions and addresses. A reachable immutable page lies on the
  search path for its own first key, including after a root collapse.
  Replacement pages get fresh addresses. Orphan GC always marks both roots,
  then visits the union of ranges covering logged first keys in their
  respective partitions and candidate or changed identities in both trees.
  It compares physical keys at every visited height. Multiple keys share
  ancestor reads. A v1 RC reservation triggers a full walk. Ordinary v1
  members do not require this fallback.
- Before deleting an unmarked RC candidate, verify its length and digest,
  authenticate its ciphertext under the reserved name, then compare its
  actual partition and first key to the log. A disagreement aborts deletion.
  A missing required child or invalid child summary aborts the pass.
  A dense set of candidates can still visit the entire index. Snapshot
  drops during used-object GC still scan the snapshot-only tree.
- A reachable control page or delta transfers to the published retirement
  protocol. Its log can go away. Unpublished pages from a failed compaction
  remain unmarked candidates. Queue pages written in the open epoch keep
  their logs and are eligible after closure and queue acknowledgment.
- Delete owned orphans and confirm absence, including members never uploaded.
  After a partial failure keep the log and retry idempotently. Delete the log
  only when **every** member is confirmed absent or durably handed off. Finish
  paginated listing before deleting logs to avoid skipping keys.

## Request budget

For `B` actual upload batches, add `B` log PUTs and eventually `B` log DELETEs.
Each batch adds one ordered PUT before its payloads. The normal scan lists
the opaque prefix for `G.cleaned_epoch + 1` and reads only that cohort. All
members of a reservation must belong to the same epoch as its log. This
keeps conflicting claims about one physical key together. Finish all LIST
pages and verify collisions before issuing any DELETE. A successful handoff,
an empty epoch or a recorded deferral can advance G by CAS.

If bytes disagree with a reservation, keep those bytes and their original
authenticated log. Retry after five minutes and double the delay on each
subsequent mismatch, up to one day. If a reservation exceeds the remaining
member budget, discard the partial inventory before ownership checks or
deletion. Save the count observed through the first overflowing log. Skip
that epoch until the budget covers this lower bound.

One G CAS publishes the contiguous watermark and the sorted
`deferred_epochs` list, including the retry condition for each entry.
The list survives a restart. A successful retry removes its entry,
including when a prior attempt deleted the last log but lost the CAS. G
indexes up to 4,096 exceptional epochs. On overflow the CLI warns and the
remaining logs stay discoverable by LIST without a persisted delay.

Once caught up, discovery lists reservation names at or below the watermark,
prioritizing late logs before eligible deferred epochs. Background GC also runs
discovery every sixteenth processed epoch during catch-up. Out-of-order
rechecks never move the contiguous watermark forward. The used-object
collector can delete closed dead members before the orphan sweep. Absence
is safe to process. An active scan or pending deletion queue defers the sweep.

At 1,000 names per LIST page the default target takes at most four full
pages per count probe. No reservation GET is needed to count. A subsequent
sweep of 4,000 logs takes four full LIST pages and 4,000 reservation GETs,
plus candidate checks, ownership reads and deletes. At 128 members per log
this is 512,000 members. Allow headroom for overshoot within the hard
member budget (default 1,000,000 on new volumes).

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

Run `scripts/check-gc-tla.sh` for the seven bounded models and negative controls.
