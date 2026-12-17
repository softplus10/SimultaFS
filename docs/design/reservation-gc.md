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
   Embedded revisions have no separate physical key. The mutable root and the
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

The root names the delta head, RC Tree, Expiration Tree, their common applied
generation, GC floor and closed epoch. Each winning delta identifies its root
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
empty OCC row blocks sharing until physical deletion. An encrypted local WAL
retains the original epoch when replaying previously prepared uploads.

Allocate fresh IDs without recycling. Create-only PUT detects a key that still
exists. Once deleted, the key no longer records its past. Non-reuse of random
identities is an assumption. Orphan GC compares size and ciphertext digest
before deleting untracked members. A failed create-only PUT must never authorize
deletion of another owner's bytes. Log and GC record collisions allocate new IDs.
Page and revision conflicts fail preparation. A failed pack upload invalidates
its pieces. An explicit retry prepares a new ID and reseals records because
the physical key is part of the authenticated data.

## Used-object GC and snapshots

Record the first live generation `b` and first zero generation `d`. The
Expiration Tree indexes retired identities by `d`. Under the no-resurrection
rule each lifetime is one interval `[b, d)`. Save the captured tree **and its
original generation** in each snapshot entry. At every catalog CAS, including
rebase, require `source_generation >= gc_floor`. Recapture or reject a stale
capture. Never relabel the old tree with the newer catalog commit generation.

Capture a generation, rotate the delta head and raise the floor in one CAS.
The scan checkpoint fixes the tree, catalog and delta prefix. A second CAS
installs the indexes and durable deletion work against that scan. It preserves
later content commits. Only after installation can GC delete an object.

- Its count is zero and `d <= gc_floor`. A new snapshot exactly at `d` cannot see it.
- No registered or retention-protected snapshot has a source generation in
  `[b, d)`. Existing snapshots below the floor remain valid.
- Its retirement falls within the expired generation prefix. Its deletion
  manifest remains registered until acknowledged.

For example, a snapshot of generation 8 saved in generation 12 protects a pack
live in generations 5 through 9, even with floor 10. A new request to save that
same generation 8 after floor 10 must fail or recapture.

Restore copies records from retired packs under new identities. A stale view
can return `ESTALE` after collection. The floor protects snapshot registration
and publication, without promising indefinite reader lifetime.

## Orphan GC and the GC trees themselves

Finish listing first, close expired epochs, then read a consistent root.
Defer if a scan or deletion manifest is active. Verify the root ETag again
before issuing deletes. Any new reference to an expired identity requires a
surviving positive source. Process each closed batch member independently.

- For ordinary objects, consult the checkpoint plus winning delta suffix. Hand
  off **both positive and zero** entries to used-object GC. Only an untracked,
  owned key can be an orphan. A missing delta or unreadable tree aborts deletion.
- For GC metadata, traverse the published RC and Expiration Trees once per
  pass, deduplicate shared COW pages, and mark the required delta suffix. Include
  any pinned older checkpoints. Snapshots retain namespace trees only. This
  avoids counting the RC Tree's own pages inside itself. The walk scales with
  reachable GC pages and outstanding deltas. RC leaves contain up to 128
  entries, expiration leaves up to 256, and branches up to 256 references.
  At one million RC entries, a cold walk reads 7,813 RC leaves plus 32
  branches, excluding expiration and suffix reads. Both trees are rebuilt
  in full during compaction. These are real scaling limits.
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

Measured on an isolated loopback MinIO server backed by tmpfs, using the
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

Run `scripts/check-gc-tla.sh` for the two bounded models and negative controls.
