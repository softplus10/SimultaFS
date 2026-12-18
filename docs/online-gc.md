# Online garbage collection

The current protocol requires header v17 and namespace v14. Volumes on
earlier headers require a fresh format. For an existing v17 volume with
radix RC pages, see [checkpoint conversion](#upgrading-an-existing-radix-checkpoint).
Upgrade all clients and collectors before the first write. Namespace envelopes
and tree pages stay at v14. A write of R upgrades its inner record from v14
to v15. G retains v1 or v2 until it records deferred epochs in v4.
Readers also accept the previous draft's v3 mismatch list.
A nondefault rotation target uses protected configuration v18 inside header
v17. Older clients reject these new frames. Inode v16, file-index v5 and
snapshot catalog v4 are unchanged.

## Running the two collectors

Use the same S3 endpoint, credentials and prefix as the mount. Both commands
report by default. Add `--delete` to authorize mutation and physical collection.

```sh
simultafs gc --prefix test/ --password-file /private/password --online
simultafs gc --prefix test/ --password-file /private/password --orphans
```

- `--online` compacts expired deltas into two reference count (RC) trees.
  It also processes deferred unlinks and pack releases. This path needs no
  physical LIST.
- `--orphans` lists only `namespace/reservations/`. It can run separately from
  compaction. It defers while a used-object scan or its manifest is active.
  The CLI checks one nonempty closed epoch per call, oldest outstanding first.
  It probes up to eight consecutive prefixes to cross empty epochs. Rerun
  with `--delete` while additional epochs remain. Reports do not advance
  progress. G records deferred epochs alongside the watermark so the next
  batch can proceed. The CLI shows the retry time or required budget.
  A mismatch preserves the affected object and its authenticated log.
  The first retry is due after five minutes. Subsequent mismatches double
  the delay up to 24 hours. Discovery can still LIST names for late logs
  but skips the deferred cohort's log bodies and RC checks until due.

Mounts poll every 300 seconds by default with up to 10% jitter capped at
30 seconds. They run used-object GC first, followed by orphan GC on success.
Only committed remote state participates. A shared last-collection timestamp
suppresses redundant polls. Each burst processes up to eight regular orphan
batches. A remaining backlog schedules an orphan-only burst after 500 ms,
keeping the next regular GC deadline. Orphan cleanup can lag behind dead
object deletion. A later pass accepts an absent member and releases the log
once all its members have been accounted for.

Use `format --gc-interval-seconds N --gc-retention-seconds N --gc-max-objects N
--gc-target-objects N` to set the encrypted policy. Zero interval disables
both automatic collection and epoch probes. Default retention is 24 hours.
Inspect policy with `inspect --verify`. To change policy stop all mounts and
collectors, run `set-gc-policy --offline` with the selected `--interval-seconds`,
`--retention-seconds`, `--max-objects` or `--target-objects`, and remount.

A successful reservation batch signals the mounted collector to check the
current prefix using LIST, at most once per 60 seconds per mount. The
uploader continues immediately. Without new reservations there is no
count timer. Regular GC still handles time-based rotation and closure.
Allocation rotates near 4,000 log objects by default or
when an hour has elapsed, whichever is observed first. Manual
`gc --orphans --delete` can perform the same check. Used-object GC checks
only the clock. Delayed maintenance advances at most one epoch per check.
New IDs use `current_epoch`. Old uploads can still publish for two hours
after their epoch stops allocating. Closure is independent of later rotations.
A commit can span any epochs in `(closed_epoch, current_epoch]`. WAL
publication reserves at flush.

The target counts **logs**. One log holds up to 128 members. Concurrent
writers, delayed checks and late uploads can exceed the target. If a
closed epoch exceeds the reservation member limit (`--gc-max-objects`),
the collector discards its partial inventory and preserves all members
and logs. With `--delete` it records the minimum observed member count,
advances the watermark and leaves later epochs eligible for collection.
Raise the budget with `set-gc-policy --offline --max-objects N` to retry.
The reported count is a lower bound. A retry may reveal more members.
Authentication errors and independent history and RC limits still stop a scan.

The object budget is a positive `u64`. Each collector checks that its host
can represent the configured budget before scanning. A higher budget permits
more work and can increase memory and temporary disk requirements.
New volumes default to 1,000,000 objects. Existing volumes keep their stored
policy. It bounds RC pages, distinct delta keys, history, manifests and
reservation scans separately. Additional reads for insertions and neighbor
merges use the remaining RC page budget across both trees. A leaf holds up
to 128 rows. A snapshot drop scans the snapshot-only tree plus the paths
affected by new deltas. When there are closed reservations, orphan GC probes
both roots and the ranges covering candidates, winning deltas and reserved
RC pages with up to eight reads in flight. It retains
candidate and delta rows plus visited page keys. A legacy RC reservation
without a location requires a complete walk of both trees.
Memory use also depends on leaf occupancy and key lengths. With a long
retention window, size the budget for the unconsumed history as well as the RC tree. The online report
counts snapshot-protected packs encountered in the loaded pages for that
pass. Use offline inspection for a full inventory.

## Online batch budgets

`gc --online` plans one batch. Add `--delete` to apply it. A single batch
prints its status and can exit successfully with work remaining. For cron
or a manual drain, run

```sh
simultafs gc --prefix test/ --password-file /private/password --online --delete --until-complete
```

The CLI accepts `--batch-generations`, `--batch-deletes` and `--batch-seconds`.
Defaults are 1,024 expired generations, 16,384 deletion keys and 300 seconds.
The library's `GcBatch` also sets a 32 MiB encoded history window and 64
release pages. These are local scheduling choices. The encrypted
`--gc-max-objects` policy remains a hard validation limit for online GC.
Invalid data, failed IO and hard-limit violations still fail collection.

- `Complete` means this scan requested no follow-up. Retention still applies.
- `MoreWork` requests another batch. Mounts wait 250–499 ms and skip the
  regular poll delay. The drain command immediately starts its next batch.
  A preview is read-only and repeats the same prefix.
- `Deferred` indicates contention. Mounts and the drain command start with
  250–499 ms of jittered backoff and double the range up to 30 seconds.
  The command exits unsuccessfully after eight consecutive retries without
  progress. Hard errors stop the command immediately.

A history window keeps the oldest contiguous eligible prefix, the boundary
tree and snapshot drops from the remainder. One large generation can exceed
the byte target to allow progress. The time target is checked at safe
boundaries. A slow scan or atomic operation can overrun it. The first scan
still walks the unindexed tail and stores compact index rows. Following
batches read the selected generations, the first excluded row's index path
and branches containing snapshot drops. The byte target excludes index
summaries, snapshot pins and RC working memory.

G.applied advances only when the RC roots and deletion queue are durable.
The first batch validates the entire immutable queue before deleting any
key. A partial acknowledgement publishes a new encrypted deletion page
(v2) containing the remaining key count, the unconsumed part of the head
and its link to the verified v1 suffix. Even after a restart, subsequent
batches check the count against the hard limit and read only the pages they
consume plus at most one page at the boundary. A missing or damaged page
fails when read. G.cleaned advances only after the final key. A crash before
acknowledgement can repeat idempotent deletes.

Upgrade all collectors before using partial deletion batches. New collectors
accept v1 queues. Older collectors cannot resume a v2 head. The volume
header, namespace root and G format stay unchanged.

## Rebuilding the reference counts

Live and snapshot-only counts use the [shared B+Tree](shared-btree.md).
Each tree orders pack IDs, inode IDs and metadata names by identity type
and then by bytes. There is no fixed shard directory. Each branch covers
up to 128 disjoint child ranges. A single CAS publishes both roots.
Exclusive recovery streams the SQLite census in that order, queues at
most four page uploads and waits for all required uploads before publication.
See the [rebuild and orphan lookup measurements](benchmarks/rc-btree-2026-12-18.md).

### Upgrading an existing radix checkpoint

RC page v2 replaces radix page v1. Ordinary reservations still use v1.
A batch containing an RC locator uses reservation v2. Upgrade all clients
together. For a volume with an existing radix checkpoint, drain writeback
queues and stop all clients, then follow the
[exclusive rebuild procedure](garbage-collection.md) with the new binary.
`gc --offline --delete` also sweeps unreferenced objects. Size the inventory
budget and temporary storage first. Keep the volume offline until it
completes. A read-only report leaves the old checkpoint in place.
Online reads of v1 RC pages fail closed. Never mix old and new collectors.

## Protocol

1. The uploader allocates immutable names and batches ready PUTs. One
   authenticated log PUT must succeed before any member PUT starts. A
   failed root CAS can leave an entire batch or just some members unused.
2. Each content root CAS publishes one encrypted RC delta under
   `namespace/data/`. A record stores the preceding generation and tree,
   predecessor, pack gains and losses, final inode link counts, snapshot
   releases and deferred jobs. The delta takes effect at the **next**
   generation. Control-only CAS updates leave the content clock unchanged.
3. A namespace CAS raises the snapshot floor to the captured generation,
   rotates the upload epoch if due and records a durable scan. The scan fixes the catalog, tree and delta head.
   Writers can append during GC. A rebased snapshot must still satisfy the
   floor using its original source generation.
4. Starting at the GC register's applied generation, process deltas through
   the first retained root. Stop before the first unexpired transition even
   if later clocks moved backwards. Compare adjacent namespace trees to
   identify changed physical keys. Replay pack and inode changes in order.
   Release jobs advance an atomic cursor in batches of up to 128 packs and
   128 private keys per page, with 64 pages per planning pass.
5. When live RC reaches zero, count snapshot IDs whose source lies in
   `[birth, death)`. Include snapshots removed by unconsumed deltas.
   For already pinned entries, subtract only drops in this batch. Seal each
   unpinned dead pack against its exact retirement token. Restore copies
   retired records under new identities and can share verified live packs.
6. The `namespace/gc-root` CAS publishes both COW RC roots, applied
   generation, orphan cleanup progress, scan ID and queue of exact physical keys together. Close the
   matching scan in the namespace register. Any collector can resume this
   step. Drain the queue idempotently and advance the cleaned generation
   by CAS after all queued deletions succeed. Physical keys in open epochs
   stay covered by their reservation logs. Even with retention set to zero,
   run orphan collection after closure to remove those objects.
7. Orphan GC lists logs and reads only cohorts through `closed_epoch`. It marks the
   relevant RC paths and the unconsumed suffix with its release jobs. It checks the
   closed epoch, active scan, GC revision and pending queue. Ordinary content
   commits can continue. Mismatched members and their logs remain available
   for inspection while other candidates proceed.

See [design and request budget](design/reservation-gc.md) and the
[TLA+ to Rust mapping](../formal/gc/RUST-MAPPING.md).

## Operational limits

Open handles and frozen views do not register distributed pins. Live reads
can retry against the current version. A detached reader or reclaimed open
unlinked file can report `ESTALE`. A materialized mapping uses its local spool.
If an upload epoch closes before first publication, direct file commits and
background writeback automatically replace only expired staged packs using
the local spool. Open packs and already committed extents remain reusable.
Repeated closure or concurrent conflicts can exhaust the 16-attempt file
commit budget and return `EAGAIN`.
See [WAL recovery](encrypted-writeback.md) for rebinding pending writes to a new epoch.

A PUT arriving **after** a sweep has confirmed absence and removed the log
can leak an object. No late-PUT rescan is attempted. Use [exclusive offline
GC](garbage-collection.md) for that case, unlogged objects and detached
inodes from an interrupted multi-batch restore. Offline GC reconstructs the
two RC trees from the live census and snapshot-only lifetimes. Drain all writeback
queues first. An offline sweep may remove unpublished dependencies even when
a reservation is still open. Stop all clients for the entire offline run. If it fails or is interrupted, complete a fresh
offline sweep before resuming clients. Repairs to the sharing table can
precede the final checkpoint CAS.

The protocol requires create-only immutable PUTs, consistent conditional root PUTs
and durable visibility at the endpoint acknowledging each write. Gateway
writeback may acknowledge the local cache before remote persistence. These
checks add no remote flush guarantee. Bucket version history and unfinished
multipart uploads remain outside the collector.

## Delta history index

Mutating online GC indexes retained winning deltas by retired generation.
Writers continue to append a single linked record. The collector walks the
new tail back to the authenticated index head, then reads the oldest index
leaves until the batch cutoff or the first unexpired generation. Even with skewed clocks the cut
is contiguous. Snapshot drops in the retained suffix still pin objects, so
the collector follows branches flagged for drops past the cut.

G publishes the index root, RC roots, applied generation and deletion queue
together. New pages are encrypted and reserved under history addresses, with
a dedicated page frame. Replaced pages follow the usual closed-epoch queue.
Orphan collection marks the index and still replays the winning chain for
ownership. An exclusive census resets the index. A report-only scan never
creates pages. The first scan and scans of an unindexed tail still pay for
linked reads. The object limit applies to logical history coverage including
skipped generations.

Upgrade all collectors and maintenance clients before enabling this feature.
G uses checkpoint v1 without an index and v2 with an index. Deferred
epochs use v4 and retain any installed index. A v3 mismatch is eligible
for immediate recheck on upgrade. Once the last exception clears, G resumes
writing v1 or v2. A missing or inconsistent index page stops collection.
