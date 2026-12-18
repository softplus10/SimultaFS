# Online garbage collection

The current protocol requires header v17 and namespace v14. Volumes on
earlier headers require a fresh format. For an existing v17 volume with
radix RC pages, see [checkpoint conversion](#upgrading-an-existing-radix-checkpoint).
Inode v16, file-index v5 and snapshot catalog v4 are unchanged.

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
  An unchanged log can cover a mix of live, failed and abandoned writes.

Mounts poll every 300 seconds by default with up to 10% jitter capped at
30 seconds. They run used-object GC first, followed by orphan GC on success.
Only committed remote state participates. A shared last-collection timestamp
suppresses redundant polls. Use `format --gc-interval-seconds N
--gc-retention-seconds N --gc-max-objects N` to set the encrypted policy.
An interval of zero disables automatic collection. Default retention is 24
hours. The upload clock is independent of the poll interval. Either collector
can rotate the epoch when it is at least one hour old. A delayed scan advances
at most one step. Newly issued IDs use `current_epoch`. A first publication
can include uploads from any epoch in `(closed_epoch, current_epoch]`. The
previous epoch remains open for a full interval after rotation. WAL
publication reserves at flush. Inspect policy with `inspect --verify`. To change policy stop all mounts and collectors,
run `set-gc-policy --offline` with the selected `--interval-seconds`,
`--retention-seconds` or `--max-objects`, and remount.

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

`gc --online` plans one batch. Pass `--delete` to apply it. The CLI accepts
`--batch-generations`, `--batch-deletes` and `--batch-seconds`. Defaults are
1,024 expired generations, 16,384 queued keys and 300 seconds. The library's
`GcBatch` also sets a 32 MiB encoded history window and 64 release pages.
These are local scheduling choices. The encrypted `--gc-max-objects` policy
remains a hard validation limit. Invalid data, failed IO and hard-limit
violations still fail collection.

- `Complete` means no follow-up was requested by this scan.
- `MoreWork` means run another batch. Mounts retry after 250–499 ms of
  jitter without waiting for the regular poll. Manual callers can rerun the
  same command. A preview is read-only and repeats the same prefix.
- `Deferred` means repeated contention prevented completion. Retry later.

A history window keeps the oldest contiguous eligible prefix, the boundary
tree and snapshot drops from the remainder. One large generation can exceed
the byte target to allow progress. The time target is checked at safe
boundaries, so a slow scan or an atomic operation can overrun it. Validation
still walks the linked history and checks the entire pending manifest. The
byte target excludes cycle detection, snapshot pins and RC working memory.

G.applied advances only when the RC roots and deletion queue are durable.
A partial deletion batch replaces the head with the remaining suffix, copying
at most one partly consumed manifest page. G.cleaned advances only after
the last key. A crash before acknowledgment can repeat idempotent deletes.
No new wire records are needed.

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
