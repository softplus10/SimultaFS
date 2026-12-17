# Online garbage collection

Header v14 and namespace v11 require fresh volumes. All clients must use the
new protocol. Inode v16, file-index v5 and snapshot catalog v4 are unchanged.
The GC state and the namespace AEAD version have changed. No in-place upgrade
or changes to existing Drive volumes are included.

## Running the two collectors

Use the same S3 endpoint, credentials and prefix as the mount. Both commands
report by default. Add `--delete` to authorize mutation and physical collection.

```sh
simultafs gc --prefix test/ --password-file /private/password --online
simultafs gc --prefix test/ --password-file /private/password --orphans
```

- `--online` compacts the published reference counts (RC) and expiration
  records. It also processes deferred unlinks and pack releases. This path
  needs no physical LIST.
- `--orphans` lists only `namespace/reservations/`. It can run separately from
  compaction. It defers while a used-object scan or its manifest is active.
  An unchanged log can cover a mix of live, failed and abandoned writes.

Mounts poll every 300 seconds by default with up to 10% jitter capped at
30 seconds. They run used-object GC first, followed by orphan GC on success.
Only committed remote state participates. A shared last-collection timestamp
suppresses redundant polls. Use `format --gc-interval-seconds N
--gc-retention-seconds N --gc-max-objects N` to set the encrypted policy.
An interval of zero disables automatic collection. Default retention is 24
hours. The upload window is separately fixed at one hour. Inspect policy
with `inspect --verify`. To change policy stop all mounts and collectors,
run `set-gc-policy --offline` with the selected `--interval-seconds`,
`--retention-seconds` or `--max-objects`, and remount.

The default object budget is 100,000. It bounds index entries, expiration
events, physical deltas, history, manifests and reservation scans. Increase
it if a scan exceeds its budget. Pending manifests keep their original work.
Counts represent objects and events, not a byte quota.

## Protocol

1. The uploader allocates immutable names and batches ready PUTs. One
   authenticated log PUT must succeed before any member PUT starts. A
   failed root CAS can leave an entire batch or just some members unused.
2. Each content root CAS publishes one encrypted RC delta under
   `namespace/history/`. A record stores the preceding generation and tree,
   predecessor, pack gains and losses, final inode link counts, snapshot
   releases and deferred jobs. The delta takes effect at the **next**
   generation. Control-only CAS updates leave the content clock unchanged.
3. A collector rotates the chain, pins its input in a durable scan and raises
   the snapshot floor in one root CAS. Existing snapshot generations continue
   to protect their own intervals. A losing snapshot capture must revalidate
   its original generation before publishing a rebased catalog edit.
4. Replay in generation order, comparing adjacent COW trees to obtain physical
   metadata changes. Equal subtrees at the same depth are skipped. Build the
   ordered RC and Expiration Trees under `namespace/rc/` and
   `namespace/expiration/`. Both record the same applied generation. A
   second CAS installs both indexes and the deletion manifest, consumes that
   scan and preserves appends made after capture. Any client can resume.
5. A pack reaching zero must have a matching retirement token. The sharing
   table serializes competing owners. Release jobs process at most 128 packs
   and 128 private keys per page with an atomic cursor, up to 64 pages per
   planning pass. Retention expires a generation prefix, so skewed timestamps
   cannot create holes. Registered snapshots and recently deleted snapshots
   protect objects live at their source generations. Restoring a snapshot
   copies retired pack records under fresh IDs and can share live packs.
6. The manifest owns selected zero entries until DELETE succeeds. A conditional
   update clears only the exact completed manifest. Missing records, gaps,
   inconsistent claims or unreadable authenticated pages stop reclamation.
7. Orphan GC closes elapsed upload epochs by root CAS. It checks both indexes
   plus the winning suffix for published objects, and marks the GC pages and
   required logs. It verifies candidate ciphertext against each reservation
   and confirms absence before dropping the last discovery record.

See [design and request budget](design/reservation-gc.md) and the
[TLA+ to Rust mapping](../formal/gc/RUST-MAPPING.md).

## Operational limits

Open handles and frozen views do not register distributed pins. Live reads
can retry against the current version. A detached reader or reclaimed open
unlinked file can report `ESTALE`. A materialized mapping uses its local spool.
An upload or replay whose epoch has closed can also fail as stale.

A PUT arriving **after** a sweep has confirmed absence and removed the log
can leak an object. No late-PUT rescan is attempted. Use [exclusive offline
GC](garbage-collection.md) for that case, unlogged objects and detached
inodes from an interrupted multi-batch restore. Offline GC reconstructs the
indexes from the live census and snapshot-only lifetimes. Drain all writeback
queues first. An offline sweep may remove unpublished dependencies even when
a reservation is still open. Stop all clients for the entire offline run. If it fails or is interrupted, complete a fresh
offline sweep before resuming clients. Repairs to the sharing table can
precede the final checkpoint CAS.

The protocol assumes unique immutable keys, consistent conditional root PUTs
and durable visibility at the endpoint acknowledging each write. Gateway
writeback may acknowledge the local cache before remote persistence. These
checks add no remote flush guarantee. Bucket version history and unfinished
multipart uploads remain outside the collector.
