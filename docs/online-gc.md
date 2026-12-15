# Online garbage collection

Header v13, inode v16, namespace v10, file-index page v5 and snapshot catalog v4
form a breaking protocol change. All clients of a volume must use this version.
Old headers are rejected before opening metadata. This PR does not convert an
existing volume or change the local-only migration tool.

```
simultafs gc --prefix test/ --password-file /private/password --online
simultafs gc --prefix test/ --password-file /private/password --online --delete
```

Each mount can collect in the background. The default interval is 300 seconds.
Each poll adds random delay up to 10% of the interval, capped at 30 seconds.
The shared last-collection timestamp skips redundant polls. Unfinished scans
and pending deletion manifests bypass that check.
Run `gc --online --delete` to collect immediately. Both paths use the
volume's authenticated, encrypted header. Set the initial policy using
`format --gc-interval-seconds N --gc-retention-seconds N --gc-max-objects N`.
Set the interval to zero for manual collection. Use `inspect --verify`
to read the stored policy.

To change the policy, stop the volume's mounts and GC jobs, then run:

```sh
simultafs set-gc-policy --prefix test/ --password-file /private/password \
  --offline --max-objects 250000
```

Pass `--interval-seconds`, `--retention-seconds`, or `--max-objects` to update
one or more fields. The command authenticates the header and publishes the
updated policy with an exact ETag CAS. A conflicting header edit fails.
`--offline` asserts that the mounts and collectors are stopped. Keep them
stopped until the update finishes, then remount to load the new policy. The
retention window applies to future deletion plans. An installed deletion
manifest keeps its recorded keys and must fit the object budget when resumed.

Collectors read committed state independently of the foreground commit
queue and the local encrypted WAL overlay. Any client can join a scan or
resume a deletion immediately after another collector stops. The namespace
v10 encoding retains its legacy worker field for decoding existing roots.
Collectors ignore it and clear it on checkpoint transitions. Flock leases
are independent and unchanged.

Multiple collectors can read the same checkpoint and prepare competing plans.
The first successful root CAS consumes the checkpoint. Late plans cannot
replace the winner. Release cursors, inode pruning and pack sealing also
check the scan reference on every transaction rebase. A peer can reclaim
old history during planning, so a failed scan checks whether the checkpoint
changed before retrying. Errors on the current checkpoint propagate.

Online mode defaults to retaining retired roots for 24 hours. Registered
snapshots remain protected until they are deleted. The object budget bounds
history records, mark sets, and deletion plans. Physical deletion requires
a durable manifest. Content writes during marking do not invalidate the scan.
Report mode does not delete or seal data. Sharing additions retain the existing transaction read/write/ciphertext limits;
a very large clone can still fail atomically at those limits. Large releases and
private-index retirement use immutable encrypted `namespace/releases/<uuid>` pages.
The file edit and job reference publish in the same CAS. Cursor advancement, up
to 128 pack releases and up to 128 private-key retirements commit atomically per
page. The worker verifies the latest inode revision before dropping a reference;
a reintroduced pack is retained. Jobs survive restart and do not make a large
truncate/unlink fill one transaction or block unrelated collection. Each planning
pass processes at most 64 release pages before persisting its progress. The object budget is independently
configurable and is not a fixed physical-object-count ceiling.

## One publication protocol

Every content commit uploads an encrypted immutable `namespace/history/<uuid>`
record containing the previous tree, its generation, retirement time, pack deaths
and newly unlinked inode revisions. Its pointer is published in the same root CAS
as inode/directory/index changes. Losing preparations are not history. There is
one extra immutable history PUT per content commit; collector control
CAS updates do not create content generations or history records. Root GC state
selects the active append chain, sealed history segments, an optional scan checkpoint
and an optional deletion manifest. A collector rotates the active chain into a
sealed segment with one control CAS. Writers immediately append to the new chain.
The checkpoint stores the captured tree and sealed heads. Completion swaps only
the sealed heads and preserves every newer active-chain commit. Idle segments are
compacted after eight accumulate; expiration is always a generation prefix, so
allowed clock skew cannot expire a later pack lifetime ahead of an older death.

Extents carry the pack's original inode owner and a conservative birth-generation
lower bound. Clipping, index promotion, reflink and restore preserve this summary.
An ordinary unshared live pack has no sharing-table entry. A first clone creates
an encrypted logical `shared-packs/<pack uuid>` record in the metadata B+Tree.
Its sorted set contains inode IDs, deduplicated across all slices of the same
pack. Removing a slice does not remove an inode which retains another slice.
Pack maps and release jobs for normal queued writes are prepared outside the
commit lane. Indexed pack accounting streams extent leaves without hydrating the
version index or reserving 512 bytes for every record. A new owned UUID with no
sharing row does not consume a negative read-set slot: it cannot be cloned before
its inode publication, prior last releases have tombstones, and the inode ETag
still fences concurrent owner publications. Existing rows and all clone additions
retain ordinary key-level OCC.
Singleton entries remain after sharing: the last clone can outlive the owner.

The last inode reference writes an empty sharing record and a pack-death entry
in its commit history. Each live-to-zero transition also rotates a retirement ID. GC accepts only the
ID still present in the sharing record, so a death predating revival cannot
reclaim a later lifetime or bypass its retention/snapshots. The actual successful
CAS determines the death generation,
including after rebases. First clone vs last owner release and two simultaneous
last-reference releases read the same logical sharing key, including negative
reads. Ordinary key-based OCC serializes them without a separate distributed lock.
Being in the same B+Tree leaf alone does not establish an OCC conflict.

Snapshot generation `s` protects a dead pack when `birth <= s < death`.
An underestimated birth can retain an extra pack, but cannot delete a referenced
pack. Revival through a snapshot updates the sharing set in the same CAS as the
restored inode. A current nonempty set cancels an old death; a later last release
records another death. GC first seals empty sharing records through OCC in batches of up to 256, so
a late revival either wins that CAS or fails before publishing its inode.

## Reader lifetime and stale transactions

Readers use authenticated immutable versions from an observed namespace root.
GC protects the current tree, roots inside the retention window, and snapshots
registered in the catalog. Open handles and detached views do not register
with the collector. If GC has removed data needed by a live file read, the
client retries with the current version. A fixed view, or an open unlinked file
whose data was reclaimed, can report `ESTALE`. A fully materialized mapping
reads from its local spool.

The capture CAS advances the publication floor. A transaction based on a
generation below that floor must start again from a fresh root before it can
publish. This prevents a delayed transaction from reviving collected data.

## Collection and restart

1. Traverse authenticated history, current snapshots and retained roots. Shared
   immutable metadata pages are visited once per mark set. Compare expired-root
   metadata against retained metadata; there is no physical LIST or per-inode
   pack scan. Catalog revisions and snapshot IDs are memoized; generation interval
   queries use an ordered set. Retired traversal skips authenticated subtrees already
   marked live. Test pack deaths against snapshot intervals and the sharing table.
2. Eligible unlinked inodes are pruned by conditional inode-revision checks. Their
   private index pages and pack-reference releases commit atomically. A relink
   or inode write invalidates that prune.
3. Seal only zero-reference packs whose retirement IDs still match the captured
   deaths. Revival or a later lifetime invalidates that pack candidate through OCC.
   Upload compacted sealed history and encrypted deletion-manifest pages. A short
   root CAS preserves the latest live tree and active append chain,
   swaps the sealed heads and installs the manifest at the captured generation floor.
   New content commits do not require a rescan. A changed collector checkpoint
   prevents installation. The captured live, retained, and snapshot trees
   protect sources usable by future writers. New uploads have fresh UUIDs.
   Every rebase checks the publication floor before using older references.
4. Delete only the UUID objects named by that installed plan, with at most four
   requests in flight per collector. Ordinary writers preserve the pending-manifest pointer.
   A failed or killed collector leaves the manifest for the next `--delete` run.
   Repeated DELETEs are safe because physical names are immutable and sealed
   packs cannot be republished. Only the collector that clears the manifest
   pointer by CAS cleans up sealed empty records and manifest pages. If a
   page disappears during a concurrent read, the reader verifies the pointer
   changed. A missing page in a current manifest stops collection. A crash
   during final cleanup can leave unreferenced manifest pages.

Online GC deliberately does **not** enumerate uncommitted uploads. A writer can
upload data and pause before publication; age alone does not make that object
garbage. Failed preparations, abandoned uploads, orphan manifest/history records
and seals left by a failed final cleanup are reclaimed by the exclusive offline
sweep. Online GC normally removes its empty sealed table entries after deletion.

`gc --offline --delete` retains its exclusive-maintenance contract: stop all
clients, readers, mappings and upload workers. It releases online history after a successful non-destructive inventory preflight. It repairs sharing sets from the live inode
census and seeds conservative deaths for snapshot-only packs before destructive
phases. History normalization preserves those current death IDs without retaining
old metadata trees, including if a later phase fails. Deleting those snapshots can
subsequently reclaim their packs online. Online GC adds no Drive-flush durability guarantee
to a gateway which acknowledges its local durable cache before remote upload.

The [upload generation sealing proposal](design/heartbeat-free-online-sweep.md)
describes how a future protocol could also sweep abandoned uploads online.

### Gateways with delayed writeback

The root register carries content commits and collection checkpoints. Durable remote backup depends on the gateway flushing those
objects. Gateway patches and regression checks are maintained in the independent
[rclone-s3-gateway repository](https://github.com/softplus10/rclone-s3-gateway).

## Validation

The online regressions exercise open old baselines, shared-pack last-reference
contention, registered and retained snapshots, stale unlinked files, materialized mappings,
competing collectors, delayed manifest reads, stale maintenance commits,
interrupted deletion with independent new writes, retained roots, dry runs,
unpublished preparations, and the publication floor. The ignored MinIO tests run these protocols
against a real conditional S3 endpoint and an independent concurrent writer:

Latest results: [2026-12-09 revision validation](benchmarks/online-gc-revision-minio-2026-12-09.md).
The [original PR-head run](benchmarks/online-gc-minio-2026-12-08.md) covers the initial three online cases only.

```
cargo test --locked --all-features --lib online_gc
cargo test --locked --test volume_minio online_gc -- --ignored --test-threads=1 --nocapture
```
