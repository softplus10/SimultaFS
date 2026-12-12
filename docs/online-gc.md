# Online garbage collection

Header v12, inode v15, namespace v6, file-index page v5 and snapshot catalog v4
form a breaking protocol change. All clients of a volume must use this version.
Old headers are rejected before opening metadata. This PR does not convert an
existing volume or change the local-only migration tool.

```
simultafs gc --prefix test/ --password-file /private/password --online
simultafs gc --prefix test/ --password-file /private/password --online --delete
```

Mounts elect a background collector. The default interval is 300 seconds.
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

The worker operates on committed state, independently of the
foreground commit queue and the local encrypted WAL overlay. Dropping its task
can interrupt preparation/deletion; the persisted checkpoint or manifest is resumed
by the next worker. A worker registration shares the root CAS and reader lease, so
only one client owns a collection at a time. A shared last-collection timestamp
avoids duplicate periodic scans by other mounts; pending work bypasses that delay. Completion/error releases the worker
ownership even when ordinary open files keep that client's reader lease alive.
An aborted task stops renewing worker ownership, allowing takeover after expiry.

Online mode defaults to retaining retired roots for 24 hours. Readers, open files
and snapshots can retain objects longer. The stored object budget bounds history records, mark sets and the deletion plan. Limit or validation failures stop planning;
no physical deletion starts without a durable fenced plan. Root-CAS contention can exhaust a short publication attempt; automatic collection
retries on its next interval. Content writes during marking no longer invalidate
the scan or force its history uploads to repeat.
Report mode does not delete or seal data; like every reader, it maintains its
reader registration. Sharing additions retain the existing transaction read/write/ciphertext limits;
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
one extra immutable history PUT per content commit; periodic reader registration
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

## Readers and suspended writers

An encrypted root registration holds each client's oldest pinned generation and
a renewable lease. Transactions, loaded inode baselines, frozen views and durable
local namespace workspaces retain generation guards. File sessions additionally
hold their opening guard across refreshes, preserving unlinked-open-file data.
GC retains all roots at or above every active client's low watermark, including
the snapshot catalogs visible in those retained roots. Deleting a snapshot name
therefore does not invalidate an already opened snapshot view.

Clients renew every 30 seconds. An explicitly released idle registration stays
released; a heartbeat never creates a new identity. Idle watermarks use the fresh
root, and administrative errors as well as successes release unused registrations. A registration lasts 180 seconds, local operations
stop after 120 seconds without successful renewal, and GC adds a further 30-second
margin before removing a registration. Hosts must have clocks synchronized within
30 seconds and must not step wall clocks forward across the lease window. A
client suspended past its local deadline returns `ESTALE` and must remount; it
cannot renew its old identity. Root CAS fences an in-flight stale publication,
and rebase checks registration membership before reusing any preparation. Data
reads check the lease before and after network I/O. A heartbeat does not hold a
namespace admission lock or block readers whose roots satisfy its new floor.

Closed handles release their local guards. Their remote low watermark advances
on the next renewal; a crashed client's registration can delay collection for
about 3.5 minutes. There are at most 128 simultaneous registrations in a root.
Long-lived open files and stale pinned views deliberately retain more history.

## Collection and restart

1. Traverse authenticated history, current snapshots and retained roots. Shared
   immutable metadata pages are visited once per mark set. Compare expired-root
   metadata against retained metadata; there is no physical LIST or per-inode
   pack scan. Catalog revisions and snapshot IDs are memoized; generation interval
   queries use an ordered set. Retired traversal skips authenticated subtrees already
   marked live. Test pack deaths against snapshot intervals and the sharing table.
2. Eligible unlinked inodes are pruned by conditional inode-revision checks. Their
   private index pages and pack-reference releases commit atomically. A relink
   or inode write invalidates that prune. Open file guards defer eligibility.
3. Seal only zero-reference packs whose retirement IDs still match the captured
   deaths. Revival or a later lifetime invalidates that pack candidate through OCC.
   Upload compacted sealed history and encrypted deletion-manifest pages. A short
   root CAS preserves the latest live tree, active append chain and current clients,
   swaps the sealed heads, installs the manifest and advances the generation floor.
   New content commits do not require a rescan. A newly admitted older reader or
   changed collector checkpoint still prevents installation. The captured live,
   retained and snapshot trees protect all old sources usable by future writers;
   new uploads have fresh UUIDs. Every rebase, including after backoff, validates
   client membership and the floor before reusing those sources.
4. Delete only the UUID objects named by that installed plan, with at most four
   requests in flight. Ordinary writers preserve the pending-manifest pointer.
   A failed or killed collector leaves the manifest for the next `--delete` run.
   Repeated DELETEs are safe because physical names are immutable and sealed
   packs cannot be republished. Completion clears the pointer by CAS, drops sealed empty sharing records
   in bounded OCC batches, then removes its manifest pages. A crash in this final cleanup can leak a manifest page.

Online GC deliberately does **not** enumerate uncommitted uploads. A writer can
upload data and pause before publication; age alone does not make that object
garbage. Failed preparations, abandoned uploads, orphan manifest/history records
and seals left by a failed final cleanup are reclaimed by the exclusive offline
sweep. Online GC normally removes its empty sealed table entries after deletion.

`gc --offline --delete` retains its exclusive-maintenance contract: stop all
clients, readers, mappings and upload workers. It releases online history and
reader registrations after a successful non-destructive inventory preflight,
so old clients must remount afterward. It repairs sharing sets from the live inode
census and seeds conservative deaths for snapshot-only packs before destructive
phases. History normalization preserves those current death IDs without retaining
old metadata trees, including if a later phase fails. Deleting those snapshots can
subsequently reclaim their packs online. Online GC adds no Drive-flush durability guarantee
to a gateway which acknowledges its local durable cache before remote upload.

The [epoch-based sweep proposal](design/heartbeat-free-online-sweep.md) describes
the publication and reader changes needed to retire periodic reader renewals.

### Gateways with delayed writeback

Reader heartbeats update `namespace/root` every 30 seconds. An idle-only
60-second writeback timer can therefore keep the mutable root dirty indefinitely,
even after user writes stop. A gateway used for remote backup must flush this
object by a maximum dirty age while it is still being updated. Gateway patches,
builds and their regression checks are maintained in the independent
[rclone-s3-gateway repository](https://github.com/softplus10/rclone-s3-gateway).
This filesystem PR does not deploy or reconfigure a gateway. All clients must
still share one strongly conditional, crash-durable endpoint.

## Validation

The online regressions exercise open old baselines, shared-pack last-reference
contention, active and deleted-but-open snapshots, unlinked files, interrupted
deletion with independent new writes, retained roots, dry runs, unpublished
preparations and stale-client fencing. The ignored MinIO tests run these protocols
against a real conditional S3 endpoint and an independent concurrent writer:

Latest results: [2026-12-09 revision validation](benchmarks/online-gc-revision-minio-2026-12-09.md).
The [original PR-head run](benchmarks/online-gc-minio-2026-12-08.md) covers the initial three online cases only.

```
cargo test --locked --all-features --lib online_gc
cargo test --locked --test volume_minio online_gc -- --ignored --test-threads=1 --nocapture
```
