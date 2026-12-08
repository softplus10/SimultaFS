# Online garbage collection

Header v10, inode v14, namespace v5, file-index page v5 and snapshot catalog v4
form a breaking protocol change. All clients of a volume must use this version.
Old headers are rejected before opening metadata. This PR does not convert an
existing volume or change the local-only migration tool.

```
simultafs gc --prefix test/ --password-file /private/password --online
simultafs gc --prefix test/ --password-file /private/password --online --delete
simultafs gc --prefix test/ --password-file /private/password --online --delete --retention-seconds 172800
```

Online mode defaults to retaining retired roots for 24 hours. Readers, open files
and snapshots can retain objects longer. `--max-objects` bounds history records,
mark sets and the deletion plan. Limit or validation failures stop planning;
no physical deletion starts without a durable fenced plan. Root-CAS contention
can exhaust a planning attempt; rerun GC while mounts continue to operate.
Report mode does not delete or seal data; like every reader, it maintains its
reader registration. Sharing and inode-prune edits retain the existing
transaction read/write/ciphertext limits; a large clone, truncate or private-index
prune can fail atomically at those limits. The object budget is independently
configurable and is not a fixed physical-object-count ceiling.

## One publication protocol

Every content commit uploads an encrypted immutable `namespace/history/<uuid>`
record containing the previous tree, its generation, retirement time, pack deaths
and newly unlinked inode revisions. Its pointer is published in the same root CAS
as inode/directory/index changes. Losing preparations are not history. There is
one extra immutable history PUT per content commit; periodic reader registration
CAS updates do not create content generations or history records.

Extents carry the pack's original inode owner and a conservative birth-generation
lower bound. Clipping, index promotion, reflink and restore preserve this summary.
An ordinary unshared live pack has no sharing-table entry. A first clone creates
an encrypted logical `shared-packs/<pack uuid>` record in the metadata B+Tree.
Its sorted set contains inode IDs, deduplicated across all slices of the same
pack. Removing a slice does not remove an inode which retains another slice.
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

Clients renew every 30 seconds. A registration lasts 180 seconds, local operations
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
   queries use an ordered set. Test pack deaths against snapshot intervals and the sharing table.
2. Eligible unlinked inodes are pruned by conditional inode-revision checks. Their
   private index pages and pack-reference releases commit atomically. A relink
   or inode write invalidates that prune. Open file guards defer eligibility.
3. Upload a compacted history chain and encrypted deletion-manifest pages. A root
   CAS atomically swaps the history pointer, installs the manifest, drops expired
   registrations and advances the minimum accepted generation. An intervening
   writer or snapshot change invalidates this plan before deletion.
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
reader registrations before the existing reachability/orphan sweep, so those
clients must remount afterward. It re-seeds conservative deaths for packs held
only by snapshots, so deleting those snapshots can subsequently reclaim their
packs online. Online GC adds no Drive-flush durability guarantee
to a gateway which acknowledges its local durable cache before remote upload.

### Gateways with delayed writeback

Reader heartbeats update `namespace/root` every 30 seconds. An idle-only
60-second writeback timer can therefore keep the mutable root dirty indefinitely,
even after user writes stop. A gateway used for remote backup must flush this
object by a maximum dirty age while it is still being updated. This PR does not
change or deploy the rclone gateway; its validation uses a real MinIO endpoint.
All clients must still share one strongly conditional, crash-durable endpoint.

## Validation

The online regressions exercise open old baselines, shared-pack last-reference
contention, active and deleted-but-open snapshots, unlinked files, interrupted
deletion with independent new writes, retained roots, dry runs, unpublished
preparations and stale-client fencing. The ignored MinIO tests run these protocols
against a real conditional S3 endpoint and an independent concurrent writer:

Recorded results: [2026-12-08 MinIO validation](benchmarks/online-gc-minio-2026-12-08.md).

```
cargo test --locked --all-features --lib online_gc
cargo test --locked --test volume_minio online_gc -- --ignored --test-threads=1 --nocapture
```
