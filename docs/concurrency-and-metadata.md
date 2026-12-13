# File concurrency, snapshots and numeric permissions

This fixes the four selected policies. Namespace transactions, application file locks,
online orphan/inode reclamation remain separate work. Large
directories use the [encrypted B+tree index](directory-index.md).
Memory mappings and msync follow the [mapping contract](memory-mapping.md).

## Disjoint writes

A stale inode CAS loads the latest inode and checks committed byte-range history.
Disjoint writes merge, including within one chunk and inline data. Overlapping
writes return EAGAIN even when the new bytes equal the old bytes, or another
writer restored the old bytes (ABA). No last-writer overwrite is performed.

The inode stores a compact last-writer interval map, including the last EOF
change and explicit attribute-field changes. New commits replace covered ranges
and field versions, retaining older untouched intervals. Old handles therefore
remain mergeable after arbitrarily many unrelated commits; there is no age cutoff
or retained-history floor. Equal-byte and ABA changes remain detectable. This is
conflict metadata, not an operation journal. Small maps are inline; larger maps promote to the encrypted
[file version tree](file-index.md), bounded to 1,000,000 intervals and the mount's
managed memory budget.
CAS/merge retry is bounded to 16 attempts. Local data survives a failed fsync while
the shared local inode state remains open. Metadata uses field-based merge: independent fields are preserved; equal
requested values are successful. Automatic mtime/ctime changes do not introduce
conflicts between otherwise disjoint writes.

## Truncate and sparse ranges

Shrink conflicts with writes in the removed range but merges with untouched
prefix writes. Competing EOF-changing operations, including truncate versus
append, allow only the first successful CAS. A prefix writer can preserve a
remote shrink if its own range remains valid. Shrink then extension reads as zero
and never revives the discarded bytes.

Sparse ranges are implicit gaps between ordered slice extents and create no S3
data objects. All-hole files have an empty extent list. Writes fill only their
actual byte ranges; untouched source slices retain their immutable object identities.
`st_blocks` reports committed data bytes rather than logical hole size. Logical
length is bounded by i64::MAX; indexed files can hold up to 1,000,000 actual extents; gaps represent holes.

## Append: first successful CAS wins

Competing cross-client append generations from the same baseline do not relocate/retry at a
new EOF. The first successful inode CAS wins; an appender observing a changed
baseline size gets EAGAIN. Invocation time and client clocks do not determine
order. The losing caller must handle the error and reopen before reapplying data.

An append can merge with a disjoint existing-region overwrite or unrelated
metadata edit if the baseline size did not change. Conversely, an existing-region
write can preserve another client's newly appended tail. Locally sequential
O_APPEND writes within one mount serialize on its shared inode state and use
that state's current EOF, even across independent opens. No global clock, reservation
service, distributed lock or additional cross-client identity is introduced.

## Open snapshots and polling

All FUSE handles for one inode within one mount share its working state and
anonymous spool, including hard-link aliases and independent opens. Successful
local writes, resize and attribute changes are visible to other local handles
and path/handle stat before fsync. File offsets and status flags belong to the
kernel's individual open file descriptions; dup retains its usual shared offset.
The last handle releases the spool when no operations still hold it; a live
mapping retains its handle even after the application's FD closes.

Different mounts keep independent working states and coordinate committed
changes through inode CAS. Cached bytes in one client can remain old until a
refresh. The low-level Volume::file API still constructs an explicit independent
working session; the FUSE adapter supplies per-mount sharing.
Data packs remain stored until exclusive offline GC finds no reachable inode
reference. Replaced private metadata pages may be retired after inode CAS.
See the [writeback contract](writeback.md#retired-chunks-and-stale-sessions).

A latest-inode cache pins IDs while handles are open. Every five seconds by
default, bounded background HEAD requests check their ETags; changed inodes are
fetched, authenticated and cached. Polling alone does not replace open sessions;
a chunk 404 can refresh them while preserving nonconflicting local changes. Failed
polls keep their existing snapshots and log errors. No reader safety or global
GC lease is inferred from these local pins.

`mount --inode-poll-seconds N` adjusts the interval (minimum one second).
An open joining a clean local inode validates the server ETag and, if changed,
replaces the working state for all its local handles. An open joining a dirty
inode sees accepted local changes without silently rebasing, discarding or
committing them; cross-client conflicts are resolved/reported by the barrier.
Cold opens validate the server version through the latest-inode cache. No
cross-client offline-open guarantee is made.

Path and handle attributes use the shared local state while it is active;
otherwise path attributes load committed metadata. Link counts are read from the
backend to reflect namespace edits. FUSE direct I/O and zero
attribute/entry TTL remain enabled. No cross-client live view is imposed on an
already opened file.

## Persisted metadata and permissions

Inode format **v12** retains encrypted `Metadata` in the inode body:

```
Metadata {
  uid:u32, gid:u32, mode:u16,
  atime:Timestamp, mtime:Timestamp, ctime:Timestamp, created:Timestamp,
}
Timestamp { seconds:i64, nanos:u32 }
```

Mode stores permission/special bits only (0..07777); inode kind remains separate.
UID/GID 0xffffffff and nanoseconds >=1e9 are invalid. Timestamp conversion is
checked, including pre-epoch values. Size is still derived from content.

Creation uses the kernel-provided numeric owner, requested mode and umask.
Setgid directories pass their GID to children; new subdirectories inherit setgid.
The formatted root belongs to the effective UID/GID of the formatting process.
chmod, chown/chgrp and explicit atime/mtime updates persist through inode CAS.
ctime is maintained automatically; created time is preserved. Writes/resize
update mtime/ctime. Reads do not cause persisted atime writes (`noatime`).

Metadata syscalls commit their inode/session before returning, including pending
writes in a file session where applicable. Independent attribute fields are
preserved during file CAS rebasing; conflicting explicit fields are rejected
unless their requested value is already present. Ownership is checked again when
an explicit attribute update is rebased. Non-root writes clear set-id bits.

All mounts use kernel `default_permissions` with the stored numeric UID/GID/mode.
Local supplementary groups participate in kernel DAC; a non-root owner's chgrp
also validates supplementary numeric groups from the kernel request's local PID
and fsuid. This does not resolve usernames or contact other clients.

Other local users require explicit `--allow-other`; the mount owner alone is
allowed by default. Non-root mounts may require the host's existing FUSE
`user_allow_other` configuration. The application does not modify that setting.
No idmapped-mount capability is requested. Mounts remain nosuid/nodev.

The same numeric UID/GID means the same owner/group across clients. This is a
trusted-client model, not remote per-user authentication: a holder of the volume
keys and S3 write credentials can construct its own metadata. There is no account
mapping, identity service, per-user key isolation or server-side numeric DAC.

ACLs, xattrs, application file locks, fallocate, fixed-capacity statfs reporting,
rollback protection and online orphan/inode reclamation are unsupported. An
[offline collector](garbage-collection.md) inspects and sweeps unreachable objects. Superseded
committed data packs are reclaimed by exclusive volume-wide offline GC. Namespace operations are
specified in [atomic namespace transactions](atomic-namespace.md).

## Compatibility and namespace transactions

Header v6 and inode v12 reject previous volumes. There is no compatibility path or
automatic migration. Export with an old client and import into a new, separate volume.
All metadata publication now uses [one namespace-root CAS](atomic-namespace.md).
Rename, rmdir, create, link/unlink and private index-page changes commit together;
file disjoint/overlap and ABA rules above still apply inside that transaction.

## Distributed flock

Linux mounts support whole-file advisory shared and exclusive locks across
mounts of one volume. A lock belongs to an open file description. Duplicated
descriptors share the lock, and explicit unlock or final release relinquishes
it. Blocking requests poll while a remote owner holds the lock. Local releases
wake waiters immediately, and the kernel can interrupt a blocked request.

The namespace tree records lock ownership and inode epochs. The root register
records mount leases. All transitions use the same namespace root CAS as file
commits. A mount renews its lease every 20 seconds while it holds grants. A
renewal updates the root control revision without publishing a new tree or
history record. The last release removes the lease, and a later acquisition
starts a fresh one. Lease updates and registrations prune expired entries.
Leases last 180 seconds and use the same 30-second clock margin as online GC.

If the mount loses its lease, new flock requests can fail with `ESTALE` while
it still tracks grants from that lease. Close every open file description
that held one of those grants, including any duplicated descriptors. Once
FUSE processes the final releases, another flock request on the same mount
can acquire a fresh lease, subject to the usual lock contention.

Regular FUSE writes accepted under a lock carry its inode epoch and grant
identity into writeback and the encrypted WAL. Namespace publication validates
the original grant on retries and after WAL replay. A revoked grant causes
a stale-write error, and pending WAL bytes remain available for recovery.
Explicit unlock drains protected writes before handing off the lock.
Advisory locking allows ordinary writes by programs that do not take a lock.
Mapped-page writeback uses the existing mmap conflict checks.
