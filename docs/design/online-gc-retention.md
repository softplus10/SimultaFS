# Retained-root history and incremental online GC

Design direction; the online collector is not implemented by the persistent
writeback PR. New uploads remain independent across inodes. Existing shared
objects and reflinks remain readable and must still be traced correctly.

Keep immutable metadata trees and one mutable super-root CAS. The super-root
selects the current tree, retained-root history, explicit snapshots, writer/reader
protection state and the collector checkpoint. History registration and switching
the live tree must be one atomic publication, not two independent CAS registers.

The proposed default history window is seven days, configurable in minutes,
hours or days. A mounted client's private pending changes are not history roots
until registered remotely. Retention policy belongs to the volume and is changed
atomically; clients must not independently shorten the collector's window.

## Expiring-root diff

For consecutive published roots `R_i` and `R_(i+1)`, recursively compare immutable
references. Equal page references let the collector skip the entire shared subtree.
Objects referenced by `R_i` but absent from `R_(i+1)` become retirement candidates.
Expire roots in publication order once their history window has elapsed. An
explicit snapshot or active protection can retain an older root indefinitely.

A candidate is not immediately deletable. It must be absent from the current
tree, every retained historical version, explicit snapshots and valid active
reader/writer protections. Clones and restores can reintroduce an old object;
absence in the next root alone never proves absence in later roots. Hard links,
open-unlinked files and shared legacy objects also require correct reachability.

Persist candidates and the scan cursor before advancing past a root. Interrupted
deletion resumes idempotently, including already-missing UUID objects. Keep a
bounded durable candidate spool; never require collecting a whole volume in RAM.
A whole-volume scan remains useful for initial index construction and repair,
but is not the normal incremental collection path.

## Publication and deletion race

A timestamp window alone does not protect a stalled writer that has uploaded
objects but has not published its root. Register writer epochs/protections before
upload. Seal the collected epoch before marking and deleting; a newer publisher
must not resurrect objects already claimed for deletion. Expired writers must
revalidate/rebuild their staged references before publishing again. A CAS on the
current root immediately before DELETE alone does not close this race.

The current tree does not include dirty userspace buffers. Active readers and
pending publishers can require references older than the history window; their
protection policy must be explicit. Client-side encrypted writeback remains until
its defined publication boundary and must not be assumed visible to a remote GC.

## Object granularity

New data objects contain records from a single inode. Existing packs may contain
multiple inodes, and clones can intentionally share an object. Retain the complete
object if any protected root refers to any of its records. Reclaiming dead records
inside a live legacy pack requires separate compaction, publication of replacement
references and the same reader/writer protection before deleting the original.

## Sparse pack-sharing table

A proposed `shared-packs/<uuid>` logical key in the metadata B+tree stores the
current inode referrer set only after an object is shared. Clone creation reads
the object owner and atomically creates `{owner, clone}` or adds the new inode.
Drop an inode only when it releases its final extent referring to that object.
Retain singleton rows: the sole remaining inode need not be the original owner.
Unshared objects can remain implicit, but their final release must read and track
an absent sharing key, so a concurrent clone conflicts with the same logical key.
An unshared object's final release must also write retired/zero-ref state at the
same per-pack key, atomically with the deadlist entry. A negative read by itself
only detects a concurrent writer; it does not make the other transaction notice
this release if only an unrelated deadlist key changes. Keep zero-ref tombstones
until reclamation, or require equivalent per-pack version/state validation.
Otherwise a later snapshot clone could mistake absence for an implicit live owner.
OCC validates logical keys; sharing a physical leaf alone does not imply conflict.

The transition to zero live referrers atomically records a retirement candidate
with the actual successful root generation. A transaction-start generation cannot
be used if root CAS rebases. For a single uninterrupted lifetime `[birth, death)`,
a snapshot at generation `s` protects the object exactly when `birth <= s < death`.
Restore/reflink resurrection requires separate lifetime intervals and invalidating
previous retirement candidates, or allocation of a new object identity. Retained
roots, readers and unpublished writers still participate in protection; an empty
current referrer set is never sufficient permission for physical deletion.

The current remote format and collector are unchanged by this design document.

Legacy objects that already contain records from several inodes require an initial
referrer census or a conservative legacy rule before enabling the sparse index.
A physical record owner is not a complete list of present-day clone referrers.

Enabling this index as authoritative requires a required writer capability or
format gate: an older writer that skips sharing/deadlist updates cannot remain
writable. Merely adding optional reserved keys is insufficient for safe GC.
