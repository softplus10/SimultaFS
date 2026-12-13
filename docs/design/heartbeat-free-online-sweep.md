# Online sweep without client heartbeats

This proposal extends the reader-pin collector to reclaim abandoned uploads online.
The root CAS orders publication against reclamation. Reader protection needs its
own lifetime rule because a FUSE file handle or mapping can remain open without
issuing requests.

## Seal an upload generation

Store an upload generation in `namespace/root`. Bind each staged immutable
object to the generation in which staging began. Every publication, including a
retry after OCC validation, must prove either that an object is reachable from
a currently protected source or that its upload belongs to the publication's
generation. An object key identifies one immutable upload and is never reused.

1. Advance the upload generation with a root CAS and persist the captured root
   and mark inputs as part of the checkpoint. A publisher that won before this
   CAS is included in the captured tree. A request still carrying an older ETag
   can no longer publish, even if it was delayed after its last local check.
2. Trace the captured tree, saved snapshots, retained roots and reader pins.
   Trace each pack as a single object. Include the active GC checkpoint,
   manifests and their dependencies in the mark set.
3. Inventory eligible immutable namespaces. Plan deletion only for unmarked
   objects from sealed generations that meet the age policy. For abandoned
   uploads, age can use S3's recorded upload time. For retired committed
   versions, measure the grace period from retirement. Persist the bounded plan
   before deletion and resume its exact keys after interruption.

A publisher rebasing across the generation boundary discards its unpublished
references from sealed generations. It replays the durable WAL against the fresh
root and uploads replacements under fresh keys. This requires keeping the write
payloads or equivalent recovery data locally until publication is resolved.
Old uploads without a replayable intent can be discarded. A lost CAS response
must be resolved through the existing durable commit/replay identity before
reapplying edits.

An upload that completes late in a sealed generation can appear after the sweep
has listed its key range. It remains ineligible for publication and a later
sweep can collect it. Candidate keys must stay sealed after a collector crashes
or loses ownership. A worker lease can limit duplicate LIST work.

## Protect open handles and snapshots

Current per-client pin objects preserve pinned views through renewable leases,
including unlinked open files and mappings. Upload generations fence publication. They do not protect a read
already using an older root.

To preserve indefinitely idle handles without periodic renewal, use durable
root-CAS pins with explicit release. Pin admission must serialize with the sweep
cutoff. A reader either registers before the capture or starts from a source
that the active sweep protects. A pin remains in the mark inputs for the active
sweep even if it is released during marking. Release the pin when the last
dependent handle, mapping or snapshot view closes.

A crashed client can leave a durable pin behind. Removing those pins
automatically after a bounded interval requires a contract under which an
otherwise idle handle may expire and report `ESTALE`. If idle handles must
remain usable indefinitely, reclaim abandoned pins during exclusive
maintenance. Choose the abandoned-pin policy before removing reader renewals.

## Rollout and verification

The upload-generation rule must cover all code paths that publish physical
references, including snapshot restore, clone/reflink, WAL replay, fsck and GC
control writes. Require a compatible format or writer capability before
enabling online deletion under this protocol. Handle legacy untagged objects
conservatively until an exclusive migration or inventory establishes their
provenance.

Exercise both orderings of the seal CAS and writer CAS, including a delayed
request on a quiet filesystem. Cover reuse of prepared objects during rebase,
lost CAS responses, delayed uploads, simultaneous collectors, interrupted
deletes, snapshot restore, and mapped or open-unlinked files across a sweep.
