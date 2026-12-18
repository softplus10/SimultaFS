# Shared immutable B+Tree

Directory names, file extents, version ranges, per-inode pack counts,
global reference counts and the metadata map use
`src/btree.rs` for page packing, batched path-copy edits, selective neighbor
merges, empty-node removal and root collapse. Each tree keeps its own records,
authenticated child summaries, codec, naming key and encryption owner.

Header v17 requires namespace v14, directory page v2 and inode v16.
Earlier headers are rejected. File-index page v5, directory root v2 and
snapshot catalog v4 retain their encodings. Existing v17 volumes with an
older RC checkpoint require an [offline rebuild](online-gc.md#upgrading-an-existing-radix-checkpoint).

## Common policy

- The wire format allows at most 128 items and 64 KiB per page. The packer
  measures each item's Postcard size and reserves 32 bytes for framing/vector
  overhead. `Spec::PACKING` selects writer sizes within those shared bounds.
- Pack reference, RC and namespace pages target 128 items / 24 KiB. File-index pages retain their
  128-item / 16 KiB target. Directory pages target 96 items / 4,032 plaintext
  bytes, reserving 64 bytes below the namespace's
  4 KiB embedded-ciphertext limit for the owning inode's chunk encryption.
  Smaller directory edits reduce repeated packing and COW preparation work.
- Bulk construction fills pages greedily. Incremental edits use the same packer
  and balance the last two groups when both can satisfy the byte/count limits.
- Deletion considers an adjacent pair only when at least one node changed and
  their combined encoded lengths fit the target. Both pages must have the same
  height and kind, and their combined item count must fit. Unrelated sparse
  siblings are not compacted.
- Empty nodes disappear. A root with one child repeatedly collapses. The owner
  maps an empty result to its existing inline/optional-root representation.
- Existing pages are immutable. New references are allocated before uploading.
  Single-child drafts retain their child until the parent/root decides whether
  the wrapper survives; discarded wrappers are never uploaded.

The target is a packing policy, not a minimum occupancy requirement. Existing
sparse pages remain valid. A single item may exceed the target if it fits the
hard page limit; current record bounds are smaller than the target.

## Code boundaries

`Spec` describes the entry key, child lower bound/address, leaf/branch view,
codec, authenticated child summary and packing sizes. It contains no storage
operations. Packing parameters change sizes; the structural algorithm is shared.

`Store` loads and validates a referenced page and stages an already prepared
page. The directory and file adapters use the owning inode key/profile. The
namespace adapter uses its volume namespace key, decoded-page cache and
bounded upload queue. File-index caching and naming-key derivation remain in
the file adapter.

`Engine` owns the common structural operations. `Change::exact` preserves the
directory's expected-entry precondition; `Change::any` applies changes whose
preconditions are checked by the surrounding file/namespace transaction.
Prepared subtree results are memoized by immutable address and change digest.
The cached original child summary is checked on reuse, including when a page
moves between a root and child position after a competing commit.

The memo retains its 4,096-entry ceiling and an estimated 16 MiB budget, including
an allowance for decoded pages and plaintext. It never becomes a second
publication cache.

## Streaming bulk construction

`Engine::build_sorted` accepts a fallible iterator in strictly increasing
key order. It packs one leaf at a time, staging each completed page and
passing only its summary to the next level. It flushes the final partial
groups from the bottom up and elides a singleton at the root. The vector
entry point uses the same builder. Working space in the builder scales
with height and group size. Adapters separately own upload and cache budgets.

A late ordering, cursor or upload error leaves the old published root intact.
Adapters must drain successful staging before publication and keep abandoned
physical uploads covered by reservations. The RC adapter also reports
retired page addresses from incremental edits to the existing GC protocol.

## Publication and reclamation

The engine stages pages but cannot publish a filesystem root. Directory/file
root descriptors are sealed into their inode revisions; the namespace-root
CAS publishes the entire write set. Every required upload completes before
that CAS. Logical-key read validation, negative reads, commit receipts and
file byte-range/ABA conflict checks remain outside the tree engine.

Retired directory/file page keys are removed through the same namespace
transaction. Pinned roots and snapshots keep their physical revisions until
retained-root online GC or offline GC can reclaim them. The engine does not delete failed-CAS preparations or shared data
packs online.

## Validation and measurement

Core tests compare multi-level edits/deletes with a map, preserve a pinned old
root, exercise byte/count packing, reject failed exact preconditions and invalid
memo summaries, and inject upload failure. Existing namespace, directory,
file-index, snapshot, fsck and GC regressions exercise the adapters.

`examples/btree_bench.rs` runs the same API workloads against each executable.
`scripts/bench-btree.py` starts a fresh loopback MinIO for every run, interleaves
candidates and records HTTP attempts, uploaded/downloaded bytes, operation
times and peak client RSS. It verifies directory contents, indexed file bytes,
truncation, namespace changes and a pinned old namespace tree.

The [initial comparison](benchmarks/shared-btree-2026-12-10.md) records mutation
savings and creation/cold-list tradeoffs with uniform 128-item / 16 KiB pages
and a 2 KiB embedded-value limit. The [policy tuning](benchmarks/btree-policy-tuning-2026-12-10.md)
keeps the engine and raises the embedded limit to 4 KiB while bounding directory
page sizes. The [namespace size comparison](benchmarks/btree-namespace-16k-2026-12-10.md)
then changes only the namespace target from 24 to 16 KiB, retaining
4 KiB embedding and the directory/file-index settings. Its repeated runs show
lower individual-deletion upload bytes with more page requests and slower
attribute/namespace scans.
The [20 KiB follow-up](benchmarks/btree-namespace-16k-2026-12-10.md#namespace-target-of-20-kib)
adds the intermediate target as a column while preserving the preceding
measurements. After comparing the targets, the namespace target returns to
24 KiB; the embedded limit and directory/file-index policies remain unchanged.

Atomic library imports now collect a batch's directory edits for one engine
application and one parent-inode publication, keeping one namespace commit per
batch and the same final parent generation. The
[batch comparison](benchmarks/batched-directory-edits-2026-12-10.md) measures
this separately from ordinary single-entry FUSE operations.
