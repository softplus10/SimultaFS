# Clustered inode table implementation

Status: implemented on `codex/clustered-inode-btree` for disposable-volume testing.
Header v11, inode v13 and namespace v6 are a breaking format, with no migration.
The production Drive volume remains unchanged. PR #11 (`1d06e46`) is the
cache/batched READDIRPLUS baseline; comparisons retain its byte budgets and TTL.

## Two indexes, one publication

A directory's name B+Tree maps names to stable inode IDs. The global metadata
map is an ordered metadata B+Tree with two logical key ranges:

- `(inode, inode_id)` maps to a small encrypted inode header, ordered by the
  immutable birth-group prefix in the ID.
- `(auxiliary, existing_logical_key)` retains directory/file-index page revisions,
  the snapshot catalog and other metadata.

Thus the inode table is a contiguous key range in the global metadata B+Tree,
not attributes copied into each directory entry. The root register still names
one complete metadata-tree root plus generation/commit receipts. Both indexes
publish through one conditional PUT. The indexes retain separate codecs and encryption/owner domains.
`storage/metadata_tree.rs`, `volume/directory_index.rs` and `volume/file_index.rs`
adapt their records and storage to the [shared B+Tree engine](../shared-btree.md).
The common engine handles splitting, selective merging, COW preparation and root
collapse; neither index duplicates inode attributes in directory entries.

Physical pages are immutable COW objects. Every preparatory page and data upload
must complete before root publication. Conflict validation remains per logical
inode/key, including negative reads; a changed physical leaf is not itself a
logical conflict. Rebase copies the winning leaf and reapplies only our changed
keys, preserving neighboring updates. Snapshots pin the complete global tree. Offline GC marks
all reachable inode/auxiliary records and data for every retained snapshot.

```mermaid
graph TD
  Root["namespace/root: one CAS"] --> Global["Global metadata B+Tree"]
  Global --> Inodes["Inode leaves: ID → encrypted header"]
  Global --> Auxiliary["Auxiliary keys → directory/file-index revisions"]
  Inodes --> Dirs["Each directory: name → stable inode ID B+Tree"]
  Inodes --> Files["File content: chunks/index → immutable packs"]
```

## Placement is independent of encryption names

Each new inode ID contains a 64-bit HMAC tag of its birth directory ID plus a
64-bit random suffix. The HMAC domain includes the filesystem ID. IDs remain
opaque and permanently stable. Ordinary creation retries create-only collisions
up to eight times; clone/restore operations fail safely rather than overwrite an
existing ID. The suffix has 64 bits of randomness *within each birth group*, not
the 128-bit entropy of the previous allocator. Directory aliases store the existing complete ID. Renames and new
hardlinks do not change the ID or relocate the inode. Only the inode header's
nlink/attributes and the affected directory indexes change in the same root CAS.

The inode key range orders by that ID directly inside encrypted pages. It must NOT
order by SHA-256/HMAC of the entire ID or current opaque logical key, which would
remove locality again. Preserve the existing HMAC-derived logical name as inode
AEAD AAD; the storage route is `<prefix>~inode:<32hex ID>:<64hex HMAC>`, whereas AEAD
continues to use `<prefix><64hex HMAC>`. Only the authenticated B+Tree sees the
route. External revision filenames retain just the HMAC and revision UUID, so
raw IDs and birth groups do not leak in physical S3 names. Auxiliary keys retain
their existing ordering. Existing 128-bit IDs are not rewritten in a live volume; preserving
old randomly placed IDs during migration would need a separate placement locator
or accept weaker locality for those IDs. UUID sharing and open handles continue to identify the
same inode and require explicit integration tests. Physical S3 names remain opaque
page UUIDs, but correlated accesses and recipients of several inode IDs can expose
more grouping information than fully random placement.

Immutable decoded nodes should be shared (for example with Arc), not deep-copied
for every inode lookup. Cache lookup/LRU maintenance must scale with the configured
entry count; increasing a linear-search cache can add significant CPU cost.
Existing batched READDIRPLUS traverses stable IDs under a pinned root. Shared
decoded nodes and singleflight reuse each leaf across these lookups; the current
implementation does not sort the entire directory by inode ID first.
For files born together and a traversal/cache that reuses their leaves, the target
is O(log M + N/k) page reads, where k is occupancy. This is not a universal bound:
renamed-in files and hardlinks from many birth groups can still need O(N) leaves.
Birth grouping alone does not fix arbitrarily scattered aliases or unbounded
name-order scans with a too-small cache. Automatic relocation after rename would
require another indirection and is excluded from the initial design.

## Keep file contents outside attribute pages

Regular-file `InodeContent::Inline` now holds at most **256 bytes**. Larger files
use existing shared immutable data packs and compact chunk/index references.
Publishing promotes extent/history metadata to the file index when the encoded
body exceeds 1 KiB; optional large extensions can still spill the complete inode
revision. Name lists larger than 512 encoded bytes use the existing directory
B+Tree. Symlinks retain their prior payload bound. The namespace leaf embeds
ciphertexts up to 4 KiB; larger revisions use external objects. Attribute reads
therefore avoid downloading 4–32 KiB file contents.

Leaves and branches target 24 KiB by measured Postcard item size plus framing
reserve, with at most 128 items and a 64 KiB hard wire limit. Branches contain at most 128 children with authenticated
first/last-key bounds and child height. Deletes merge compatible neighbors and
collapse single-child roots. COW rewriting one inode still rewrites
its leaf and path. A B+Tree improves locality, not write-amplification by itself.
Batch nearby mutations where fsync semantics permit it. Snapshot/GC-retained bytes
and forced single-file fsync costs must be acceptance criteria.

## Comparison and adoption criteria

Compare (A) PR #11 baseline, (B) hash-radix inline prototype, and (C) clustered inode
B+Tree with separated content. Keep root TTL, cache byte budgets, network delay,
concurrency and durability constant; a separate 128-entry-cache control can show
the cache-only effect.

Measure 300/1,000 foreground files, empty and 4/32 KiB inline-content files plus
extent-backed files, with 0/10,000/50,000 background inodes. Include renamed and
cross-directory hardlinked targets. Record cold/repeated list names and attributes,
GET counts by root/page/revision/data, transferred bytes, latency, CPU and peak
memory. For writes, record PUT counts/bytes, root conflicts, and physical bytes
retained before GC after repeated metadata changes and fsync, including snapshots.

The initial v8/namespace-v3 implementation retained duplicate external copies.
Header v9/namespace v4 instead treats embedded bytes as canonical, with cache-miss
reads tied to the pinned tree. External spills retain one immutable object.
Draft planning avoids uploading intermediate merge pages, unrelated sparse siblings
and collapsed one-child wrappers. The initial 16 KiB target was retained after an 8 KiB control; smaller pages saved
more bytes but increased first-list GETs. Physical identity, not root/child position,
controls prepared-node reuse after CAS conflicts, with child bounds still checked.
The old prototype results are in [the historical benchmark](../benchmarks/packed-inode-prototype-2026-12-08.md).
The new implementation rejects older formats. No migration or production
reformat is performed.

## Observed cost before adoption

Initial disposable-MinIO comparisons reduce first attribute-scan requests from
773 to 18 for 300 files plus 10,000 background files. A separate 300-file FUSE
creation workload uses the same 300 root commits but uploads about five times
as many bytes and retains about six times as many bytes before GC. Early directory
indexing and copying embedded inode headers both contribute. This is a read/write
tradeoff, not an overall performance win. See the
[measured workloads](../benchmarks/clustered-inode-btree-2026-12-08.md).

The [write-amplification follow-up](../benchmarks/metadata-write-amplification-2026-12-08.md)
measures canonical embedded values, deferred COW planning and the 16 KiB target.
Removing namespace indirection for already immutable auxiliary pages remains future
work and would require separate GC/failure/consistency validation.
