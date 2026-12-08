# Clustered inode table proposal

Status: proposed architecture, not implemented. The namespace-v2 inline-leaf code
on this branch is an experimental comparison, not the adopted clustered table.
The production Drive volume remains unchanged. PR #11 supplies the cache/batched
READDIRPLUS baseline; comparisons must keep its cache budgets and validation TTL.

## Two indexes, one publication

A directory's name B+Tree maps names to stable inode IDs. The global metadata
radix map becomes an ordered metadata B+Tree with typed key ranges:

- `(inode, inode_id)` maps to a small encrypted inode header, ordered by the
  immutable birth-group prefix in the ID.
- `(auxiliary, existing_logical_key)` retains directory/file-index page revisions,
  the snapshot catalog and other metadata.

Thus the inode table is a contiguous key range in the global metadata B+Tree,
not attributes copied into each directory entry. The root register still names
one complete metadata-tree root plus generation/commit receipts. Both indexes
publish through one conditional PUT. A common COW B+Tree engine can serve the
global table and directory name indexes while retaining separate key/value codecs,
owner/crypto domains and logical roles. Unifying logical records is not required.

Physical pages are immutable COW objects. Every preparatory page and data upload
must complete before root publication. Conflict validation remains per logical
inode/key, including negative reads; a changed physical leaf is not itself a
logical conflict. Rebase copies the winning leaf and reapplies only our changed
keys, preserving neighboring updates. Snapshots pin the complete global tree. Offline GC marks
all reachable inode/auxiliary records and data for every retained snapshot.

## Placement is independent of encryption names

Use an immutable birth-group prefix in the inode ID (a candidate allocation is a
64-bit keyed tag of the birth directory ID plus a 64-bit random suffix). IDs remain
opaque and permanently stable. Create-only logical validation detects collisions
and retries allocation; randomness/bit allocation needs format review before
finalization. Directory aliases store the existing complete ID. Renames and new
hardlinks do not change the ID or relocate the inode. Only the inode header's
nlink/attributes and the affected directory indexes change in the same root CAS.

The inode key range orders by that ID directly inside encrypted pages. It must NOT
order by SHA-256/HMAC of the entire ID or current opaque logical key, which would
remove locality again. Preserve the existing HMAC-derived logical name as inode
AEAD AAD; introduce typed inode get/put operations instead of conflating encryption
names with index order. The generic auxiliary-key API must not silently hash inode
routing keys. Existing 128-bit IDs are not rewritten in a live volume; preserving
old randomly placed IDs during migration would need a separate placement locator
or accept weaker locality for those IDs. UUID sharing and open handles continue to identify the
same inode and require explicit integration tests. Physical S3 names remain opaque
page UUIDs, but correlated accesses and recipients of several inode IDs can expose
more grouping information than fully random placement.

Immutable decoded nodes should be shared (for example with Arc), not deep-copied
for every inode lookup. Cache lookup/LRU maintenance must scale with the configured
entry count; increasing a linear-search cache can add significant CPU cost.
Bulk attribute lookup sorts/groups requested IDs and traverses each required inode
leaf once under a pinned root; singleflight prevents duplicate cold downloads.
For files born together and a traversal/cache that reuses their leaves, the target
is O(log M + N/k) page reads, where k is occupancy. This is not a universal bound:
renamed-in files and hardlinks from many birth groups can still need O(N) leaves.
Birth grouping alone does not fix arbitrarily scattered aliases or unbounded
name-order scans with a too-small cache. Automatic relocation after rename would
require another indirection and is excluded from the initial design.

## Keep file contents outside attribute pages

Current InodeContent::Inline includes up to 64 KiB of file bytes, so packing whole
current inode objects optimizes empty files more than real 4–32 KiB files. The new
inode header must contain attributes, logical size, nlink/revision and compact
content/index references. Nonempty file content goes into shared immutable data
packs; large mutation histories, extents and extension payloads use index/blob
references too, with at most a deliberately tiny inline allowance. Large directory content
remains in the directory B+Tree. This is an inode-format change as well as an
index-format change, not just increasing an inline threshold.

Target inode leaves by encoded bytes (experiment with 8–16 KiB; keep an explicit
hard upper bound), not just inode count. COW rewriting one inode still rewrites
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

The current prototype embeds copies up to 2 KiB in authenticated radix leaves,
retains their logical revision IDs, and coalesces cold page reads. It still writes
and marks the external immutable revision copies. Therefore its read results do
not establish a metadata PUT reduction, and it adds write/storage amplification.
Its small-volume empty-file results cannot justify adopting it as the final
large-volume design. No migration or production reformat is authorized by this
proposal; any final new format must fail closed for older clients.
