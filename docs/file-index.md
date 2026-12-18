# File extent, last-writer and pack reference indexes

Inode v16 uses `Indexed(FileRoot)` (enum tag 2), Inline (tag 0) and flat
slice extents (tag 1). Header v17 requires the [clustered atomic namespace](atomic-namespace.md); directory payloads and metadata chunk v2 keep their encodings.
Earlier inode v1–v15 and file-index page v1–v4 are rejected.

Small files retain the flat representation. Publication promotes a file when it
exceeds 1,024 chunk references, 512 mutation groups, 2,048 last-writer intervals,
or its encoded body exceeds the clustered writer target of **1 KiB**. Indexed files remain indexed even
when subsequently truncated. Their data can still be inline up to **256 bytes**, independently of the 64 KiB
metadata-page size limit.

```
FileRoot {
  size:u64, allocated:u64,
  extents:Option<Root>, packs:Option<PackChild>, versions:Option<Root>,
  flags:[u64;6], inline:Vec<u8>,
}
Root { child:Child, height:u8 }
Child { first:u64, end:u64, count:u64, id:[u8;16], len:u32 }
Page = Leaf(Vec<Record>) | Branch(Vec<Child>)
Record { start:u64, end:u64, value:Value }
Value = Extent { object:[u8;16], record_offset:u64, chunk_offset:u32, chunk_len:u32, data:DataContext, lifetime:PackStamp } | Version(u64)
PackStamp { owner:[u8;16], birth:u64 }
```

Each offset tree has at most 134,217,728 records, fanout 128, height at most six, and
64 KiB plaintext pages. These are format/resource bounds, not verified workload
scale. `start..end` ranges and child spans are ordered and nonoverlapping;
child counts and bounds must match the authenticated page. Pages use an
`SMTFSFPG` v5 frame. Leaf and branch tags are 0/1; extent and version tags are 0/1.
Pages are encrypted with the inode's chunk key/profile and compact chunk v2
framing. Names use a key derived from the inode key with HKDF label
`SimultaFS/v1/file-index-name`, the HMAC-SHA256 chunk naming domain, a fresh allocation
ID and chunk index zero. File roots never disclose the volume naming key. No unencrypted extent manifest is added.

Extent keys are absolute logical file offsets. Gaps represent sparse zeroes and
consume no data object. Extents refer to slices of independently authenticated records in immutable UUID packs. `chunk_offset` selects source bytes;
`chunk_len` authenticates the complete source record. Overwrites split existing
references around new patch records, preserving untouched bytes without data GETs. File size
and committed allocated bytes are authenticated in the root descriptor, so stat
need not read the tree. For indexed inline data, extents are absent and allocated
size equals inline length. Large all-hole files have no extent root.

The separate version tree stores last-writer generations for byte intervals,
including intervals beyond current EOF after truncation. Six scalar versions
track EOF and explicit mode/uid/gid/atime/mtime changes. In an indexed wire inode,
the old flat `mutations` vector must be empty. There is no bounded-age history
cutoff; equal-byte edits and ABA retain the existing conflict semantics.

## Reads, writes and publication

Cold reads retrieve only the index paths intersecting their byte range and the
required chunks. Opening and stat read only the inode descriptor. Small indexed
inline data needs no extent page. Active flat/expanded sessions retain the normal
bounded prefetch behavior; a cold indexed read does not prefetch the whole tree.

Ordinary writes to non-inline indexed files track dirty ranges and staged
slices. At publication the writer fetches intersecting extent and version
paths, preserves uncovered fragments and hands the changed keys to the
[shared B+Tree engine](shared-btree.md). It uses the engine's retired page
addresses to remove old logical keys. Metadata-only updates use the scalar
generations in the root. Rebasing checks the modified intervals and the
relevant EOF and attribute generations.

## Pack reference index

A file with more than 128 extent records normally has a third private
B+Tree. It maps a full 16-byte pack ID to a positive slice count and the
pack lifetime (original owner and birth). The first 128 extents need no
separate index. Once created, the tree stays until the last extent goes
away. Inline and flat files keep their original layouts.

A write subtracts the replaced extent records and adds the surviving
fragments and new records. Cutting the middle out of one extent can leave
two slices of the original pack. Only transitions between zero and nonzero
change global ownership. The writer reads and copies the affected pack paths
with the same encryption, naming, reservation and publication rules as the
offset trees. Old pages enter the same retirement protocol. Unlink enumerates
all private page names. Clone and restore build private indexes under the
destination inode key.

Pack pages use the `SMTFSPRF` v1 frame with up to 128 rows or children.
The root and child descriptors carry inclusive first and last pack IDs,
height, total slices, page ID and plaintext length. Child ranges are
disjoint. The root's slice total must equal the extent record count.
Full hydration and offline scans verify individual counts and lifetimes
against the extents. Offline scans use a temporary SQLite table.

### Compatibility

**Upgrade every client before writing counted files.** The Postcard tag
in the old optional extent-root position is 0 for absent, 1 for the original
extent root, or 2 for an extent root followed by a pack root. Old readers
reject tag 2. No header rewrite or offline conversion is needed. Read-only
access to old files and snapshots leaves their layout intact.

A data edit on an older uncounted file can read all of its extent leaves
to seed the index. To keep promotion within the publication budget, the
writer reserves at most half of the ordinary namespace write set for the
initial pack tree. If the tree exceeds that allowance or its temporary
counts cannot be reserved during a patch, the writer can continue using
the uncounted layout and scan for membership on later edits. Existing
counted trees can grow incrementally beyond this initial build budget.

Wide edits and shrinks can still hit memory or transaction staging limits.
Mapped files, explicit full preparation, cloning and restore can still
require an expanded working copy.

Before exceeding one million records or
directory entries, upgrade every reader, writer and maintenance client.
Older clients reject larger summaries. At 2²⁷ full 8 MiB records,
the dense-file arithmetic limit is 1 PiB. Fragmentation, version
ranges, resource budgets and remote limits can reduce the usable size.
This figure is independent of the volume's inventory scan budget.

New immutable data packs and metadata revisions must upload before the namespace
root CAS. File/inode and private-index edits publish together through that one
CAS; failures retain the old committed tree. Retiring predecessor index keys is
a logical namespace edit in the same transaction. Their physical revisions/pages
remain readable to pinned roots and snapshots until [online GC](online-gc.md)
can retire them. The reservation sweep handles unpublished revisions.
A missing page still referenced by a committed tree is an I/O error.
Pack-reference changes and committed retirement history use the same root CAS.

## Validation

With 5,000 extent records initially sharing one pack and 5,000 version
groups, five cold sessions each overwrote the same five bytes. At
`0a722c0`, the fixture counted 1, 40, 40, 40 and 40 payload GETs. With the
pack tree it counted 1 on every commit. This counter excludes namespace
traversal. The small pack index fits inside a namespace page in this test.
Larger pack trees can require additional page reads. Reproduce the candidate
with `cargo test --locked --lib pack_index_cold -- --nocapture`.

Loopback tests construct files with 5,000 real encrypted records and 5,000
last-writer groups, verify bounded cold read requests, page reuse on point edits,
disjoint merge/overlap, sparse shrink/re-extension, missing pages, failed inode
publication, retry and offline GC. Codec tests cover canonical framing, bounds,
ordering, summaries and old-version rejection. Mounted checks perform 1,050
append/fsync generations, checksum the file and verify it again after GC/remount.

The 2026-11-27 run passed the full 111-test default Rust suite and six real-store
tests. Actual mounted validation completed 1,050 append/fsync generations and
verified the resulting checksum before and after offline GC/remount. These runs
used Linux 6.12 and the pinned MinIO server; the format maximum is not a benchmark
claim for 134,217,728-record files.

See the [cold edit and GC measurements](benchmarks/index-and-gc-scale-2026-12-17.md) for the tested workloads and limitations.
