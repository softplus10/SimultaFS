# File extent and last-writer indexes

Inode v14 uses `Indexed(FileRoot)` (enum tag 2), Inline (tag 0) and flat
slice extents (tag 1). Header v11 requires the [clustered atomic namespace](atomic-namespace.md); directory payloads and metadata chunk v2 keep their encodings.
Earlier inode v1–v13 and file-index page v1–v4 are rejected.

Small files retain the flat representation. Publication promotes a file when it
exceeds 1,024 chunk references, 512 mutation groups, 2,048 last-writer intervals,
or its encoded body exceeds the clustered writer target of **1 KiB**. Indexed files remain indexed even
when subsequently truncated. Their data can still be inline up to **256 bytes**, independently of the 64 KiB
metadata-page size limit.

```
FileRoot {
  size:u64, allocated:u64,
  extents:Option<Root>, versions:Option<Root>,
  flags:[u64;6], inline:Vec<u8>,
}
Root { child:Child, height:u8 }
Child { first:u64, end:u64, count:u64, id:[u8;16], len:u32 }
Page = Leaf(Vec<Record>) | Branch(Vec<Child>)
Record { start:u64, end:u64, value:Value }
Value = Extent { object:[u8;16], record_offset:u32, chunk_offset:u32, chunk_len:u32, data:DataContext, lifetime:PackStamp } | Version(u64)
PackStamp { owner:[u8;16], birth:u64 }
```

Each tree has at most 1,000,000 records, fanout 128, height at most six, and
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

The first write/merge in a session materializes the file's extent and version
metadata into working maps. This metadata is charged to the mount's managed
memory budget before loading it. Publication compares the resulting records and
batches all changed keys into COW leaf/ancestor edits through the [shared B+Tree engine](shared-btree.md). Packing targets 16 KiB and deletion can merge changed-neighbor pages within the byte/count limits. Unchanged pages are reused;
a point edit does not upload the entire index. Writers currently read/materialize
the complete metadata index once per cold working state; writer-side lazy maps
and streaming GC remain future performance improvements. The configured memory
budget can reject an index smaller than the format maximum.

New immutable data packs and metadata revisions must upload before the namespace
root CAS. File/inode and private-index edits publish together through that one
CAS; failures retain the old committed tree. Retiring predecessor index keys is
a logical namespace edit in the same transaction. Their physical revisions/pages
remain readable to pinned roots and snapshots until [online GC](online-gc.md)
can retire them. Unpublished orphans still require exclusive offline GC.
A missing page still referenced by a committed tree is an I/O error.
Pack-reference changes and committed retirement history use the same root CAS.

## Validation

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
claim for 1,000,000-record files.
