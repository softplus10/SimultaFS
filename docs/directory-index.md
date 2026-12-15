# Encrypted directory index

Small directories retain the existing `SMTFSDIR` v1 sorted inline payload, at
most 1,024 entries and 64 KiB encoded at the wire level. The clustered writer
promotes name lists above **512 encoded bytes** to an immutable B+tree, keeping
the directory inode header small. Names remain UTF-8 and 1–255 bytes.

The directory inode still uses inode v16 with Inline content. A `SMTFSDIR` v2
root descriptor replaces the v1 payload for indexed directories:

```
Root { child: Child, height:u8, entries:u64 }
Child { first:String, page:PageRef }
PageRef { id:[u8;16], len:u32 }
```

`first` is the subtree's minimum name. Height zero identifies a leaf root.
The current policy bounds a directory to 1,000,000 entries and height to six.
This is a format/resource limit, not a benchmark claim for that scale.

Each page has a `SMTFSDPG` v2 frame containing a fixed-tag Postcard enum:
`Leaf(Vec<Entry>)` (tag 0) or `Branch(Vec<Child>)` (tag 1). Leaves and branches
contain 1–128 items in strict name order, with a 64 KiB plaintext cap. Reference
lengths, depth, name ordering and total listing counts are checked. Listing also
rejects repeated page IDs. Empty directories use the v1 inline payload.

Pages use the inode's chunk encryption key/profile and chunk v2 AEAD framing.
Their S3 names use the header's secret naming configuration, a fresh random
128-bit allocation ID per page and chunk index zero. AAD binds the filesystem,
logical metadata key, profile and plaintext length. The immutable namespace
revision path is separate from that encryption name. Neither names nor plaintext
page indexes are published outside encryption.

## Publication and concurrency

Lookup reads only the root-to-leaf path. Entry insertion/removal copies the
affected leaf and its ancestor path into new immutable objects; overfull pages
split. Empty pages are pruned and a root with one remaining child collapses.
The [shared engine](shared-btree.md) uses directory packing parameters of 96
items and 4,032 plaintext bytes. A 64-byte encryption reserve keeps new pages
within the namespace's 4 KiB embedded-ciphertext limit. The on-disk cap remains
128 items / 64 KiB. Deletion selectively merges changed-neighbor boundaries
within the writer limits; unrelated sparse siblings are not compacted.

New pages and directory inode revisions are staged in the same [namespace
transaction](atomic-namespace.md). A single namespace-root CAS publishes every
parent and link-count change, including cross-directory rename. Retired physical
metadata remains available until exclusive offline GC.

Full directory listing remains O(number of pages). FUSE directory handles use
bounded name cursors and read at most 128 entries per batch; the bulk Volume::list
API still materializes the entry list for callers that request it. A bulk directory replacement rebuilds an index;
ordinary namespace callbacks use path edits. There is no interrupted-operation
recovery or online orphan sweep. Unpublished pages and failed cleanup can leak
objects; an [offline collector](garbage-collection.md) can reclaim them.

## Compatibility

Header v13/inode v16 require a fresh volume. Directory payload v1/v2 and file-index
payloads retain their encodings; directory page v2 and namespace v10 require the new client.
