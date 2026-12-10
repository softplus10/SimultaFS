# Offline pack compaction

`simultafs compact` rewrites live slices of partially occupied data packs into
smaller packs. Stop all mounts, snapshot readers, mappings, upload workers and
other administrators before running the command. Keep them stopped until it
finishes.

```sh
simultafs compact --offline --prefix test/ --password-file /private/password
```

This command considers packs referenced by their original owner inode alone.
Hard links share that inode and remain valid. It skips packs referenced by
saved snapshots, packs shared with clones or unlinked referrers, packs whose
only remaining reference belongs to another inode, and packs without a smaller
replacement that fits the pack format. Unreachable objects are handled by
[offline GC](garbage-collection.md).

Each replacement authenticates the old records, merges overlapping live
ranges within each record, and writes the resulting ranges with fresh record
keys and a fresh pack UUID. One namespace CAS publishes the new extents and
retires the old pack reference together. File size, sparse holes, file bytes,
timestamps and hard links are preserved. The checks reject observed changes to
the catalog, namespace during a replacement, or source pack. Stopping other
clients is still required.

`--max-objects` (default 100,000) bounds each inventory. `--max-packs` (default
32) bounds replacements. If a replacement fails, earlier replacements may
already be committed. An upload whose CAS fails is eligible for offline GC.

Storage grows temporarily during compaction. Regular GC reclaims retired
packs after publication, when their retained roots and reader protections
allow it. The reported bytes saved correspond to old pack bytes minus
replacement bytes once GC has deleted the retired objects. To reclaim them
immediately, keep all clients stopped and run `simultafs gc --offline --delete`.
