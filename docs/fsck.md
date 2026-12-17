Current format uses [atomic namespace publication](atomic-namespace.md), so crashes
do not produce partial rename/rmdir/link states. The checks below remain useful for
corruption, manual edits and validation. Repairs commit together through the root CAS.

# Offline namespace check and repair (`fsck`)

`simultafs fsck` inspects a volume's live namespace tree and can repair
invalid namespace state while all clients are stopped.

The checker detects corruption or manually introduced invalid states:

- references to retired or missing directories/inodes
- duplicate directory parents or mismatched entry kinds
- drifted link counts

Without repair, dangling deleted-directory references and doubly-linked
directories cause [offline GC](garbage-collection.md) and
[offline snapshots](offline-snapshots.md) to abort before modifying storage.

## Commands

Read-only consistency check (modifies nothing; exits non-zero if any issue is found):

```sh
simultafs fsck --prefix test/ --password-file /private/password
```

Read-only checks observe one immutable metadata-root snapshot and check pack
presence and record bounds. Use [`simultafs scrub`](scrub.md) to authenticate
packed data. All repairs require stopping writers and collectors.

Offline repair (stop ALL mounts, mappings, uploaders, GC, and snapshot jobs first):

```sh
simultafs fsck --prefix test/ --password-file /private/password --offline --repair
simultafs gc --prefix test/ --password-file /private/password --offline --delete
```

## Repair rules and limits

- **Exclusive offline assertion**: `--repair` requires `--offline`. Before writing
  any repairs, `fsck` re-lists the full S3 prefix and aborts with a conflict error
  if the inventory changed since the initial scan. This is a fail-closed guard,
  not a distributed lock.
- **Deterministic traversal**: Directories are walked breadth-first from the volume
  root in strict name order. When a directory is referenced twice, the first
  canonical path is kept and the duplicate reference is removed.
- **Incomplete traversal**: If a directory payload or inode cannot be read,
  `fsck` reports the failure and skips all link-count checks and repairs for that
  run. Independently verified namespace repairs may still proceed.
  File index or data-pack errors alone do not prevent link-count repair when the
  namespace traversal is complete. Resolve the reported errors and re-run `fsck`
  to check link counts.
- **Kind mismatches**: An entry's kind is corrected to match its authenticated
  inode, preserving the entry and traversing any directory subtree.
- **Data preservation**: `fsck` never deletes data packs or snapshot objects.
  Missing index pages or missing/out-of-bounds data packs are reported as
  unrepairable issues rather than silently truncating files.
- **Reclamation**: After `--repair` removes broken entries or clears retired
  directory pages, run `simultafs gc --offline --delete` to reclaim any
  unreferenced inodes or data packs.
- **Inventory bound**: `--max-objects` defaults to `1,000,000` (matching `gc` and
  `snapshot`) and aborts before writing if exceeded.
