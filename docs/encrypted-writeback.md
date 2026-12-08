# Encrypted persistent small-file writeback

An optional client-side queue protects accepted small-file changes across client
process crashes and batches multiple files into shared immutable S3 packs. This is
separate from rclone's server cache. Remote header v9, inode v13 and namespace v4
remain unchanged; no volume conversion is required to enable it.

```sh
simultafs mount /home/me/mnt/volume \
  --bucket my-bucket --prefix simultafs/ \
  --cache-dir /home/me/.cache/simultafs/working \
  --writeback-cache-dir /home/me/.local/state/simultafs/pending \
  --writeback-cache-mib 1024 \
  --writeback-delay-ms 2000 --writeback-batch-files 32
```

Use the same persistent queue directory and endpoint/bucket/prefix on every
restart. It must be outside the mount, separate from the staging directory, owned
by the mounting user and inaccessible to group/others. A nonblocking exclusive
file lock prevents two processes from opening the same queue. Separate devices
use separate queues and still coordinate through the ordinary namespace root CAS.
The destination identity includes endpoint URL, bucket, signing region, path style,
prefix and filesystem ID; a wrong destination or key fails authentication.

## Acknowledgements and scope

- With this option, successful writes, truncates and session attribute changes
  leaving a regular file at **64 KiB or less** persist an encrypted checkpoint
  before returning. The checkpoint contains dirty patches, final size, the visible
  baseline boundary, metadata and mutation flags. It does not fetch unchanged
  file data merely to acknowledge a write. Close queues background publication
  without taking the inode mutex or waiting for network I/O.
- Small working spools use bounded, zeroizing RAM while this option is active;
  their anonymous staging file stays empty. Larger working files continue to use
  the existing private plaintext staging mechanism. Growing past 64 KiB retains
  the last small-file checkpoint until publication succeeds; later large-file
  changes have the existing nonpersistent staging semantics. Shrinking back into
  the limit makes the current small-file generation eligible again.
- The worker stages all eligible files in a batch **before** draining a shared
  pack. Previously, each file's preparation sealed and awaited its own tiny pack.
  Fresh CREATE/SYMLINK operations no longer force another file's durable pending
  data to flush immediately. Destructive metadata operations and explicit barriers
  retain their existing flushing behavior. Indexed/busy files can use the ordinary
  individual commit path rather than joining a small-file batch.
  Files at 256 bytes or less retain the existing inode-inline representation and
  do not need a separate data-pack upload.
  A sequential application that fsyncs every file before starting the next still
  requires immediate publication and can produce one pack per file.
- Every data upload must finish before metadata publication. **fsync, O_SYNC,
  O_DSYNC, explicit synchronization and normal shutdown still wait for root CAS**;
  a durable local checkpoint alone never satisfies these barriers. Explicit
  barriers and resource pressure bypass the background coalescing delay.
- Queue files are removed and the directory synchronized only after successful
  publication, or after recovery proves that the exact intent was published.
  This is a persistent **pending-write queue**, not a retained read cache or backup.
  `--writeback-cache-mib` is a hard pending-byte bound; accepted pending records
  are never evicted to make room. Storage/quota errors are returned and latched.
  Replacing a checkpoint temporarily needs space for both complete versions.
- The feature covers live file-session writes. Private clone/import construction
  inside an unpublished namespace transaction does not create recoverable intents.
  Namespace creation itself continues to wait for its root CAS; it is not an
  offline namespace cache.

As with any fsync-backed store, power-loss durability depends on the filesystem
and device honoring sync operations. Use a persistent local filesystem supporting
directory fsync and Linux `renameat2(RENAME_NOREPLACE)`, not tmpfs. Working memory,
OS swap and process dumps are outside this queue's encryption boundary.

For rclone writeback, publication still means the S3 gateway acknowledged the root.
It does not prove that Drive has flushed it, or that a gateway without a power-loss
fsync barrier will retain it after disk loss. The client removes completed intents
at the existing S3 publication boundary; this feature does not upgrade the gateway's
durability contract.

## Local storage and encryption

Each immutable `UUID.pending` record contains a versioned `SMTFSWJ1` envelope and
a fixed XChaCha20-Poly1305 sealed region. A dedicated HKDF label,
`SimultaFS/v1/local-writeback`, derives its key from the unlocked volume master key
and filesystem ID. Authenticated data binds the local protocol version,
destination and exact record filename. `cache.meta` authenticates the directory's
identity. Neither passwords, data keys nor file paths are written in plaintext.
Filenames are random intent UUIDs; sizes and timing remain observable locally.

To checkpoint a generation, the client writes a new mode-0600 temporary record,
syncs it, renames it without replacing an existing record, then syncs the directory.
Only after that may an older complete checkpoint be removed. Parent directories
are synchronized at setup, including when the CLI created a new nested path. An
interruption leaves either the previous acknowledged checkpoint or a newer complete
one. A rename followed by a directory-sync error never authorizes retiring the
previous acknowledged checkpoint, including during a later failed attempt.
Startup authenticates all records before cleaning orphan temporary files.
The newest authenticated sequence for each inode wins; pending state is bounded
by bytes, 65,536 records and 256 KiB per encoded record.

For ambiguous publication outcomes, optional inode-body extension **0xb001** stores
`SMTFSWB1` plus the exact 16-byte intent UUID in the same root CAS as its data.
Existing clients preserve unknown optional extensions. Each new checkpoint gets a
fresh intent UUID, including after a rebase; a later generation cannot accidentally
reuse a completed generation's receipt. Internal same-process rebase keeps ordinary
mutation-history conflict detection and durably checkpoints the complete rebased
intent before attempting another publication.

## Restart and conflicts

Recovery runs after unlocking the volume and before mounting. In bounded batches:

1. Authenticate and validate local records.
2. Read a fresh pinned remote namespace.
3. If the current inode has this intent's receipt, delete the completed local
   record without writing remote data again. A later client preserving the receipt
   may already have changed the file; recovery must not overwrite that newer data.
4. Otherwise require the exact recorded baseline logical ETag and a live linked
   regular file. Restore its patches and sparse/resize semantics, batch data uploads,
   and publish through the existing read-set validation and root CAS.

A remote edit, link-count change, unlink, missing inode, invalid authentication or
unsupported record causes recovery to **stop and preserve the queue**. It does not
resurrect a path or overwrite someone else's inode. A same-inode conflict during
recovery is not silently rebased as a whole-file overwrite. Independent-inode root
contention can still rebase through the namespace protocol. Conflict-preserved
queues require explicit operator resolution; there is no automatic discard policy.
Keep the original directory intact. To inspect the remote volume separately,
mount without the queue, without writing the conflicted inode until resolving it.

Recovery requires connectivity and the volume password; this does not implement
offline mounts. Do not run an older client expecting it to discover the new local
queue, and do not clear the queue directory while acknowledged writes are pending.
The tested crash model includes SIGKILL, lost local completion acknowledgements,
upload failures, directory-sync failures, same-inode remote changes, corrupt
records and cache quotas.
It does not simulate physical host power loss or a corrupt storage controller.

## Validation

```sh
cargo test --lib volume::session::tests::persistent
cargo test --all-targets --all-features
# Existing disposable localhost MinIO bucket and S3_* credentials required:
python3 scripts/check-persistent-writeback.py \
  --binary target/debug/simultafs --password-file /private/test-password \
  --work-dir /tmp/pwb-unique-run --output /tmp/pwb-result.json
```

The FUSE check uses unique prefixes, verifies encrypted disk bytes, kills the
client before its first pack upload, remounts and checks exact recovery, then
remounts again to rule out duplicate replay. A separate mounted client advances
another inode before recovery; its commit must survive. A same-inode remote edit
must instead reject recovery without a PUT and preserve the encrypted local intent.
The check copies small files with ordinary
`cp`, explicitly fsyncs them, measures actual S3 attempts and uploaded bytes, and
checks every file after remount. `--baseline-binary` adds a matched previous-build
control. All persistent queue files are kept on the work directory's filesystem;
the test does not silently replace them with tmpfs.
