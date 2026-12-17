# Experimental S3/FUSE volume

The `format` and `mount` commands connect the existing encrypted header,
inode and compact chunk formats to real S3 object operations. `mount_test` retains the
old read-only development scaffold. This is a filesystem prototype, not a full
POSIX implementation or a production NAS.

The separate [`clone SOURCE DESTINATION`](copy-on-write.md) command creates
whole-file COW copies of committed data in the same volume. It uses private
inode keys and index pages with shared immutable data records. FUSE reflink and
range-copy operations are not implemented by this first clone command.

## Local MinIO setup

The validation used MinIO's pinned upstream source tag because its old public
container images and binary download were unavailable in this environment:

```sh
go install github.com/minio/minio@RELEASE.2025-04-22T22-12-26Z
# Set test-only MINIO_ROOT_USER and MINIO_ROOT_PASSWORD privately first.
"$(go env GOPATH)/bin/minio" server /private/disposable-minio-data \
  --address 127.0.0.1:19000 --console-address 127.0.0.1:19001
```

Use the same values for `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY`, set
`S3_ENDPOINT_URL=http://127.0.0.1:19000`, `S3_REGION=us-east-1`,
`S3_FORCE_PATH_STYLE=true` and a disposable `S3_BUCKET`. Initialize once with
`format --create-bucket` before running the tests below. Go source builds identify
the binary as DEVELOPMENT.GOGET; the pinned tag identifies the source version.

## Run against a disposable S3-compatible bucket

Supply provider-issued credentials only through `S3_ACCESS_KEY_ID` and
`S3_SECRET_ACCESS_KEY` (optional `S3_SESSION_TOKEN`). No AWS credential chain.
Configure `S3_BUCKET`, `S3_ENDPOINT_URL`, `S3_REGION`, `S3_FORCE_PATH_STYLE` as for
`s3 check`. A prefix names one volume and must end with `/`.

Omit `--password-file` for hidden input on the controlling terminal. `format`
asks for the new password twice; `mount` and `gc` ask once. `change-key`
asks for the current password and asks for the new password twice, unless the
respective `--password-file`/`--new-password-file` is supplied. `SIMULTAFS_PASSWORD_FILE`
also selects file input. A process with no controlling terminal must supply the
file options; redirected stdin is not used for password input.

```sh
# For unattended use, prepare a private password file outside the repository.
cargo build --release --locked
target/release/simultafs format --password-file /private/password --prefix test/
mkdir -p /tmp/simultafs-mount
mkdir -p -m 700 /private/simultafs-cache
target/release/simultafs mount /tmp/simultafs-mount \
  --password-file /private/password --prefix test/ \
  --cache-dir /private/simultafs-cache
# In another terminal: write files, fsync, read them, then unmount.
fusermount3 -u /tmp/simultafs-mount
```

`--cache-dir` holds plaintext staging data, so it must be a real directory (not
a symlink) owned by the current user with no group or other permissions. A
missing directory is created with mode `0700`; an existing one is never
`chmod`ed. A cache directory created by an earlier release (typically `0755`)
is rejected until you run `chmod 700` on it.

`format` refuses an existing header and never overwrites a volume. The optional
`--create-bucket` flag explicitly creates a bucket for test/development setup;
it is not accepted by `mount`. It uses the simple CreateBucket request suitable
for MinIO/us-east-1, not AWS location-constraint provisioning in other regions.
Mounting selects the sole keyslot automatically; with multiple slots,
`--slot UUID` selects the one to unlock. A password file is interpreted as bytes with
one trailing LF and optional preceding CR removed; empty passwords are rejected.
`change-key --prefix test/ --password-file /private/old-password
--new-password-file /private/new-password` replaces that slot with one exact
header CAS. It preserves the master key, naming keys, file objects and other
slots; existing mounts remain usable. A competing header edit is reported as a
conflict, not silently overwritten. Old cached headers/master keys are not revoked.

Writer policy: `--chunk-size` controls the AEAD/read record size, defaulting to
8 MiB (64 KiB–64 MiB). `--pack-size` controls the plaintext target per object
(default 32 MiB, minimum chunk size, maximum 8 GiB). Above 64 MiB, see
[large direct packs](data-packs.md#large-direct-packs) for spool sizing
and conditional multipart requirements.
Record sizes above 32 MiB require an explicit larger `--pack-size`. Packs
hold at most 1,024 records. Partial packs stay open across writes and flush at
commit/fsync or when upload slots or memory require progress. The target does
not guarantee full packs; memory pressure waits for running uploads first.
Both flags are accepted by `format` and `mount`, and neither is persisted as a per-file maximum. Existing variable-size
records remain readable with a different writer policy. `--parallelism` defaults to 8 (1–32),
bounding each file upload queue and download batch. `--threads` defaults to 8
FUSE workers (1–64). The shared SDK client pools HTTP connections. Uploads use
shared byte buffers rather than cloning entire ciphertext payloads for retries.
The production client explicitly uses standard SDK retries (at most three
attempts). `--timeout-seconds` defaults to 120 and bounds each S3 operation,
including its retries, rather than a whole file copy. Increasing this setting
cannot fix a sustained outage or inadequate upload bandwidth. Failed PUT logs
include the request class, byte count, elapsed time and SDK error. A failed
immutable create cannot grant ownership, even when the bytes match.

File creation reuses the parent read for setgid inheritance and the initial
name check, and builds the CREATE reply from the newly published inode. This
saves two sequential metadata GETs per regular-file creation. Directory listing
supports READDIRPLUS/AUTO when offered by the kernel: up to eight child inodes
are read in parallel and returned with their attributes, avoiding a separate
parent lookup for each child. Normal READDIR remains available. READDIRPLUS
attributes and entries, and ordinary directory lookup/getattr replies, have a
one-second TTL so the immediately following stat can reuse them and repeated
path traversal need not reload every ancestor. Other replies retain zero TTL. Remote directory metadata may
therefore remain old for that interval. This does not change the ETag publication
rules. Small-file operations still pay for individual S3
metadata requests and commits, so local-disk latency should not be expected.

For a disposable-bucket transfer regression, run:

```sh
python3 scripts/check-transfers.py --binary target/release/simultafs \
  --password-file /private/password --work-dir /tmp/simultafs-transfer-check
```

This creates a unique volume, writes a 1 GiB file without an explicit fsync,
creates 171 mixed small files, drains the mount process on unmount, remounts, and times a cold listing with
attributes, and verifies all file hashes. It leaves its isolated volume prefix
in the test bucket; it does not operate on an existing mounted volume. Local
MinIO timings do not predict provider latency or prove an R2 timeout is resolved.

Before asynchronous close was introduced, the release build passed this close-only 1 GiB/171-file regression with full
remount/hash verification on local MinIO. A separate counting HTTP proxy test
with 40 files reduced cold enumeration-plus-stat GETs from 298 with zero TTL
to 51 with the directory/READDIRPLUS one-second TTL. These request counts are
local proxy results, not R2 request counts.

That synchronous-close release build also passed a separate isolated R2
1 GiB/171-file copy, remount and complete hash verification. The observed timings were
124.6 seconds for the large-file write including close, 379.1 seconds for the
171 mixed small-file writes including close, and 16.6 seconds for cold
enumeration with attributes. This was one run, without a pre-change R2 baseline;
it proves that workload completed, not that all provider timeouts are fixed.
Per-file metadata round trips remain a substantial small-file bottleneck.

See [resource budgets](resources-and-usage.md) for mount-wide memory, spool,
S3 request and inode-registry limits.

## Supported behavior

- Nested directories with encrypted inline entries or immutable B+tree pages.
- Create/open, read/write, partial overwrite, truncate, sparse zero-filled gaps,
  unlink (including open files), rename/replacement, rmdir, hard links, symlinks,
  directory listing, explicit fsync, asynchronous close and remount persistence.
- Small files inline in inodes, larger files stored as independently encrypted
  records in immutable shared [UUID packs](data-packs.md). Separate derived keys
  for inode bodies and data.
- Read/private/shared memory mappings and msync; see the
  [mapping contract](memory-mapping.md). S3 mounts require a Linux kernel
  advertising FUSE `DIRECT_IO_ALLOW_MMAP`.
- Ordinary reads/writes use FUSE direct I/O; mapped pages are kernel-managed.
  Handles in one mount share an inode working state/spool, so local writes,
  truncate and metadata changes are visible across separate opens and hard links
  before fsync. Different mounts retain independent states. A chunk 404 reloads
  the latest inode, preserving nonconflicting local changes. A reclaimed detached
  view can report ESTALE. Cached and snapshot bytes can remain old.
  Opens validate clean local states and join dirty states without losing local data.
  Attribute/entry TTL is zero except for one-second READDIRPLUS and directory
  lookup/getattr replies.
- Local staging uses anonymous mode-0600 files outside the mount; plaintext spool
  contents consume local disk while handles or pending writeback retain them. File names are
  immediately unlinked; completed closed sessions release the spool. Process exit
  releases remaining local spool files. Local
  OS page cache may retain plaintext in memory; this is not a remote encrypted cache.
- Uploads are bounded and concurrent; downloads prefetch up to four adjacent old
  chunks for a read range. CPU encryption runs in Tokio blocking workers.

## Commit and conflict behavior

`write()` acknowledges local buffering and queues complete append chunks for
background encryption/upload. `fsync()` seals the remaining short tail, waits for
uploads (`If-None-Match:*`) and publishes the inode using its original ETag
(`If-Match`). A committed partial tail is preserved on later append. Existing
regions are rewritten with COW when overwritten. The per-file mutex defines the
fsync generation boundary; later writes to that file wait for the barrier.
Close queues background publication and returns without waiting for S3. The queue
retains closed dirty sessions and failures. Explicit fsync waits for publication;
normal unmount drains queued work and reports failures in the mount-process exit
status. See the writeback contract for the Linux FUSE unmount/syncfs limitations.
SIGINT, SIGTERM and SIGHUP use the same orderly unmount and drain path. Optional
`--auto-unmount` adds crash cleanup via fusermount and requires `--allow-root` or
`--allow-other`; the default remains owner-only. `--shutdown-timeout SECONDS`
optionally bounds the whole shutdown, including open-handle waits, and forces a
nonzero exit on expiry. It may discard uncommitted data; the default waits without
a forced-exit deadline. See the writeback contract for service-manager timing.

See the [writeback contract](writeback.md) for precise acceptance, publication,
backpressure, error and close semantics. Chunk sizing is a writer policy, not free
small-write performance. Unreferenced uploads can be reclaimed by the
[offline collector](garbage-collection.md).

Stale cross-client writers merge disjoint byte ranges, including within one chunk.
Overlapping writes (including equal-byte writes) and competing append size changes
return `EAGAIN`. Staged changes and failures remain in the mount even after the
last handle closes; reopening joins them. An unmergeable generation is not discarded
or relocated automatically. Applications should use explicit fsync to observe
conflicts. Already-known errors can also be reported by close. No application file lock or cross-client atomic append is provided.

With `mount --writeback-dir DIR`, use [writeback list, export and recover](writeback.md#export-and-recover-a-conflict)
to save a conflicting local version and recover it to a new file. Orderly
shutdown also attempts to export outstanding conflicts.

Directory insert/remove operations reload the latest parent and retry ETag CAS
up to 16 times, preserving independent entry edits. New inode objects are staged
before linking their directory entry. The history receipt resolves an uncertain
namespace CAS. Losing the reply to an immutable PUT can leave an orphan and
require a fresh upload. The code does not promise recovery of
operations after a client process crash.

## Directory payload v1

A directory inode has kind=2 and Inline content containing a canonical framed
Postcard `Directory { entries: Vec<Entry> }`. Magic `SMTFSDIR`, version=1, standard
16-byte prefix. `Entry { name: String, id:[u8;16], kind:u8 }`. Names are UTF-8,
1–255 bytes, exclude `/`, NUL, `.` and `..`; entries sort strictly by name.
At most 1,024 entries and 64 KiB encoded fit inline. Larger directories promote
to the [directory v2 B+tree](directory-index.md), currently bounded to 16,000,000
entries. Names and IDs remain encrypted in the inode or its pages. There are no
unencrypted S3 filename manifests. Ordinary edits and same-directory rename
copy affected paths and publish one directory inode CAS.

## Deliberate limits

Numeric uid/gid, mode, basic timestamps, chmod/chown and utimes are supported.
See [concurrency and metadata](concurrency-and-metadata.md) for the exact merge,
append, polling and DAC rules. `--inode-poll-seconds` defaults to five seconds;
`--allow-other` explicitly enables other local users while retaining kernel checks.
`--allow-root` permits only root and the mount owner and conflicts with `--allow-other`.
Rename, rmdir, hard links and symlinks are supported as described in
[atomic namespace transactions](atomic-namespace.md). Linux `user.*` extended
attributes on regular files and directories are stored in the encrypted inode.
The encoded user map is limited to 16 KiB per inode. Attributes follow
hard links and survive snapshots and remounts. Linux POSIX access ACLs participate
in kernel permission checks. New children inherit the directory default ACL
subject to the requested mode. Each ACL holds up to 256 entries. chmod updates
the access mask. Mounts require POSIX_ACL and DONT_MASK kernel capabilities.
Header v17 requires a fresh volume and compatible clients on every mount.
Other xattr namespaces and fallocate are unsupported. Cross-directory rename
uses the namespace-root transaction. Mounts support whole-file flock.
[Online GC](online-gc.md) reclaims eligible packs and unlinked inodes after
retention. The reservation sweep collects abandoned uploads. Late arrivals
can require [offline collection](garbage-collection.md).
Link counts are not a reclamation authority after partial failures.
Sparse holes create no data objects. Large files use the [extent/version trees](file-index.md);
logical size is bounded by i64::MAX and each tree by 134,217,728 records.
[Local budgets and s3 usage](resources-and-usage.md) bound managed resources and
report current stored bytes without a shared write counter. `statfs` reports a
fixed virtual capacity; rollback protection, encrypted local cache, key rotation
UI and sharing service are not included.

## Validation and benchmark

```sh
# Existing disposable bucket and credentials required:
cargo test --locked --test volume_minio -- --ignored --test-threads=1
python3 scripts/bench-s3-fuse.py --binary target/release/simultafs \
  --password-file /private/password --work-dir /tmp/simultafs-test \
  --output /tmp/simultafs-results.json --benchmark --large-mib 10240
cargo run --release --locked --example s3_bench -- --mib 1024 --jobs 8
```

The Python runner creates a unique volume prefix and three actual FUSE mounts,
checks correctness, stops all clients for offline collection, and verifies reads
after remount. Reachable objects remain for inspection. Use a disposable bucket. Benchmarks include
write staging **and remote fsync**, checksum-verified reads after remount, warm
open-handle reads, shared-directory small-file creation, random 4 KiB overwrite
with fsync, and three-client writes. Warm reads use the local spool; remounted
reads clear client caches but not MinIO's OS cache. The direct S3 baseline includes
SDK/checksum overhead and verified object reads, without FUSE or encryption.

The manual `S3 and FUSE integration` GitHub workflow builds a pinned MinIO source
tag and runs real-store tests plus mounted correctness checks. It runs separately
from default CI, whose real-S3 tests are explicitly ignored without a service.
