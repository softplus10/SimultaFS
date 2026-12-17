# File writeback contract

This document fixes the current write/fsync/append/error/close contract. The selected [concurrency and metadata policies](concurrency-and-metadata.md)
extend this contract. See [namespace transactions](atomic-namespace.md) and
[online reclamation](online-gc.md) for publication and garbage collection.
Inode v16 stores ownership, permissions and timestamps.

## write

By default, ordinary successful `write()` means the bytes are accepted into the client's
anonymous plaintext spool. It does not promise remote durability or publish a new
inode version. New append data is sealed into immutable snapshots as complete
writer-policy-sized records become available. Records accumulate across write
calls in a pack. Full packs start encryption and create-only S3 PUTs in the
background while subsequent writes proceed; barriers or resource pressure also
flush partial packs.

With optional [encrypted persistent writeback](encrypted-writeback.md), accepted
file-session mutations leaving files at 64 KiB or less first sync an encrypted
local checkpoint. Small working spools use RAM, and complete small-file records
wait for the shared batch/barrier rather than uploading per file during write.
Startup recovers the local queue before mounting. The fsync publication boundary
below remains the same; files outside this opt-in scope keep the default behavior.

The per-file upload window is bounded by `--parallelism`; a full window applies
backpressure before taking another chunk snapshot. Snapshot data is owned by the
upload task, so a later overwrite cannot mutate bytes already being encrypted or
sent. An overwrite clips or splits the snapshot references; untouched slices remain
reusable, including when the upload is still in flight. An object with no remaining
references can remain orphaned if it was never committed. Existing-region overwrites remain
buffered until fsync; only changed bytes become new encrypted records, with
unaffected slices preserved in the next inode. A volume-local writer packs dirty
records together, including concurrent submissions from different inodes. See
[UUID data packs](data-packs.md) for flush policy and per-record format.

The spool retains accepted uncommitted bytes locally. Managed
[resource budgets](resources-and-usage.md) bound resident spool ranges and buffers.
Clean committed ranges can be evicted; unpublished dirty data is preserved. There
is no crash recovery of uncommitted writes without the persistent option. Reads and local spool writes may fail directly. A failure
discovered after bytes were buffered is latched for fsync and already-known close errors, even
when the corresponding write returned its accepted byte count.

`O_SYNC`/`O_DSYNC` writes invoke the commit barrier before returning, preserving
the stronger synchronous-write behavior.

## fsync and write generations

The FUSE adapter serializes operations using a per-inode working-state mutex
within each mount. The fsync cut is the moment it acquires that mutex: all
previously accepted writes through any local handle belong to its generation.
A competing local write waits and enters the next generation after the barrier
completes. Independent opens and hard-link aliases share data, size, attributes
and spool; FD offsets/flags remain kernel-managed. Different inodes progress
independently. Different mounts retain independent working states and synchronize
through inode CAS/merge. An fsync through any local handle commits the shared inode's pending generation,
including data accepted through another handle. Close only schedules that work.
This implementation does not accept concurrent later writes into another buffer
while that inode's fsync is waiting.

For mapped writes, Linux drains the relevant dirty pages before sending FUSE
fsync. The adapter's mutex boundary includes the page writes it has accepted;
dirty pages still held only by the kernel are not yet spool writes. See
[memory mapping](memory-mapping.md) for MS_SYNC, partial ranges and conflicts.

For a successful fsync:

1. Seal any remaining short regions, including an incomplete append tail.
2. Await the generation's background uploads and newly sealed chunks.
3. Reject the generation if any upload/preparation failed; do not publish references
   to missing or uncertain uploads.
4. Publish the encrypted inode with its original ETag using `If-Match`.
5. Return success only after the inode publication succeeds.

Uploaded but uncommitted chunks do not become filesystem-visible through the old
inode. An fsync on an unchanged, error-free session performs no new publication.
Small inline files publish their bytes in the inode without separate data chunks.
An fsync success relies on the object store honoring its successful PUT contract;
local tests cannot establish a remote provider's storage durability guarantees.

## Retired chunks and stale sessions

Data packs may be referenced by multiple inodes. Runtime commits never delete
them, even when the committing inode no longer references any record in a pack.
Online GC uses reference counts and protected generation intervals to reclaim
retired packs. A separate reservation sweep collects abandoned uploads.
Dead records within a live pack remain stored until future compaction.

Pack UUIDs are never reused. A stale writer must rebase on the latest inode
after a failed CAS; it cannot restore references from its old baseline. Mutation
history detects overlaps and ABA without fetching old data. Private file-index
pages excluded by the actual successful CAS predecessor may still be retired.

Old open snapshots can read retained data packs. A data GET returning 404 reloads the
inode and retries against its new references, with bounded retries. A clean
session replaces its entire spool/cache and adopts the new size, holes and
metadata. A dirty session checks conflicts and reapplies only its local writes,
resize and explicit attributes to the latest version. Conflicts preserve local
changes and return EAGAIN. Upload errors remain latched across refresh.

Internal sealing reads use one baseline; if a chunk disappears, the commit
rebases the whole generation. If a missing chunk is still referenced by the same
current inode ETag, the operation returns an I/O error instead of repeatedly
reloading or substituting zeroes. Missing inodes remain distinct from missing
chunk data. Cached/inline data can remain old until close or a refresh; no stable
snapshot or whole-file version consistency across separate reads is promised.
Within one mount, refresh replaces the state seen by all handles of that inode.
New opens validate clean working states, while dirty states preserve accepted
local changes and latched errors for the next commit barrier.

## Append after a partial fsync

Committed chunk references remain immutable regardless of whether the last chunk
reached the writer's target size. Pure append starts a new chunk; it does not
fill or rewrite that last committed chunk:

```
write 3 MiB -> fsync -> [3 MiB]
append 2 MiB -> fsync -> [same 3 MiB] [new 2 MiB]
append 8 MiB -> background PUT -> fsync -> [same 3 MiB] [same 2 MiB] [new 8 MiB]
```

Inline files can transition to chunked storage. Explicitly overwriting an old
region uploads only the new bytes and splits its immutable references into slices.
No old data GET is needed for chunked overwrites. Small files stored inline still
publish their complete inode body. This is per-client sequential append behavior, not a new
cross-client atomic `O_APPEND` or same-file merge guarantee.

Frequent small fsyncs create many small references. Files promote into an
[encrypted extent tree](file-index.md), bounded to 134,217,728 extent records and the
configured managed-memory budget. No minimum stored chunk size was introduced.

## Errors and retry

The file commit loop handles a definitive upload epoch rejection before the
writeback queue records a failure. It retains the dirty spool, stages fresh
packs for expired ranges and retries publication within the same barrier.
A batched commit can split into individual retries. Each session keeps its
open packs. A replacement PUT failure follows the usual error path below.

Background encryption/PUT and inode commit errors remain latched in the mount-local
writeback queue. An fsync first reports a previously unobserved background failure;
a subsequent explicit fsync can retry. Another close does not retry that failure.
The barrier drains its upload tasks, including obsolete snapshots, and reports
failure without publishing a new inode. After the error has been observed, an
explicit retry can upload missing regions from the preserved local spool and
reuse successful snapshots. An inode publication error leaves staged chunks available. A stale CAS can
rebase disjoint byte ranges against the latest snapshot; conflicting data,
append size changes and conservative resize conflicts return EAGAIN.

An unmergeable stale inode ETag returns `EAGAIN`. Other I/O/encryption failures reach FUSE as
errors. A failed operation can leave orphan objects, and a transport failure can
have an ambiguous server-side outcome. No rollback or successful-notification
claim is inferred from an error. A lost immutable PUT reply requires a new
physical name on retry. A namespace CAS can be resolved by its history receipt.

## Export and recover a conflict

Opt in when starting the mount. Choose a separate local directory for each
mount, outside the mountpoint, owned by the mounting user with mode 0700.
SimultaFS creates the directory if needed. Keep it separate from the
[encrypted persistent queue](encrypted-writeback.md) selected by
`--writeback-cache-dir`. These commands operate on retained live sessions
and their exported images. They do not read or resolve `EREMOTEIO` entries
isolated during persistent queue replay.

The example assumes S3 credentials,
`S3_BUCKET` and `SIMULTAFS_PASSWORD_FILE` are set.

```sh
simultafs mount /mnt/work --prefix test/ --cache-dir /private/cache \
  --writeback-dir /private/conflicts
```

In another terminal, stop writing to the affected file. List the retained
conflicts, then use the inode UUID from the first column to save its local view.

```sh
simultafs writeback list --writeback-dir /private/conflicts
# Set INODE to the UUID from the list.
archive=$(simultafs writeback export --writeback-dir /private/conflicts "$INODE")
simultafs writeback recover --input "$archive" --output ./my-copy --prefix test/
```

The listing shows the inode UUID, base generation, local size in bytes and
the FUSE inode number. Match the last column against `stat -c %i FILE` or
use `find /mnt/work -xdev -inum NUMBER` to locate names on this mount.
An inode can have multiple names or have been unlinked. The control socket
`writeback.sock` is private to the directory. Only queued inode commits that
failed with `Conflict` are eligible, including closed files. Rejected writes,
namespace conflicts and transport failures do not create exportable entries.
The export holds that inode's mutex while copying the current local view.
It preserves accepted changes since the failure, the original unchanged bytes,
truncation and sparse holes. It can read uncached records from S3. If these
are unavailable, export fails and the live session remains available for retry.
Export never retries the commit, clears the error or changes the remote file.

On orderly shutdown the mount also attempts a fresh export of each remaining
conflict and logs its path or failure. This includes files exported manually,
since the local view may have changed. The mount still exits unsuccessfully for
uncommitted data. Allow time and disk space for the full contents of each file.
A crash, forced deadline or export failure can lose unsaved data. Without
`--writeback-dir`, shutdown keeps the original behavior. If a crash leaves a
socket, verify that the old process has stopped before removing the stale
socket or use a new private directory.

Each `.smtwb` file contains an encrypted sparse image. Recovery needs the
volume password and fetches only the header. For multiple keyslots pass
`--slot UUID`. A trusted [header backup](key-management.md) also allows
offline recovery with a password valid for that backup.

```sh
simultafs writeback recover --header /private/header.backup \
  --input "$archive" --output ./my-offline-copy
```

Recovery verifies the encrypted stream before publishing a new mode-0600
plaintext file. Use a trusted local destination that supports hard links.
Existing paths are never replaced. Ownership, permissions and timestamps are
not applied. Compare the recovered data with the committed version before
merging. Keep the archive until the result is verified. A forced exit during
recovery can leave a private temporary file in the destination directory.

The local v1 format starts with `SMTFSWB1`, the volume UUID and a fresh
16-byte nonce prefix. Each length-prefixed XChaCha20-Poly1305 frame uses the
volume's dedicated HKDF writeback key, the format magic as associated data and
a sequential 64-bit nonce suffix. Frames contain file metadata, ordered offset
and data pairs (up to 1 MiB each), then an authenticated empty end marker.
Names expose the inode UUID and archive lengths can reveal approximate data
sizes. No key material or header backup is embedded.

## Close and shutdown

FUSE `flush` schedules an inode commit and returns without acquiring its working
state mutex or waiting for S3. It can report an already-known failure. A successful
close means the work is queued, not that the inode CAS succeeded. Final `release`
also schedules writeback to include mapped pages delivered after an earlier
flush. Neither `close` nor `munmap` is a durability barrier.

The queue takes strong ownership of the session, spool, staged chunks and latched
errors before the last handle goes away. Reopening the same inode on that mount
joins this state; closing and reopening does not discard a conflicting generation.
One commit at a time holds the inode mutex, while different inodes commit in
parallel, bounded by `--parallelism` and the mount-wide S3 request budget.
Explicit fsync waits for its queued generation; O_SYNC/O_DSYNC keep the same
synchronous guarantee. New closes do not silently retry a failed generation.

Queue bookkeeping is reserved before accepting a file session, charged to managed
memory (1 KiB per tracked inode), and bounded by `--max-cached-inodes`. Existing
memory and spool budgets bound pending bytes. Resource-rejected writes and queue
admission can wait for queued work to free space, always outside inode/global
registry locks. If no queued work can make progress, the existing ENOMEM/ENOSPC
limits still apply; a single unclosed file larger than the dirty budget still
needs batched fsync or a larger budget.

Dirty-file timestamp/attribute updates remain with the buffered data and schedule
writeback, so a copy tool setting mtime does not implicitly fsync all its data.
Standalone metadata changes on a clean file keep their synchronous publication.
Namespace creation/link/rename operations still perform their normal ETag CAS.

On normal unmount, the mount process stops admission and drains queued commits.
A failed generation is reported without retry and makes the mount process exit
nonzero. FUSE's destroy callback cannot return a storage error to `fusermount -u`;
the unmount command can finish before the mount process has drained. Wait for the
mount process and check its exit status. Linux ordinary FUSE mounts also do not
forward `syncfs(2)` to the filesystem; do not use a successful shell `sync` as a
substitute for explicit file fsync or waiting for mount-process shutdown. The
syncfs callback handles connections that do forward that operation.

SIGINT (Ctrl-C), SIGTERM and SIGHUP request a lazy unmount and wait for the
same drain and exit-status check. Repeated signals report the current phase:
waiting for the FUSE connection, draining writeback, or stopping the runtime.
Open files, directories (including shell working directories) and mappings can
keep the FUSE connection alive after detachment; close them to let shutdown finish.
An unmount request failure is logged and another termination signal retries it.
Because fuser 0.19 consumes its unmount handle even on failure, recovery
repeats its Linux unmount syscall and falls back to fusermount on EPERM. Root can
therefore retry without a helper binary. The original Linux mount ID is checked
before requesting unmount; an unknown or ambiguous identity is never blindly
retried. An already-detached path or a replacement mount is left alone and moves
shutdown to the FUSE connection wait. The monitor keeps observing detachment
after a failed request too, so external cleanup updates the phase without needing
another signal. Successful session completion supersedes an
earlier request error, and the final writeback result is always inspected.

There is no forced-exit deadline by default. `--shutdown-timeout SECONDS`
(1–86400) opts into a process-wide deadline. It starts on the first termination
signal or writeback shutdown, or when the mount monitor observes an external
unmount (polled once per second). It includes FUSE connection wait, writeback,
and runtime cleanup; repeated signals and phase changes do not reset it.
On expiry, the process logs its phase and exits nonzero **without further cleanup**.
This can discard uncommitted data and can leave a disconnected mount if unmount
failed. It is an explicit alternative to waiting indefinitely, not a durability
guarantee. The deadline is enforced by a separate thread because cancelling an
async drain does not stop already-running blocking commits or prevent Drop from
waiting again. For systemd, choose a value comfortably below `TimeoutStopSec`;
allow for the external-unmount observation interval and scheduler delays.

`mount --auto-unmount --allow-root` additionally asks fusermount to clean up the
mountpoint if the process dies. `--allow-other` is an alternative, mutually
exclusive access policy. Both require fusermount support and, for non-root
mounts, permission for `allow_other` in the host FUSE configuration: Linux exposes
both policies as `allow_other`, and fuser enforces the root-and-owner restriction
inside the daemon. Kernel uid/gid/mode checks remain enabled. The default remains
owner-only; AutoUnmount cannot be combined with that fuser ACL. It cleans up the
mountpoint after a crash but cannot drain writeback or recover uncommitted data.

Host security policy must also permit fusermount's mountpoint checks. Ubuntu
26.04's AppArmor profile can deny the private-namespace verification used by
AutoUnmount, leaving a disconnected mount even though mounting succeeded (see
[Ubuntu bug 2165030](https://bugs.launchpad.net/bugs/2165030)). CI adds the missing
namespace and mountpoint-read permissions for its disposable test paths only;
the application never modifies host policy.

A crash, SIGKILL, or mount shutdown with failed commits can
lose uncommitted data. There is no local recovery journal. In particular an
external `mv` may remove its source after close while destination writeback is
still pending. Use explicit fsync when durable completion is required.

## Code and validation

The asynchronous-close implementation passed 119 default Rust tests, six real
MinIO tests, all 13 mmap checks, the mounted namespace/scaling/GC regressions,
and rustfmt/clippy/release builds. Five queue tests cover blocked commits,
cross-inode progress, closed-session ownership, retained failures and explicit
retry, bounded resources, and reclaiming clean bookkeeping.
`scripts/check-async-close.py` additionally gates real S3 requests beneath actual
FUSE mounts: close and dirty-file timestamp updates return while PUT is blocked;
fsync and O_SYNC/O_DSYNC wait; normal unmount, SIGINT, SIGTERM and SIGHUP drain;
repeated signals cannot interrupt draining; remount verifies signal-drained data;
failed shutdown is nonzero for both external unmount and signals; an optional
process deadline bounds blocked commits. `scripts/check-mount-shutdown.py`
checks open-directory waits, deadline expiry, unmount failure/retry and races,
replacement-mount protection, phase updates after external detachment, and (in
its root-only mode) AutoUnmount after SIGKILL with both access policies. An
additional ignored Rust test exercises root recovery with a nonexistent helper;
CI runs it explicitly as root. The ordinary CI job runs these FUSE checks;
the S3 integration workflow runs the gated writeback script on pull requests
and manual dispatches.
The release build also passed a 1 GiB plus 171-small-file close-only workload,
normal shutdown and complete remount/hash verification on local MinIO. Those
results include shutdown drain; close timing alone is not a durability measurement.

- `src/handlers/mod.rs`: FUSE trait wiring.
- `src/handlers/file.rs`: file callbacks, including write/fsync/flush/close.
- `src/handlers/directory.rs`: directory callbacks.
- `src/handlers/state.rs`: FUSE inode/handle mapping and per-file session sharing.
- `src/volume/session.rs`: buffers, immutable snapshots, bounded uploads, barriers.
- `src/volume/writeback.rs`: bounded cross-inode queue, retained failures and shutdown drain.
- `src/volume/mod.rs`: encrypted inode/directory loading and CAS publication.
- `src/storage/s3.rs`: pooled SDK transport and bounded conditional object I/O.

Controlled loopback S3 tests gate uploads and inject PUT errors. They verify
pre-fsync invisibility, a waiting fsync, bounded backpressure, immutable in-flight
snapshots, truncate/re-extend zeroing, error delivery, retries and unchanged old
append references. Real MinIO tests also verify 3 MiB fsync followed by 2 MiB
append without replacing the first reference. Mounted-client checks exercise
mid-stream fsync visibility and eventual background publication after close.

Pack tests cover disjoint-patch coalescing, cross-inode sharing, independent inode
CAS failure, shared upload failure/retry, runtime retention and offline reclamation
after the last inode reference. Merge tests cover same-record stale merges and
overlap rejection. Refresh tests cover cached-index invalidation,
inline/sparse EOF changes, local dirty data/metadata/resize preservation, latched
upload errors and a missing chunk in the current committed version. Real MinIO
checks exercise old snapshots and explicit clean-open refresh; the three-mount
runner verifies retained snapshot reads and adoption of the latest inode on open.

Transport tests cover lost or unapplied pack and revision PUTs, retries under
fresh names, preservation of committed data and a truncated download that
never enters the plaintext cache.

Mounted local-sharing checks cover pre-fsync reads/stat/resize through separate
opens and hard-link aliases, independent FD flags/offsets and dup offsets,
O_TRUNC visibility to existing readers, clean-open adoption of remote versions,
eight concurrent cold opens and eight local appenders. Workers keep handles open
until all local reads succeed and another mount confirms that uncommitted data
is still invisible. A successful explicit fsync publishes the shared generation; close publication is eventual.
