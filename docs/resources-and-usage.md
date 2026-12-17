# Mount-local resource budgets and usage scans

Resource accounting is local to each `Volume`/mount. No inode scan, shared S3
counter or extra remote commit is needed to allocate a buffer or stage a write.
Different mounts have independent budgets; these options are not a volume quota.

| mount option | Default | Scope |
| --- | --- | --- |
| `--memory-mib` | 512 | Managed data buffers and estimated inode/index working metadata |
| `--spool-mib` | 4096 | Resident anonymous spool ranges across all files |
| `--s3-requests` | 64 | Total concurrent S3 operations across the shared client |
| `--max-cached-inodes` | 65536 | FUSE inode registry and tracked writeback sessions |
| `--writeback-delay-ms` | 2000 | Automatic close/dirty-attribute quiet window; fsync bypasses waiting |
| `--writeback-batch-files` | 32 | Maximum small-file candidates per writeback job (1–64) |
| `--metadata-cache-seconds` | 20 | Ordinary metadata-root read reuse (0–300 s); 0 disables this cache |
| `--capacity-gib` | 1048576 (1 PiB) | Virtual display capacity only; never gates writes |

`--parallelism` still bounds each file pipeline. The shared S3 request budget
reserves up to four slots for metadata/control operations, separately from data
transfers, so a blocked chunk upload does not consume the last HEAD/inode slot.
PUT error readback releases its original request permit before acquiring another.

Managed memory reservations are acquired before data download/encryption and
metadata hydration. Persistent metadata uses conservative estimates; one quarter
of the budget is reserved from ordinary allocations for transient I/O/commit
work. Reservations never wait while holding an inode mutex. When queued close
writeback can free resources, the adapter drops that mutex and waits for progress
before retrying a rejected write. Otherwise reservation failure returns ENOMEM. This is not
an exact process-RSS limit: allocator overhead, SDK buffers, kernel mmap/page
cache and application memory are outside it. OS/container memory limits remain
separate. Password unlocking uses the separate bounded Argon2 policy before
these runtime budgets apply. A maximum-sized chunk needs enough memory for its transient buffers.

The shared S3 client also retains a bounded ciphertext metadata cache outside
the managed plaintext working-memory budget: at most 128 objects, 8 MiB of
payload, and 256 KiB per object, plus bounded entry/key overhead. Clones of the
same connection share it. Each reuse sends a conditional GET with the cached
ETag; only a server `304 Not Modified` permits reuse. Updates, deletions, access
errors and caller read limits remain observable. Data-pack and range reads,
and ambiguous-PUT exact-byte readback, bypass this cache. No cache entry has a
freshness TTL or serves as an offline/error fallback.

The [atomic namespace](atomic-namespace.md) adds a per-volume cache of at most
128 immutable radix pages (64 KiB encoded each), plus bounded decoded-page overhead,
and a ciphertext revision LRU of at most 128 entries / 8 MiB / 256 KiB per entry.
These immutable caches avoid network reads only after an authenticated root has
selected the revision. New mounts reuse an authenticated root for ordinary metadata reads for up to
20 seconds (`--metadata-cache-seconds`, 0–300). Cache hits do not renew validation
age; confirmed local writes update it immediately. Expired reads share a refresh
and fail if that refresh fails. Remote changes become visible on a later lookup
or listing after expiry; existing open file data stays pinned. The library remains
uncached by default until configured explicitly. See [metadata read caching](metadata-read-cache.md).
Write transactions, conflict/error guards, recovery and administrative scans still
acquire fresh roots when required. The common write coordinator may prepare against
one remembered authenticated root and validate it by CAS. Stale precondition errors
require a full-root guard and fresh replay before returning; metadata-update
conflict baselines still start fresh. Root/receipt snapshots are bounded protocol
metadata outside managed file-working-memory accounting.
Offline integrity scans start with separate cold namespace caches.
Each ordinary metadata transaction bounds staging to 32 MiB / 1,024 keys,
ordinary online read sets to 4,096 keys, and COW memoization to 4,096 entries.
Offline full-root scans use a root ETag guard instead of storing individual reads. Commit preparation
can temporarily copy the staged ciphertext. These protocol buffers are outside
the managed file-working-memory budget; concurrent transactions multiply them.
Offline inventories are bounded independently. Logical namespace inventory
collection and sweep mark sets receive the caller object budget (default 1,000,000).
[Offline collection](garbage-collection.md) stores inventory rows and live
marks in temporary SQLite databases. Allow local disk space for two full
inventories, candidate records and per-file validation scratch space.
Physical inventory prunes the namespace history with delimiter listing. Sweep
candidates use an anonymous private disk spool, proportional to retired key/ETag
bytes, with fixed-size I/O buffers and at most four deletion jobs; there is no fixed
retired-object count ceiling. Set `TMPDIR` to a disk-backed writable directory
when `/tmp` is tmpfs. Disk-spool failure aborts before namespace deletion, though
preceding GC phases may have reclaimed other orphans. Copy-based
subtree restores remain subject to transaction staging limits. Use an OS/container limit
when a hard process-wide memory ceiling is required.

Ordinary copies automatically coalesce background closes and dirty-file attributes.
Eligible inline small files (up to 64 KiB, simple history, no pending pack work)
prepare their final data/attributes together. Create/mkdir, rename, unlink/rmdir,
link/symlink, metadata updates and all file publications share a mount-local root
commit coordinator. It applies up to 32 ready commands in one transaction;
namespace replies still wait for successful root publication. Metadata arrivals
also drain already queued close writes, allowing pending data to join the next
namespace commit. Independent mounts still validate by CAS. The queue admits at
most 256 pending commands (callers wait for space rather than failing), and preserves the existing namespace staging bounds;
combined batches split at resource limits. Per-operation savepoints temporarily
copy bounded staged ciphertext outside managed file-memory accounting. File
publications upload their immutable inode/index revisions before entering the
queue, so a slow revision PUT delays only its own file; the queue stages the
references, rechecks the expected inode revision, and publishes with the root CAS.
A publication rejected there leaves an unreferenced revision for offline GC.

Busy and large files use independent preparation workers before publication.
Coalescing eligibility is capped at three quiet windows; occupied workers and
network I/O can take longer. Explicit fsync/fdatasync, directory/mount-wide barriers,
shutdown and resource pressure bypass the close delay. Close remains asynchronous.
Metadata read freshness is controlled separately by `--metadata-cache-seconds`. `--writeback-delay-ms 0
--writeback-batch-files 1` selects immediate individual preparation jobs; publication
still uses the common coordinator. See the [behavior and measurements](benchmarks/common-mutation-batches-2026-12-07.md).

Spool ranges are charged in 4 KiB units, merging overlaps. Logical sparse size is
not charged as resident bytes. Reserve space before accepting new data; exhaustion
returns ENOSPC when no queued work can free space, without discarding previously
accepted bytes. Truncate and disposal of completed closed sessions release charges;
close itself retains dirty charges until background publication succeeds. Successful commits retain valid spool bytes for subsequent reads. A clean session
can punch out its cache when its next read/write needs spool space. There is no
global cross-session cache eviction; other open clean sessions retain their charges
until disposal or their own eviction.
A spool filesystem supporting Linux hole punching is needed for this eviction;
failed punching keeps the charge, conservatively. Dirty and unpublished data are
never evicted. Applications writing more than the configured dirty budget must
fsync in batches, or configure a larger budget. The benchmark runner explicitly
increases the spool budget for requested large-file benchmarks.

Lookup references are decremented through FUSE FORGET; live file/directory
handles pin their inode registry entries. Zero-reference directory listing entries
can be evicted at the registry limit. Stable inode numbers derive from object
identity; observed hash collisions fail rather than aliasing two identities.
A full registry of still-referenced entries returns ENOMEM. The limit includes the
root and must be at least two. The same limit bounds tracked writeback sessions,
whose queue bookkeeping is charged at 1 KiB each. Closed pending/failed sessions
retain their spools, metadata and keys; failures are not evicted to make room.

Directory handles keep a bounded cursor instead of materializing every entry.
Tree-backed readdir retrieves lexicographic batches of at most 128 entries.
Sequential traversal uses its last name; backwards/arbitrary cookies replay
bounded batches. A long backwards seek may therefore take linear work. Concurrent
namespace edits do not provide a stable directory snapshot. Small inline
directories still decode their bounded inline payload.

## Remote current-object usage

```sh
simultafs s3 usage --prefix test/
```

With the normal S3 environment configured, this read-only command sums current
object sizes from paginated ListObjectsV2 responses. It does not GET inode or data
bodies and performs no PUT. `--max-objects` defaults to 1,000,000 and aborts rather
than returning a partial total. Aggregation is private to the `s3 usage` command;
each invocation performs a fresh scan with no usage cache. LIST requests use the
connection's existing shared request semaphores. The S3 connection itself holds
no usage aggregation logic or usage cache.
The output includes a scan timestamp. Listing is not an atomic snapshot during
concurrent activity, and current-object bytes include ciphertext, metadata,
unpublished/orphan objects and any foreign keys under the prefix. Historical S3
versions and provider billing overhead are excluded.

Exact logical regular-file size is separately available from offline `gc`, with
hard-linked inodes counted once. The `s3 usage` command is the supported explicit
physical usage report; it does not change the mount's capacity display.

## Virtual display capacity

FUSE `statfs` reports 1 PiB by default, with zero used bytes. Set
`--capacity-gib 1024` to display 1 TiB instead:

```sh
simultafs mount /mnt/private --bucket my-bucket --cache-dir /private/cache \
  --capacity-gib 1024
```

All `statfs` replies use local state only. The displayed used bytes remain zero
after writes: this capacity exists for application compatibility, not remote
usage measurement or quota enforcement. Local spool limits and provider limits
remain independent. Mounts perform no background usage scans or publications,
and create no usage checkpoint or client records. There is no `--usage-mode`
option or `usage-checkpoint` command.

### Volume totals at 16 EiB

Use `--capacity-gib 17179869184` for a virtual capacity of 16 EiB.
The mount converts GiB directly to 4 KiB blocks. This gives exactly
2^52 blocks and avoids an intermediate 2^64 byte count in a 64-bit
integer. Consumers that convert the result back to bytes also need a
wide enough integer. Offline GC, scrub and S3 usage accumulate byte
totals in `u128`. The public Rust report byte fields have widened
from `u64`. The stored file format and the default display are unchanged.

On 2026-12-17 a Linux FUSE mount backed by loopback MinIO and an XFS
spool held 16 sparse files of 1 EiB each. Each had one nonzero byte at
its final offset. Offline GC reported 18,446,744,073,709,551,616 logical
bytes. Fsck found no issues and scrub authenticated 16 bytes in 16 packs.
After remount, all sizes, final bytes and sampled holes matched.
The host spool filesystem must support the individual sparse file sizes.

This exercises logical capacity only. A dense 16 EiB would require at
least 549,755,813,888 full 32 MiB packs at the default target. The
existing inventory and record budgets still apply. See [offline GC](garbage-collection.md)
and [scrub](scrub.md) for operational limits.

### Validation

Validation includes cross-file spool pressure, dirty-data preservation, reservation
release, metadata request progress while data is blocked, failed PUT readback with
a one-slot data budget, bounded tree directory batches and explicit LIST-only
usage scans. Mounted checks enumerate 1,199 entries with a 64-inode registry, seek
backwards in a directory, exercise a 1 MiB spool budget and verify subsequent
commits and clean-cache eviction.

The 2026-11-27 validation passed 111 default Rust tests, six real MinIO tests,
rustfmt, clippy with warnings denied, build and the development FUSE smoke test.
Mounted validation passed 13 mmap scenarios, 1,050 append/fsync generations,
1,199 directory entries with a 64-inode registry, directory seek and the 1 MiB
spool limit. Offline GC removed 283 unreachable objects; the indexed file
checksum and existing mapped/sparse contents were verified again after remount.

Inventory-guarded offline transactions may stage logical deletions up to the caller
inventory budget, so GC can also prune more than 1,024 unreachable inode/index keys
in one root CAS. Ordinary writers and metadata-producing restore transactions keep
the existing staging limits. Root ETag validation remains mandatory for the entire
prune; prepared COW memoization stays bounded independently.

Optional request attribution uses `SIMULTAFS_TRACE_REQUESTS=1`. It logs static
operation names/call sites and timings without paths or credentials. The
[measured root GET causes](benchmarks/root-get-causes-2026-12-07.md) explain the
remaining callback validation costs and write-begin/read-view optimizations.
