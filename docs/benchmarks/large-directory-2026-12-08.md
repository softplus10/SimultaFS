# Large directory attribute reads — 2026-12-08

A cold directory listing still needs each inode's metadata. This change reduces
serialized FUSE batches and prevents small immutable revisions and radix pages
from being evicted solely because a directory contains more than 128 items.

The comparison uses disposable local MinIO, 300 empty files, independent cold
mounts, 50 ms added delay per S3 attempt, upload parallelism 2, S3 request limit 8,
and a 20-second metadata validation window. Both executables are local debug
builds; these timings do not measure the user's deployed desktop package.
Each run seeds without added delay, unmounts, mounts a fresh process, runs
`ls -ln`, waits 1.1 seconds for the kernel attribute TTL to expire, and repeats.

| Operation | Before: seconds / S3 attempts | After: seconds / S3 attempts |
| --- | --- | --- |
| list_attributes_cold_300 | 13.173 s / 314 | 6.299 s / 321 |
| list_attributes_repeat_300 | 12.519 s / 301 | 0.415 s / 0 |

The first-read request count stays linear in inode count. The tree shape varies
between generated volumes, so page counts differ slightly. A warm repeat avoids
network requests within the root validation window; after expiry the root is
revalidated, and changed immutable references select new cached objects.

READDIRPLUS now reads up to 32 names and their attributes from one pinned root,
with at most eight inode jobs at a time, independent of upload parallelism.
The existing S3 semaphore still bounds actual network concurrency. Missing
entries retain their cursor positions and successful replies retain the existing
lookup-reference accounting. File-session attributes continue to include local
pending changes.

Immutable revisions permit 4,096 entries within the existing 8 MiB ciphertext
budget. Radix pages permit 4,096 entries with an 8 MiB encoded-page budget instead
of a fixed 128-page cap. This is not a resident-memory limit: keys, decoded page
structures, and temporary clones have additional overhead. Cache identities
still include immutable revision IDs, lengths, and radix paths. Writes, root CAS,
read validation age, and on-disk formats are unchanged.

Validation:

- Before the fix, a regression test's second unchanged 300-inode scan issued
  300 revision GETs. After the fix it issues none.
- A strict-read batch obtains one root, returns 32 entries with upload parallelism
  2, and retains its old inode after another view unlinks that inode.
- `cargo test -j 1 --all-targets` passed, including 204 library tests. Tests that
  require explicitly configured external services remain ignored by that command.
- Two explicitly enabled real MinIO tests passed: stale conditional PUT rejection
  and concurrent namespace/file writes with cached metadata. The latter handled
  five root conflicts without violating its consistency assertions.
- The FUSE benchmark verified 300 names and clean unmounts, and removed only its
  generated MinIO data. Production volumes and services were not modified.

Executable SHA-256 values:

- before: `8274902cbb713b7272d7ece1b33f2a0897e26894b9f3b6c4aa8c9f91f872a817`
- after: `f4e20575d9fe8ad50a7bb62b08cdbcab118a293d46d81c1d72d3fe33badfb175`
