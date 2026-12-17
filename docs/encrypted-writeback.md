# Encrypted persistent small-file writeback

The optional client disk queue acknowledges eligible local changes after an
encrypted, FULL-synchronous SQLite WAL commit. Namespace publication runs in the
background through the existing root CAS. This is separate from the gateway's
cache. Header v16 requires inode v16 and namespace v12. Journal protocol 3
stores the inputs needed to regenerate deferred release pages. Drain the
previous client before exporting an older volume. Start with a fresh queue.

```sh
simultafs mount /home/me/mnt/volume \
  --bucket my-bucket --prefix simultafs/ \
  --cache-dir /home/me/.cache/simultafs/working \
  --writeback-cache-dir /home/me/.local/state/simultafs/pending \
  --writeback-cache-mib 1024 \
  --writeback-delay-ms 2000 --writeback-batch-files 32
```

Use the same private local queue and endpoint/bucket/prefix on restart. Keep the
queue outside the mount and separate from staging. A nonblocking exclusive lock
prevents two processes from sharing it. Each device uses its own queue. Identity
binds the filesystem ID, prefix and destination (endpoint, bucket, signing region
and path style), never credentials. Startup requires connectivity and the volume
password; this is not an offline-mount implementation.

## Acknowledgements

Regular-file writes, truncation and session attributes ending at **64 KiB or less**
persist complete dirty patches, sparse/resize boundaries, metadata and mutation
flags before success. They do not fetch unchanged data just to acknowledge a
write. Small working spools use bounded zeroizing RAM; their anonymous staging
files remain empty. Larger files retain the existing plaintext private staging
semantics. Growing beyond the limit retains the last accepted small generation
until publication, but subsequent large-file changes are not durably checkpointed.

With this option, create/mkdir/symlink, hard links, unlink/rmdir, rename and inode
attributes also journal their operation before acknowledgement. A private
namespace workspace provides immediate local visibility. A later remote conflict
can therefore invalidate an earlier local success; applications requiring remote
confirmation must synchronize. Independent names are replayed against the latest
parent directory rather than replacing an old directory wholesale. Inode versions,
source/destination entries and relevant parent permissions are validated. Multiple
successful operations publish atomically under one ordinary namespace root CAS.

Each new data object contains records from **one inode**. Different files do not
share new packs. Existing shared packs and reflinks remain readable. Files up to
256 bytes retain inode-inline data and need no data object. Batching still
coalesces metadata publication, not cross-file data objects. Staging uploads all
required data before publishing references. Explicit fsync, O_SYNC/O_DSYNC,
synchronization and normal shutdown wait for remote publication. The local WAL
alone does not satisfy those barriers. A clean barrier needs no root refresh once
the single worker has completed all earlier publications. Publication failure preserves the queue;
shutdown reports failure rather than discarding acknowledged changes.

Ordinary reads retain the configured metadata TTL (20 seconds by CLI default);
local changes remain visible immediately. An idle mount refreshes its namespace
on a read after expiry. A slow background root refresh does not hold the local
admission lock. Cold metadata still requires network access; this queue cannot
remove every network wait.

## WAL, encryption and limits

`pending.sqlite` and its WAL contain encrypted payloads. One connection, owned by
one worker thread, executes queued jobs in per-job savepoints and groups up to
64 concurrent jobs into one FULL-synchronous commit. Replies follow commit.
An individual job rolls back without poisoning other jobs; a commit failure
requires restart. A 250-microsecond gathering window bounds intentional delay.
SQLite indexes contain opaque UUIDs, sequences, ownership/status and lengths;
file names, patches, metadata and data-object ciphertext are authenticated sealed
payloads. This is application-level payload encryption, not encrypted SQLite pages.

Payloads use fixed XChaCha20-Poly1305 envelopes and HKDF purpose
`SimultaFS/v1/local-writeback`. AAD binds the destination, volume and exact record
kind/key. `cache.meta` authenticates directory identity. Files are mode 0600,
directories 0700, owned by the mounting user, and symlinks/hardlinks are rejected.
Existing v1 `UUID.pending` files are authenticated and imported atomically before
removal. Old clients must not open the SQLite queue.

The configured quota bounds encrypted payloads; pending data is never evicted.
Publication staging has at most 512 KiB of additional payload headroom to transfer
an accepted intent into a complete namespace record. SQLite page/index/WAL overhead
is additional disk usage, so provision more free space than the configured quota.
Record count and workspace bounds also apply (65,536 records/keys, 64 MiB staged
metadata). Quota/storage errors are reported. As with any fsync-backed store,
power-loss durability requires a local filesystem and device honoring sync.
OS swap and process dumps are outside the queue encryption boundary.

A data intent's optional `writeback_receipt` UUID in the encrypted inode proves its exact
publication. A client-specific encrypted `writeback/<client UUID>` logical key
stores the last processed namespace sequence in the same root CAS. This is a
reserved logical namespace, not an independent mutable root. Together these
receipts prevent duplicate replay after a remote commit followed by a lost local
acknowledgement. Pending encrypted data objects remain until their namespace
publication is known; restart can reupload missing prepared objects with the same
UUID and verify bytes on an existing-object response. Completed entries are
removed: the queue is not a retained read cache or backup.

For rclone writeback, publication means the S3 gateway acknowledged the root. It
does not establish that Drive has flushed it or upgrade gateway power-loss
semantics. Remote object durability remains part of the S3 contract.

## Durable upload reservations

A cached WAL pack or external metadata revision gets a dedicated encrypted
reservation before its first PUT. Its immutable UUID identifies the hold.
The reserved epoch value `u64::MAX` keeps a pending member protected across
ordinary epoch closure, including a mount shutdown longer than one hour.
The client checks the reservation and any existing ciphertext on retry.
Deferred release jobs get fresh physical names from the saved job contents.

Once the remote ledger covers the sequence, the client reads each hold
and conditionally changes its epoch to the current time. This happens before
the local acknowledgment. This includes superseded packs belonging to
the same receipt. Rebase can also release discarded private uploads after
checkpointing their replacement. Another mount can collect unused members and retire the logs. The extra GET and conditional PUT per hold are
specific to this path. Ordinary writes retain the timed batch protocol.

After a crash before namespace admission, the original dirty intent still
contains the data patches. On reopening the queue, the client releases
unadmitted preparations that are absent from pending records. Keep the
queue until recovery finishes. If a client and its queue are permanently
lost, outstanding holds can persist until an exclusive offline sweep.
That sweep requires all recoverable queues to be drained first.

## Recovery and conflicts

Startup authenticates the queue before remote writes, loads a fresh root and
reconstructs pending namespace operations. Already processed sequences are retired
using the remote ledger. Pending data requires its exact recorded inode baseline,
or an exact published receipt; sparse writes and truncation history are restored.
Independent-inode commits may rebase through ordinary namespace OCC.

A same-inode or conflicting-name change isolates the affected file locally with
EREMOTEIO. Its encrypted state remains, healthy entries continue recovery and the
mount stays usable. Conflict markers survive restart. This deliberately chooses
conservative per-file failure instead of overwriting a foreign version. Corrupt or
unauthenticated state and backend failures remain mount-wide failures. Resolution
is explicit; there is no automatic discard policy. Preserve the original queue.
A separate mount without this queue can inspect the remote winner.

Private clone/share construction inside an unpublished transaction does not
create recoverable file-session intents. Administration still follows its normal
online/offline rules. See [online collection](online-gc.md) for epoch and snapshot handling.

## Validation

```sh
cargo test --all-targets --all-features
# A disposable localhost MinIO bucket and S3_* credentials are required:
python3 scripts/check-persistent-writeback.py \
  --binary target/debug/simultafs --password-file /private/test-password \
  --work-dir /tmp/pwb-unique-run --output /tmp/pwb-result.json
```

The check uses unique prefixes, verifies no plaintext canary in local files,
SIGKILLs before the first data upload, recovers with an intervening independent
client, checks a same-inode conflict alongside healthy pending data, and compares
ordinary `cp -a` and final remote fsync against an optional baseline executable.
Every copied file is checked after remount. The crash model is process failure
and injected I/O errors, not physical host power loss.

## Queue lifetime and resource handling

Metadata preparation and cold GETs run outside the admission lock. Installation
checks the workspace version before journaling and publishing the new local view.
Async journal waits use the blocking pool; synchronous APIs retain a synchronous
contract and hand off a multi-thread runtime worker before waiting.

Small-file RAM buffers start empty and grow only to cached/written bytes. Sparse
extensions remain implicit zeros. Eviction drops and zeroizes the buffer and
returns its memory reservation. A dead producer's intent is restored into a new
session before later mutations; a live producer remains protected from stealing.

After normal shutdown, a durably empty queue removes its matching remote ledger
key through namespace CAS. Incomplete, conflicted or unacknowledged queues retain
that replay proof. There is no time-based expiry. A failed cleanup is harmless
and logged; it does not turn completed writes into an uncommitted-data failure.
Queue identity persists across restarts. Copying or rolling back a live queue to
reuse its identity in another process is unsupported.
