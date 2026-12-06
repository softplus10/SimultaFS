# Atomic namespace (breaking format)

Header v5 and inode v12 replace directory leases and independent inode publication.
Older volumes and clients are rejected. There is no compatibility mode or in-place
migration. Export a volume with its old client and import into a separately created
new volume; keep the original until the copy is verified. Never format over an
existing prefix. All active clients must use this protocol and one strongly
conditional S3 endpoint. The existing Drive volume is not converted by this change.

## Commit protocol

1. Read and authenticate `namespace/root`, recording its S3 ETag.
2. Read metadata through the root's immutable radix map. Record every observed
   revision, including missing keys. Stage inode, directory-page, file-index,
   snapshot-catalog and link-count changes in memory. Data packs upload first.
3. Fetch the latest root and validate the read set before uploading. Reject stale
   work without preparatory writes; otherwise upload immutable encrypted metadata
   revisions and copy the affected radix paths.
4. Publish the entire operation with one `If-Match` PUT of the encrypted root.
   This CAS is the operation's linearization point. Preparatory uploads are never
   namespace commits. No inode or root-directory lease is acquired.
5. If another root wins, validate the complete read set against that root. Reuse
   the staged changes and prepared COW subtrees whose base revisions are unchanged; otherwise retry the
   complete online operation against a fresh snapshot. Offline scans fail on a
   conflict instead of rerunning. Conditional staged revision checks are local
   preconditions, not a second remote locking mechanism.

Mkdir publishes the child inode, parent entry and parent nlink together. Link and
unlink publish entry and nlink changes together. Rename publishes both parents,
replacement retirement, timestamps and nlinks together, including across parents.
Directory-cycle checks traverse the moved subtree in the same snapshot; validation
of every read directory prevents opposing moves from committing a cycle.
File fsync retains its existing byte-range merge/ABA policy but publishes its inode
and private index-page changes through this same root CAS.

Reads within a transaction keep the original root even after another client commits.
Normal standalone reads resolve the current root; existing inode/page refresh logic
handles a version changing between separate reads. This does not create a POSIX
transaction spanning multiple independent user syscalls or a FUSE readdir cursor.

## Storage and encryption

```
<prefix>header                         # keyslots, authenticated config
<prefix>namespace/root                 # the only mutable metadata commit register
<prefix>namespace/pages/<uuid>         # immutable encrypted radix nodes
<prefix>namespace/objects/<key>.<uuid> # immutable encrypted logical metadata revisions
<prefix>packs/<uuid>                   # immutable encrypted data records
```

Normal inode/page revisions share one physical objects directory: a revision is
a file named `<opaque-key>.<uuid>`, rather than a new directory per inode. This
avoids extra backing-Drive directory creation for each new inode. Reserved snapshot
prefixes still group their private metadata.

Logical keys retain their original crypto AAD. They are opaque keyed names, except
for reserved snapshot/catalog paths. A fresh UUID revision is the logical ETag, so
an equal-byte rewrite still changes the concurrency token. Physical S3 ETags fence
only the root and offline physical deletion; they are not integrity proofs.

Root and radix pages use the volume AEAD and an HKDF-SHA256 key with filesystem-ID
salt and purpose `SimultaFS/v1/namespace`. AAD binds the namespace schema,
filesystem ID, physical object name, algorithm and nonce. Canonical Postcard frames
are `SMTFSNSE`/`SMTFSNPE` for encrypted envelopes and `SMTFSNSR`/`SMTFSNSP`
for plaintext payloads, all version 1. Root payload contains a u64 generation,
optional page reference and recent commit UUIDs. A reference has a UUID and u32
encoded plaintext length. Pages are sorted leaves of logical-key/revision pairs
or sorted branches of nibble/page-reference pairs. SHA-256 of the logical key
selects one of 16 children at each depth. Leaf path and ordering are validated.

Bounds: 32 entries per leaf, 16 children, 64 nibble levels, 64 KiB per page,
16 KiB per root, 4,096 read keys, 1,024 staged writes and 32 MiB staged ciphertext
per transaction. The per-commit COW memo holds at most 4,096 entries. Offline inventories are bounded to 100,000 entries/pages.
The caller inventory budget is checked while collecting logical entries and
physical results, rather than after a synthetic page is fully materialized.
Physical LIST scans have a separate 100,000-object bound, including filtered
retired namespace versions; they may still require scanning those versions. Large administrative operations can hit these bounds and fail
without publication. The per-volume immutable page cache retains at most 128 pages;
it uses LRU eviction and never substitutes a cached mutable root without checking S3.
A separate immutable ciphertext revision LRU retains at most 128 entries / 8 MiB,
with a 256 KiB per-entry limit. The S3 backend cache is bypassed for immutable
namespace metadata, retaining the control-request budget without storing duplicate
ciphertext copies or evicting the mutable-root validator. Revision identity and declared length are checked;
negative results and errors are not cached. Old pinned transactions keep their
revision identity, while new operations always fetch the current root. Offline
GC/fsck/snapshot scans start with cold namespace caches.

Before uploading preparations, commit fetches the latest root and validates the
complete read set (including negative reads and full-inventory roots). Known-stale
operations retry without uploading anything. An unrelated winner can be rebased
before the first upload. Races after preflight are still fenced by root CAS;
read-set validation and prepared-subtree reuse remain necessary after a failed
CAS. After repeated contention (two failures), rebasable losers wait a
transaction-specific jitter interval based on preparation cost, bounded to
3–502 ms, then refresh and validate again. A changed read set returns immediately.
Online operation retries wait before acquiring the next snapshot: waiting with
an already pinned read set can starve an operation under continuous writers.
A single collision retries immediately, allowing EEXIST to resolve without a
contention delay. Online namespace operations have a separate bounded budget of
64 attempts (file-level byte/attribute CAS retains its 16-attempt policy).
Continuous multi-operation writers can consume the old 16-attempt budget even
with correct read-set validation. The root CAS remains the sole publication point.

## Failure and reclamation

A failed preparation or losing root CAS leaves the prior namespace intact.
Preparatory objects may become orphans. Failed operations do not need lease expiry
or a recovery worker. The root retains 256 authenticated commit UUIDs to resolve
an applied commit whose response was lost, even if a later commit has already won.
If an outcome cannot be resolved, an error is returned and the operation is not
blindly replayed. A process crash can still leave its caller uncertain whether its
last syscall committed; inspect the current namespace before retrying.

Retired physical metadata remains immutable until exclusive offline GC. Existing
logical reachability GC removes unreachable logical revisions, then a namespace
sweep marks the current radix pages and revision objects and reclaims old physical
versions and failed preparations. Snapshots' logical metadata remains in that same
map and is included in the mark. ALL clients and administrators must be stopped
throughout sweep; ETag checks do not make it an online collector. Data-pack deletion
is deferred until the metadata root commit. GC reports physical namespace deletion
separately from logical-object and data-pack counts.

As in previous formats, rollback protection against replay of valid older metadata
or roots is not provided. This is an immutable radix map, not a content-addressed
Merkle tree.

Every metadata writer still competes on one root. Disjoint read sets can rebase,
but same-parent mkdir must rerun its parent edit. This deliberately trades global
commit contention and additional immutable metadata writes for one atomic protocol.
Run `scripts/bench-namespace-contention.py` against an isolated Drive prefix to
measure S3/Drive requests, root 412 responses, latency, throughput and errno outcomes
for 1/2/4/8 independent FUSE clients. One operation per client is a small diagnostic
sample, not a stable p95 workload claim.


## Snapshot and reclamation design boundary

Current snapshot creation and subtree restore copy private inode/directory/index
metadata in one transaction. They therefore share the 1,024-write, 32 MiB staging
and 4,096-read limits; the practical file count can be lower than 1,024 when index
pages are copied. This is a functional limitation compared with the former
incremental copy implementation, not an O(1) snapshot implementation. Capacity
errors propagate immediately, without retrying the copy 64 times. Restore now
uses the same single-attempt offline transaction policy as create/delete.

File fsync publishes its inode, new index pages and retirement of old logical
index pages in one namespace transaction. A regression checks that editing a
large indexed file commits exactly one root, including its retired-page edits.
Physical data packs are not reclaimed by the online write path. Header/keyslot
administration is a separate mutable header path, so the namespace root is the
sole mutable publication point for the namespace, not the only mutable object
in the entire volume.

Physical reclamation has no distributed maintenance fence today. Root ETag
checks cannot protect a writer that has uploaded an uncommitted page/revision or
pack: an offline collector can consider that preparation unreachable and delete
it before the writer publishes its root. This applies to data GC as well as
namespace sweeping. The operator must actually stop every client/uploader/admin;
an offline assertion is a precondition, not enforcement. New traversal limits
and cold namespace caches do not solve this race. A fixed object-age grace period
alone is also insufficient if a suspended writer can resume later; an online
collector needs enforced writer epochs/lifetimes or another publication fence.

Saved immutable tree references could avoid volume-sized snapshot copies, but
that feature is not implemented in this patch. A complete design also needs:

- A durable snapshot registry, multi-root marking for both metadata and packs,
  and authenticated reference/path validation before reusing shared pages.
  Shared pages across roots are valid; the current per-tree repeated-page error
  cannot simply become a global error across all snapshot roots.
- Explicit catalog semantics. If a captured tree includes an older registry,
  traversing historical registries transitively can keep deleted snapshots alive.
  The live registry must remain well defined when the live tree is rolled back.
- Whole-volume rollback that preserves monotonically increasing generation and
  receipt history. Reusing an old tree also resurrects old logical revision IDs;
  stale writers need an incarnation/epoch fence or an offline restart policy to
  avoid weakening the current ABA guarantees. Replacing an old root blob as-is
  is not a valid rollback protocol.
- A bounded private-staging/batch-publication scheme for subtree restore, which
  still needs fresh global inode IDs and remains O(N). A logical catalog entry
  avoids a whole-tree copy at snapshot creation, but catalog serialization and
  its COW path still cost work beyond the single publication CAS.

Snapshots capture committed namespace state, not dirty client buffers. With an
asynchronous rclone gateway, a root CAS may be acknowledged by server-local disk
before Drive is updated; snapshot capture does not add a Drive-durability barrier.
