# Atomic namespace (breaking format)

Header v15 requires inode v16 and namespace v12. All writers use the same
[batch reservation and GC protocol](design/reservation-gc.md).
Older volumes and clients are rejected. There is no compatibility mode or in-place
migration. Export a volume with its old client and import into a separately created
new volume; keep the original until the copy is verified. Never format over an
existing prefix. All active clients must use this protocol and one strongly
conditional S3 endpoint. The existing Drive volume is not converted by this change.

This branch implements the [clustered inode table](design/clustered-inode-table.md)
for testing on fresh disposable volumes.
Do not deploy this format over the existing Drive volume.

## Commit protocol

1. Read and authenticate `namespace/root`, recording its S3 ETag.
2. Read metadata through the root's immutable metadata B+Tree. Record every observed
   revision, including missing keys. Stage inode, directory-page, file-index,
   snapshot-catalog and link-count changes in memory. Data packs upload first.
   Every immutable batch requires an acknowledged reservation before its PUTs.
3. Upload immutable encrypted metadata revisions and copy the affected B+Tree
   paths against the pinned root, without a preflight root GET.
   Immutable revisions and COW pages share a bounded upload queue and can upload
   concurrently because their references are allocated before publication. Every
   upload must succeed before the root PUT; an upload failure leaves the old root
   authoritative.
4. Publish the tree and generation delta with one `If-Match` PUT of the encrypted root.
   This CAS is the operation's linearization point. Preparatory uploads are never
   namespace commits. No inode or root-directory lease is acquired.
5. If another root wins, validate the complete read set, the GC floor and
   the closed epoch against that root. Reuse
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
<prefix>namespace/pages/<uuid>         # immutable encrypted B+Tree nodes
<prefix>namespace/objects/<key>.<uuid> # immutable encrypted logical metadata revisions
<prefix>namespace/reservations/<uuid>  # independent batch deadlines and member lists
<prefix>namespace/history/<uuid>       # generation deltas selected by the root
<prefix>namespace/rc/<uuid>            # COW radix tree of reference counts
<prefix>namespace/gc-root              # independent mutable GC register
<prefix>namespace/scans/<uuid>         # captured GC input
<prefix>namespace/releases/<uuid>      # deferred pack release jobs
<prefix>namespace/deletions/<uuid>     # durable deletion manifests
<prefix>packs/<uuid>                   # immutable encrypted data records
```

Normal inode/page revisions share one physical objects directory: a revision is
a file named `<opaque-key>.<uuid>`, rather than a new directory per inode. This
avoids extra backing-Drive directory creation for each new inode. Snapshots retain tree references in the encrypted logical catalog.

Logical keys retain their original crypto AAD. They are opaque keyed names, except
for reserved snapshot/catalog paths. A fresh UUID revision is the logical ETag, so
an equal-byte rewrite still changes the concurrency token. Physical S3 ETags fence
both registers and offline physical deletion. They provide no integrity proof.

Root and B+Tree pages use the volume AEAD and an HKDF-SHA256 key with filesystem-ID
salt and purpose `SimultaFS/v1/namespace`. AAD binds the namespace schema,
filesystem ID, physical object name, algorithm and nonce. Canonical Postcard frames
are `SMTFSNSE`/`SMTFSNPE` for encrypted envelopes and `SMTFSNSR`/`SMTFSNSP`
for plaintext payloads, all version 12. Root payload contains a u64 generation,
optional page reference, recent commit UUIDs and encrypted GC state. This includes
the delta head, scan checkpoint, control revision, closed upload epoch and GC floor.
The independent encrypted GC register binds the RC tree, applied and cleaned
generations, completed scan ID, revision and deletion queue in one CAS.
The GC register uses a version 1 `SMTFSGRG` payload inside a name-bound
`SMTFSGCE` encrypted envelope. The `SMTFSGCI` RC pages can be shared by
successive generations. The register supplies the applied generation for
the entire tree.
A reference has a UUID and u32
encoded plaintext length. Leaves contain the canonical ciphertext for nonempty revisions up to 4 KiB;
UUID and length remain their logical identity, even without an external object.
Larger values and zero-length generic records use external revisions. Cache misses
resolve embedded bytes from the exact pinned tree; they never assume a duplicate
object exists. Preupload records compact values locally and uploads only spills.
GC marks external objects only for external entries, while retaining all referenced
pages from live/snapshot roots. Header v15/namespace v12 reject incompatible clients.
Pages are sorted leaves of logical-key/revision pairs
or sorted branches of first/last key bounds, child height and page references.
Inode routes sort by stable birth-group/ID rather than hashed keys. Child ranges,
heights and ordering are validated on downloaded pages and cache hits. The
per-inode HMAC encryption AAD is separate from this ordered storage route.

Bounds: 128 entries per leaf, 128 children, 64 tree levels, 24 KiB target / 64 KiB hard page limit,
16 KiB per root, 4,096 individually tracked read keys for ordinary online
transactions, 1,024 staged metadata PUTs and 32 MiB staged ciphertext.
Offline scans guard the entire root ETag and do not accumulate per-key reads.
The per-commit COW memo holds at most 4,096 entries within an estimated 16 MiB
budget for drafts and decoded fields (map/allocation overhead is additional).
Draft nodes are immutable local preparations. Finalized children upload through a
bounded queue; intermediate merges and collapsed root wrappers do not upload.
Only changed-neighbor boundaries are eligible for merge. No-op page reuse compares
logical revision IDs and payloads, never equal bytes alone. Memo identity follows
immutable base UUID/length and changes, while independently checking child bounds;
a CAS rebase can reuse a prepared leaf that moves into the root position.
Offline logical inventories
and multi-root mark sets use the caller object budget (default 100,000).
The caller inventory budget is checked while collecting logical entries and
physical results, rather than after a synthetic page is fully materialized.
Physical inventory uses delimiter-aware listing to prune `namespace/` before
recursion, while retaining foreign-key accounting. Retired namespace objects do
not consume the logical inventory budget. Sweep enumerates every physical
namespace candidate into an anonymous mode-0600 disk spool before issuing DELETE.
It then reads candidates back with fixed-size I/O buffers and at most four deletion
jobs. Listing finishes before deletion, preserving offset-based continuations.
Spool creation/write failure aborts before namespace deletion; earlier GC phases
may already have reclaimed other orphans. Retired-object count has no
fixed 100,000 ceiling. Mark-memory budgets remain separately configurable.

The per-volume immutable page cache retains up to 4,096 pages within an 8 MiB
encoded-page budget. The immutable revision cache allows up to 4,096 entries
within an 8 MiB ciphertext budget. Keys, decoded structures and temporary clones
have additional memory overhead. Page cache misses for the same physical reference
share one in-flight download. Normal metadata reads may retain a validated root
for the configured TTL (mount default 20 seconds); writes still validate with
root CAS and fresh read-set checks after contention. Immutable revisions bypass
the backend conditional-GET cache.

The first commit attempt uses the transaction's pinned root and ETag without
fetching a preflight root. Successful CAS is the validation of that exact root.
A failed CAS fetches the latest root and validates the complete read set,
including negative reads and full-inventory roots. Disjoint work rebases and
reuses its immutable revisions and unchanged prepared subtrees; a changed read
set rejects the operation. Stale work can therefore upload orphan preparations.
S3 namespace-root CAS requests disable SDK retries: a 409/412 is a definitive
non-application and needs no backend readback before namespace revalidation.
Unknown responses still check commit receipts and fail closed if success cannot
be established. Backends that cannot guarantee definitive conflicts retain the
conservative receipt-window guard. An unresolved transport/server error is surfaced
rather than silently retrying the root PUT; retries for other S3 objects are unchanged.
After repeated contention (two failures), rebasable losers wait a transaction-specific jitter interval based on preparation cost, bounded to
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

A successful batch reservation precedes every immutable upload. The winning
root publishes its exact RC delta. [Online GC](online-gc.md) compacts the
expired delta prefix into a COW RC tree, checks generation intervals and
installs a resumable manifest before deleting published objects. A separate orphan pass closes reservation epochs
by root CAS and collects abandoned immutable uploads. The exclusive offline
sweep rebuilds the RC tree from a census of live and snapshot-only objects.

As in previous formats, rollback protection against replay of valid older metadata
or roots is not provided. This is an immutable metadata B+Tree, not a content-addressed
Merkle tree.

Every metadata writer still competes on one root. Disjoint read sets can rebase,
but same-parent mkdir must rerun its parent edit. This deliberately trades global
commit contention and additional immutable metadata writes for one atomic protocol.
Run `scripts/bench-namespace-contention.py` against an isolated Drive prefix to
measure S3/Drive requests, root 412 responses, latency, throughput and errno outcomes
for 1/2/4/8 independent FUSE clients. One operation per client is a small diagnostic
sample, not a stable p95 workload claim.


## Snapshots and reclamation boundary

[Online snapshots](offline-snapshots.md) store the transaction's original tree
reference observed at transaction begin (T0) in the encrypted catalog. Unrelated
root commits can rebase the catalog edit without recapturing T0; catalog changes
still invalidate the read set and restart the operation. One root CAS publishes
the catalog revision; capture never
copies inodes or computes whole-volume summaries. Header v15 requires catalog v4. A rebased edit must still satisfy the
GC floor with the original capture generation. Snapshot readers use immutable, read-only namespace views without transaction
read-set growth, and cannot mutate logical metadata or physical packs.

Offline GC marks all currently cataloged trees and data packs. Shared authenticated
pages are deduplicated only when reference lengths and all supplied key-range/
height bounds validate. The same immutable page may appear as a root or a child. Captured older
catalogs are not recursively interpreted, so deleting a snapshot from the live
registry eventually releases its exclusive objects even if newer trees include
its historical catalog entry.

File fsync publishes inode, new index pages and logical retirement in one root CAS.
Header/keyslot administration remains a separate mutable header path. Physical
reclamation uses generation and upload fences. Only the full offline sweep
requires every client, reader, uploader and administrator to stop. See
[online GC](online-gc.md) for clock assumptions and crash recovery.
[Subtree restore](offline-snapshots.md) runs online in bounded batches.

Whole-volume rollback is
not implemented: it requires catalog preservation, monotonic generations/receipts
and an incarnation fence or enforced restart policy for stale writer handles.
Snapshots do not include dirty client buffers or add a Drive-durability barrier to
an asynchronously acknowledged rclone root CAS.

Inventory-guarded offline transactions may stage logical deletions up to the caller
inventory budget, so GC can also prune more than 1,024 unreachable inode/index keys
in one root CAS. Ordinary writers and metadata-producing restore transactions keep
the existing staging limits. Root ETag validation remains mandatory for the entire
prune; prepared COW memoization stays bounded independently.
