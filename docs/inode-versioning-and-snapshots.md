> Historical design exploration predating header v5. Current publication and
> reclamation rules are specified in [atomic namespace](atomic-namespace.md).

# Inode-local versioning and snapshot conflict review

Status: protocol proposal and bounded executable model. No persistent version
store, snapshot command, head format, or runtime reclamation change is implemented
by this review. The separate [offline snapshot implementation](offline-snapshots.md)
copies metadata without introducing this proposed online versioning protocol.

## Decision: retain inode-local CAS

Immutable inode revisions do not require a filesystem-wide COW inode map on the
normal write path. The earlier root-swap suggestion resembles the root-sharing
snapshot architecture in the [Btrfs design](https://btrfs.readthedocs.io/en/latest/dev/dev-btrfs-design.html#snapshots-and-subvolumes).
That is a different commit boundary from this filesystem's independent inode CAS.

Use one authoritative mutable head per inode and independently addressed immutable
revision objects. The snapshot catalog is another CAS domain, used only by snapshot
creation/deletion. Ordinary writes do not update the catalog or a volume root.
Existing per-directory CAS and topology leases remain necessary for namespace edits.

```text
inode A head -- own ETag CAS --> revision A/uuid-2 --> file index + data packs
inode B head -- own ETag CAS --> revision B/uuid-9 --> file index + data packs

snapshot catalog -- separate CAS --> immutable manifest
  manifest: { root_inode, inode_id -> exact revision_id }
```

These are logical records, not a selected wire format or literal S3 object naming
scheme. Heads, revisions, manifest pages and the catalog must all be authenticated
and encrypted. A head can cache the current inode descriptor to avoid an extra
revision GET for normal open/stat; a pointer-only head adds that GET.

## Write and merge protocol

1. Read the inode's head, exact ETag and current revision. A revision contains the
   inode identity, generation, data context, metadata, content roots and existing
   mutation/last-writer history. An optional parent revision records lineage.
2. Upload new data/index pages, then an immutable revision with a fresh random
   revision ID and a parent equal to the observed head revision.
3. CAS only that inode's head against the exact observed ETag. The revision becomes
   authoritative only through a successful head publication, or as an ancestor
   of a subsequently authoritative revision. Uploading it alone is not a commit.
4. On a stale head, load the winning inode revision and run the existing semantic
   conflict check. Disjoint byte ranges can merge; overlaps, equal-byte/ABA writes
   and competing EOF-changing operations keep their current rules. Reapply edits
   to the latest state, generate a new revision with that winning parent, and CAS
   again. Do not merge raw index roots or publish an old candidate onto a new ETag.

Different inodes have no shared publication CAS. Writers to the same inode still
contend and need the existing bounded rebase loop. A global root CAS would add
cross-inode contention even when the file changes are independent.

Generation is local conflict metadata, not a unique revision address: two writers
can both prepare generation N+1 from the same head. Give every candidate a distinct
UUID. Neither an object listing, the greatest generation nor a client timestamp
can identify the winning commit.

A head is never restored to an old revision pointer. Restoring old contents must
publish a fresh revision, with a fresh token and the current head as parent. This
prevents ABA in head validation. Lease, link-count and metadata publications must
also pass through the version-aware publication boundary and rotate its token.

A lost PUT response still has an uncertain outcome. Current transport exact-byte
readback can confirm a candidate still at the head. If another writer has already
advanced it, retained authenticated lineage may confirm the earlier commit. An
uploaded candidate by itself cannot. Missing/pruned lineage leaves the result
unknown; it must not justify replaying append or another non-idempotent operation.

## Snapshot capture without a writer-wide root CAS

Independent inode histories alone do not supply a global snapshot timestamp.
Reading A before a writer updates A then B, and reading B afterward, can select
old A plus new B even though those revisions never existed together.

A possible online protocol is an optimistic collect-and-validate operation:

1. Starting at the volume root, capture each reachable inode's exact head revision
   and follow directory entries from those immutable revisions. Deduplicate hard
   links by inode ID. All immutable revision/page dependencies remain retained.
2. Finish the entire traversal before validation starts. Let T be the instant
   just after its final first-pass head observation.
3. Re-read every captured head with linearizable reads. Require each unique revision
   token to match the first pass. A mismatch discards the whole capture and retries
   from the root; do not patch one mismatched entry into the old manifest.
4. Upload an immutable manifest and publish it through the separate catalog CAS.
   Concurrent changes to other snapshot names can be merged by reloading the
   catalog; a colliding name must not silently replace an existing snapshot.

Why this can establish a common cut: a matching unique, non-reused token means
that inode did not change between its capture and validation observations. Each
of those intervals includes T, so every accepted reference was current at T.
Once captured, later head changes do not invalidate the immutable manifest.
The snapshot reader resolves all child IDs through its manifest, never through
live heads. Missing entries/dependencies are errors, not permission to fall back
to the current file.

This requires linearizable head reads, immutable retained revisions/pages, no
head-token reuse or rollback, complete graph validation, and no concurrent offline
GC. An arbitrary S3-compatible provider is not assumed to satisfy those conditions
without validation. The model assumes them; it does not test a provider.

Heavy write or lease activity may prevent a full validation pass. Retry must be
bounded and report busy/conflict, rather than promise a wait-free snapshot or
silently return a mixed state. This is O(reachable inode heads) capture/validation,
not an O(1) root snapshot. Offline capture is still a useful first implementation.
Unsynced client buffers are excluded in either case. The boundary is a state of
committed individual objects, not an application-coordinated checkpoint.

## Current code conflicts that must be resolved before integration

| Location / behavior | Required change |
|---|---|
| `volume::publish_raw` overwrites the current inode | Stage a revision first, then publish its head with the same exact ETag fence. |
| `FileSession::commit_generation` / `PendingEdits::check_rebase_conflicts` | Keep the byte/EOF/attribute merge policy; load the winning revision after a stale head. |
| `publish_file_expected`, namespace edits and leased directory publication delete retired index pages | Retain historical file AND directory index pages until offline reachability proves they are unused. Preserving only old inode bodies is insufficient. |
| Directory entries store child inode IDs | Snapshot readers resolve IDs through the captured map and deduplicate hard links. |
| GC starts only from the current root | Add all published snapshot manifests/revisions and their file/directory index pages/data packs as roots. Recognize any new reserved object namespace. |
| inode AEAD binds the actual S3 key | A revision at a new location needs a correctly sealed envelope for that key; copying the existing encrypted inode bytes to a new key fails authentication. |
| create/clone, link counts, metadata updates, leases and directory retirement also publish inodes | Cover all of these paths; versioning only fsync misses metadata and topology changes. |
| Destination-first cross-directory rename and separate nlink updates | A snapshot can capture a real intermediate state. Versioning does not add a multi-object namespace transaction or repair prior interrupted operations. |

The existing common publication method is a useful integration boundary, but
page retirement occurs in multiple callers. Intercepting head PUT alone is not
sufficient. Head fencing must still stop stale lease holders; do not convert their
exact-CAS failures into automatic rebases.

## Retention and deletion

Mark from current reachable heads and published snapshot manifests through their
immutable revisions, index pages and packs. Data IDs/keys and record ciphertext
already support reuse without a dependency on the source inode ID. Retention
must cover metadata as well as file data.

Unpublished candidates/manifests are orphan candidates for exclusive offline GC.
Do not delete them based solely on a failed/uncertain PUT response while clients
or snapshot builders are active. Catalog removal releases a snapshot's roots;
physical deletion remains offline.

Parent lineage is not automatically an owning retention edge. Following every
parent from a live head forever would prevent history reclamation. A retention
policy must distinguish explicitly saved revisions from optional ancestry, and
allow unknown commit outcomes when the needed lineage is no longer available.

## Executable review

Run the separate standard-library model:

```sh
python3 scripts/check-snapshot-versioning.py
```

The 13 checks cover independent inode CAS, disjoint rebase, equal-byte/ABA overlap,
append first-winner behavior, competing same-generation candidates, unpublished
orphans, impossible single-pass snapshots, value-only ABA validation, incomplete
snapshot maps, missing dependencies, metadata-page retirement/GC, catalog races
and ambiguous head acknowledgements.

The exhaustive check enumerates 4,620 order-preserving interleavings of one
collector/validator and two writer actors, including directory unlink/hard-link
changes. All 471 accepted captures equal the modeled common cut; 4,149 captures
require retry. These are bounded safety checks, not a performance success rate,
an unbounded proof, or tests of the production storage/crypto/merge implementation.
