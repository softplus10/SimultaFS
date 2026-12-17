# Batch reservations and deferred reference counts

The models use separate projections of the same conditional root register.
One tracks the contents of a batch across a failed writer and a restarted
collector. The other tracks one object's lifetime under sharing, older snapshot
captures and concurrent appends. Run `scripts/check-gc-tla.sh` with Java and
TLC 1.7.4. The script checks the jar digest and expects a specific counterexample
from every fault injection.

| TLA+ step | Rust responsibility |
|---|---|
| Reservation PutLog, AckLog, PutMember | Namespace upload queue. Persist one encrypted list for the ready batch and release its member PUTs only on success. |
| Prepare, PublishCAS, Rebase | NamespaceStore::commit. Check first-use receipts against the root epoch on each attempt. Link the generation delta and new COW tree atomically. |
| Deadline, CloseCAS | Orphan collector. Close elapsed deadlines in the root. A writer with an old ETag must revalidate. |
| Maintain, DeleteOrphan, ConfirmAbsent, DropLog | gc_ownership and orphan sweep. Traverse both checkpoint indexes plus the authoritative suffix. Keep control pages discoverable until superseded. Retry incomplete batches. |
| GenerationRC Publish | Transaction stages net pack edges and final inode link counts. A new pack requires upload evidence. Sharing uses a positive owner witness. Snapshot-only restore copies to a new identity. |
| Capture, Drop | Catalog edits carry the T0 generation. validate_reads fences T0 against floor after contention. Existing snapshots stay protected. |
| Begin, Install | gc_begin rotates the delta chain and advances floor. GC folds the exact prefix, writes both immutable indexes and CAS-installs them under the same scan identity while preserving concurrent appends. |
| Delete, Ack | gc_resume processes the durable manifest idempotently, then conditionally removes that exact manifest. Pending entries own the retired keys until acknowledgement. |

The RC model treats catalog-only edits as stutters on one object's clock,
assumes immediate retention expiry and uses a unique generation per content
change. It abstracts a winning signed delta by its resulting count. A scan
identity is consumed once. Losing proposals have no effect. The reservation
model assumes immutable unique keys and linearizable storage. Cleanup uses weak
fairness and excludes a PUT arriving after expiry and confirmation of absence.
Reader lifetimes, storage corruption, transport ordering and real-time bounds
are outside the proofs. These are finite checks, not verification of Rust.

## Bounded results

| Config | Generated | Distinct | Faults detected |
|---|---:|---:|---|
| GenerationRC, four content generations | 230,422 | 45,826 | resurrection, old capture, lost concurrent suffix, ignored registered snapshot |
| Reservation, two batches and one epoch | 138,689 | 38,113 | early PUT, missing rebase fence, skipped suffix, ignored control pages, early log removal, forgotten zero entry |

The first model checks prefix equality, terminal zero, the first zero
generation and protection of all registered views. The second also checks
eventual cleanup when deadline, epoch closure and sweep steps are weakly
fair. It permits one collector restart. Permanent control pages retain their
reservation until another durable record can take responsibility.
