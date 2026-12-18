# GC protocol and Rust mapping

Run `scripts/check-gc-tla.sh` with Java. The runner checks the TLC 1.7.4
jar digest and expects a named counterexample for each injected fault.

The projections use one namespace register R and one GC register G. R selects
content, the winning delta chain, the floor, the current upload epoch and a
unique active scan. G selects live and snapshot-only COW trees, applied
and cleaned generations, the cleaned epoch, the completed scan and a deletion queue. A collector
can stop between any two durable transitions. Recovery uses those same steps.

| Model action | Rust operation and durable effect |
| --- | --- |
| Reservation PutLog, AckLog, PutMember | The upload queue persists one encrypted batch before releasing member PUTs. |
| Reservation PublishCAS, Rebase, CloseCAS | NamespaceStore::commit checks the full range of first-use receipts against (closed_epoch, current_epoch] on each attempt. The content CAS links the tree and its exact delta. |
| GenerationRC Publish, Capture | Publish net pack changes and final inode link counts. Forbid resurrection, reseal snapshot-only restores, fence the original source generation on rebase. |
| SnapshotRC BeginR | gc_begin rotates only when due, raises the floor and captures the tree, catalog and delta head under one R CAS. plan_collection chooses an expired prefix through the retention boundary. |
| SnapshotRC InstallG | Fold (applied,cut] in order. A first zero counts every catalog entry and retained drop whose source is in [birth,death). Already pinned zero rows subtract matching drops in this prefix once. gc_install conditionally publishes both RC roots, cut, scan ID and exact physical keys together in G. |
| SnapshotRC FinishR | Close only the matching scan after G has consumed it. Writers keep appending. The delta reader stops at G.applied without dereferencing an older link. |
| SnapshotRC Delete, AckG | gc_resume drains the named queue idempotently after R closes. A G CAS acknowledges that queue and advances cleaned only after all deletes succeed. |
| SplitOrphan Prepare, InstallG, PeerG | Each proposal uses the G revision read before checking the R scan. Even idle completion changes G so a stalled collector cannot win after its scan closes. |
| SplitOrphan CloseEpochR, MarkG, Sweep | Defer under a scan or pending work. Fence new uploads, mark both RC trees and unconsumed logs. Check closed_epoch, active scan, G revision and pending queue before deleting. Ordinary content commits preserve this fence. |
| EpochCollision Reserve, Put | The reversible physical address binds type, epoch and object identity. The authenticated batch precedes create-only upload. A collision never grants authority over the existing bytes. |
| EpochCollision Advance, Commit, Retry | The model combines issuance and closure. In Rust, R can advance allocation independently and closes only the prefix whose two-hour grace has expired. The model covers the special case with at most two open epochs. Resolve an uncertain previous CAS before checking first publications against the new R. Old live references remain valid. |
| EpochCollision Retire, Select, Delete | G can retire an open object logically. Leave its reservation intact until the epoch closes and exclude it from physical deletion. Repeated stale DELETEs are confined to that cohort, including when a later writer draws the same UUID. |
| PackRetry Publish, Resolve | `NamespaceStore::commit` resolves a lost CAS reply before reporting `UploadEpochExpired`. The queue preserves this reason across replies. An unresolved outcome or a stale inode never authorizes replacement. |
| PackRetry Reserve, Upload | `FileSession` handles definitive expiry within its bounded commit loop. `UploadPipeline::discard_expired` drops staged records through the closed epoch. `seal_gaps` reads their remaining ranges from the spool and the pack writer reserves new addresses before PUT. Committed extents, open grants and local WAL IDs stay intact. |
| WalReservation Prepare, Put, Crash | Keep encrypted local bytes through publication. A retry can bind them to a new epoch without changing the logical identity. |
| WalReservation Commit, Ack, Sweep | Read the remote ledger before replay. The remote CAS covers the new physical binding and ledger together. Only then may the cache discard the local record. |
| WalRetirement ReadR, CheckG, DeleteCAS | gc_resume_batch captures an R transaction, verifies the exact manifest is still pending in G and requires an unchanged root before dropping a journal binding. gc_forget_seals runs only after G acknowledges the processed keys. Rust can publish the remaining suffix in the same CAS. Only the last acknowledgement advances cleaned. |
| Reservation ConfirmAbsent, DropLog | Keep the log through uncertain deletion. Zero rows are owned until the durable deletion queue takes over. |

The first two models check single-object lifetime and upload safety independently.
GenerationRC abstracts compaction as one logical transition. SnapshotRC refines
its publication with two CAS operations and models two snapshot IDs, possibly
with identical source generations. Its oracle checks the count against retained
views independently of the interval calculation. A deleted snapshot remains
protected until the prefix covers its removal. SplitOrphan isolates the race
between a stalled installer, a competing GC and a reservation sweep.
SnapshotRC checks exclusive membership of live and pinned rows. WalReservation
checks crash recovery, ledger coverage and retry across an epoch boundary.
EpochCollision uses two writers, two UUIDs and three epochs. Publishable requires that a prepared writer can still commit across an issuance while its epoch remains open. It allows stale PUTs
and arbitrary repeats of selected deletes, even after a new publication.
It checks content ownership as well as physical presence. WalRetirement
checks a delayed delete against peer completion and logical ID reuse. An abandoned late PUT
can still leak. The other projections use symbolic unique keys to isolate GC.

| Projection | Distinct states | Negative controls |
| --- | ---: | ---: |
| GenerationRC, four content generations | 45,826 | 4 |
| Reservation, two batches and one epoch | 38,113 | 6 |
| SnapshotRC, four generations and two IDs | 17,717 | 8 |
| SplitOrphan, one scan and one page | 25 | 3 |
| WalReservation, one pending member | 95 | 3 |
| EpochCollision, two writers with reuse | 7,187 | 6 |
| WalRetirement, two workers and a reused ID | 24 | 3 |
| PackRetry, two dirty ranges and three closures | 221 | 4 |

PackRetry starts with two completed uploads in different open epochs. Closure
can race a replacement PUT or resolution of an uncertain CAS. The controls
exercise publishing expired data, latching expiry, replaying a successful CAS
and discarding an open pack. Under weak fairness of writer steps and bounded
closure, the session eventually completes without another external barrier.
Each range represents one physical pack. The
Rust tests also check the bytes read back and the number of actual PUTs.

These finite checks assume linearizable register CAS, injective physical naming,
and one contiguous lifetime per physical identity. Eventual cleanup also
requires no PUT arriving after absence was confirmed. Reservation also checks eventual cleanup under weak fairness.
The projections abstract the COW layout, real clocks, multi-object jobs,
physical storage failures and the Rust implementation. The tests cover
those boundaries separately.
