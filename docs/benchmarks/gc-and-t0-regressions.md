# Large GC and T0 snapshot regressions

These are functional S3/MinIO checks, not a throughput or durability benchmark.
A disposable loopback MinIO instance used tmpfs for its backend. Namespace sweep
candidate spools used the host's disk-backed `/tmp`, with anonymous mode-0600
files. No production Drive volume or gateway configuration was changed.

| Case | Verified result |
| --- | --- |
| Large live tree and saved view | 4,106 live inodes and 4,106 saved inodes survived exclusive GC using the default 100,000-object inventory budget. |
| Retired physical history | Injected 100,005 unreferenced objects under `namespace/`; sweep reclaimed 101,639 objects including previous setup revisions/pages. The injected prefix was empty afterward and the saved directory still listed all 820 files. |
| Large logical prune | Removed 1,350 unreachable logical revisions in one inventory-guarded root transaction; live and saved file inodes remained readable. |
| Concurrent clients | One independent client published 120 metadata updates while another captured 12 snapshots and a third read them. Saved fields were consistent and remained unchanged after exclusive GC. |
| Deterministic T0 race | Gating catalog upload while another root commits preserves the earlier tree and reuses one prepared catalog revision rather than copying/recapturing metadata. |
| Root-scan bounds | A 5,000-key scan and prune succeeds; observed root changes abort both read-only and writing scans. Ordinary 4,096-read / 1,024-write limits and a smaller caller deletion budget still reject excess work. |
| Spool failure | `/dev/full` causes a flush error before a namespace deletion reader is returned; successful spools have no linked directory entry. |

Local Rust all-target tests passed: 243 passed, 12 environment-gated tests skipped.
Native MinIO coverage comprises 11 distinct passing tests: the original full run
included the 100k history case, followed by a final non-scale run covering logical
pruning and the remaining 9 tests. The large physical-history path is unchanged by
the subsequent logical-delete budget extension. Additional focused tests validate
that inventory budgets below 1,024 are enforced. Fmt/clippy and diff checks passed.

## Reproduction

Use a disposable S3 bucket with the normal `S3_*` environment, initialize it with
`simultafs format --create-bucket` under an isolated setup prefix, then run:

```sh
cargo test --locked --test volume_minio -- --ignored --test-threads=1 --nocapture
```

The 100k regression intentionally performs hundreds of thousands of signed S3
requests; it may take many minutes in a debug build. The integration CI budget is
60 minutes to include this case and the existing mounted-client checks. For a
focused logical-prune check, filter on
`gc_prunes_more_than_1024_unreachable_logical_revisions_atomically`.

GC is still offline. Stop every writer, snapshot reader, uploader and administrator
before physical reclamation. Root ETags detect observed changes but do not fence
unpublished uploads. T0 capture is online and records a consistent committed state
observed during the call, which can precede the catalog-publication CAS.
