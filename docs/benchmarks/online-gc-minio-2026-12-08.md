# Online GC validation — 2026-12-08 UTC

Branch `codex/online-gc`, based on main `f362d88`. The real-store tests used a
disposable local MinIO instance, a dedicated test bucket and independent random
volume prefixes. Production gateway, Drive and existing volumes were untouched.

This is correctness validation, not a matched performance comparison.

| Real MinIO test | Result |
| --- | --- |
| Independent writer creates 32 files while another client collects | All files and contents remained readable from both clients. The first collection deleted 41 physical objects; the next collection deleted none. |
| Shared pack, snapshot and unlinked-open file | Old data survived while referenced and was collected after the last protection disappeared. New committed data remained readable. The final run deleted 7 objects, including one pack. |
| DELETE failure after durable plan publication, followed by process-state teardown and reopen | An unrelated write succeeded with the plan pending. A newly opened volume resumed 10 planned deletions, removed the old pack and preserved the new data and unrelated file. |

All three real MinIO tests passed in 48.02 seconds. Physical deletion counts include
old history objects; compaction uploads replacement history and manifests, so these
counts are not a net reduction in stored objects or bytes. The interrupted-deletion
test injects failure at the DELETE boundary and discards in-memory Volume state;
it does not simulate loss of the MinIO disk or operating-system process kill.

```sh
cargo test -j1 --locked --all-features --test volume_minio online_gc \
  -- --ignored --test-threads=1 --nocapture
```

Local checks:

- The all-target/all-feature Rust suite passed 351 tests, with 17 environment-
  dependent tests ignored, before the final pending-pack birth-stamp correction.
- After that correction, all 15 online-GC regressions and all 12 pack regressions
  passed, along with the three real MinIO tests above.
- All-target/all-feature Clippy passed with warnings denied; Rust formatting and
  five Python profiler regressions passed. The no-default-features build check
  also passed.

The online regressions cover reader expiry and fencing, heartbeat-only contention,
old indexed views, shared last-reference releases, deleted-but-open snapshots,
revival followed by another death, offline/online GC transitions, unpublished
preparations, retention and dry-run behavior. FUSE runtime behavior and the
production delayed-writeback gateway were not exercised in this run. In particular,
the gateway needs maximum-dirty-age flushing for a continuously heartbeating root;
see [online GC](../online-gc.md).
