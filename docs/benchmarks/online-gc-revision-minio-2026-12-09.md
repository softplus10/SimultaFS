# Online GC revision validation — 2026-12-09 (JST)

Implementation: `02af3e8`; integration fixture correction: `7277852`.
All endpoints, prefixes, passwords and caches below are disposable. No production
gateway, existing volume or local-only migration tool was changed.

## Scope and results

| Check | Result |
| --- | --- |
| All-target/all-feature Rust suite | 363 passed; 20 environment-dependent cases ignored |
| Unfiltered real-MinIO integration suite | 19 passed; 0 failed / ignored; 869.46 seconds |
| All-target/all-feature Clippy, warnings denied | Passed, including final fixture revision |
| Formatting and no-default-features build | Passed |
| Python profiler regressions | 5 passed |
| CI three mounted clients, scaling, mmap and offline GC | Passed |
| Mounted gated writeback / shutdown checks | Passed |
| Mounted encrypted persistent writeback recovery | Passed |
| rclone VFS cache/common packages | All four packages passed |
| Focused rclone maximum-dirty-age race detector | Passed |
| Gateway conditional publication / recovery probe | Passed |

Both workflows passed at code commit `7277852`:
[Rust](https://github.com/softplus10/SimultaFS/actions/runs/48138920811)
and [S3/FUSE integration](https://github.com/softplus10/SimultaFS/actions/runs/48138920816).
CI runs 18 real-MinIO cases and all mounted scripts; its manual-only >100k case
was additionally included in the local unfiltered 19-case run above.

The Rust suite's 19 ignored MinIO cases are run separately using:

```sh
cargo test -j1 --locked --all-features --test volume_minio -- \
  --ignored --test-threads=1 --nocapture
```

The final MinIO run uses the pinned real MinIO source build
(`DEVELOPMENT.GOGET`, Go 1.27.3) on an isolated loopback endpoint with a tmpfs
data directory. This exercises the real conditional S3 protocol, encrypted
objects and restartable client state. These timings are not physical-disk
throughput, power-loss durability or Google Drive measurements. An earlier
disk-backed run passed 18 cases and exposed a stale clustered-inode fixture;
that fixture was corrected without changing its reclamation assertions.
An overlapped local run also encountered an S3 transport reset in the concurrent
snapshot test and mounted FUSE check; those attempts are not counted as passes.
The final full run is isolated from local compilation and mounted workloads.

## Regression evidence

- The >100k case physically deleted **100,540** retired objects while preserving
  **4,106 live inodes and 4,106 snapshot inodes**. It verified the final physical
  LIST was empty and read a snapshot directory afterward. Preparation plus
  collection took 651.568 seconds in that run.
- Automatic collection completed during **30 independent foreground commits**,
  removed the retired pack and read back the current file. The scan
  test delays history GETs by 8 ms; its writer continues until collection finishes.
  An earlier version delayed every page load, including the collector's OCC
  revalidation, and repeatedly exhausted that slower writer's CAS budget. The
  corrected fixture isolates history-scan progress; the 90-second timeout and
  concurrent-writing / physical-deletion / data-readback assertions remain.
  General root-CAS fairness under arbitrarily asymmetric writer latency is not
  guaranteed by this protocol.
- The large real-data case uploads **1,100 encrypted 64-KiB packs** (68.75 MiB),
  checks file bytes, truncates and reclaims them using durable bounded release
  jobs. Separate **4,200-pack unit fixtures** exercise the old 4,096-read-set edge
  for truncate and unlink. Those unit fixtures authenticate metadata but use
  synthetic pack bytes which are never read as file data.
- Original offline GC, snapshot/open-unlinked/shared-pack protection, stale CAS,
  independent-client namespace updates, large logical pruning and interrupted
  manifest deletion are included in the integration suite.
- Mounted persistent recovery checks kill the client process, reopen its
  encrypted queue, preserve an independent remote commit and isolate a same-inode
  conflict. This is process-crash recovery, not host power-loss testing.

## Gateway candidate

The isolated candidate uses both pinned repository patches; it was not installed
into the running service. The local-backend probe produced one winner among eight
conditional writers and verified replacement growth/shrink, ETags, process-crash
recovery and exact final backend bytes.

With a 10-second idle delay, a two-second maximum dirty age and replacements every
150 ms, the backend advanced twice during 37 writes. The first flush occurred at
2.037 seconds. The probe restarted while dirty and verified final backend bytes
and clean cleanup. This validates the maximum-age mechanism, not Drive availability
or safety across independently cached gateways.
