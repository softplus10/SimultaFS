# Encrypted persistent writeback: MinIO/FUSE (2026-12-08)

This comparison uses a disposable localhost MinIO bucket and unique test prefixes.
Both clients are unoptimized debug builds with default features, two upload slots,
eight S3 request slots, a 20-second metadata TTL, a 2,000 ms writeback delay and a
32-file batch limit. The pending queue resides on the host's XFS filesystem;
it is not tmpfs. Compilation and other test suites were stopped during this run.
Production gateway configuration and Drive data were not changed.

The baseline is `dc56b9f`, whose runtime source matches merged main `4cdc8c6`.
The new client enables a 64 MiB encrypted persistent queue. The synthetic input is
96 files of 4,096 bytes, copied using ordinary `cp -a`, followed by fsync of every
file. Startup, format, crash checks and remount verification are outside the copy
counters. Every file is checked byte for byte after a normal unmount/remount.
Counts include actual HTTP attempts; upload bytes count request bodies, excluding
headers. This is a single local sample, not a throughput or tail-latency guarantee.
Tree IDs and timer grouping can change page counts between runs.

| Metric | Baseline | Persistent queue + shared packs |
| --- | ---: | ---: |
| Data pack PUTs | 96 | 17 |
| Namespace root PUTs | 100 | 115 |
| Namespace page PUTs | 258 | 296 |
| GETs | 2 | 2 |
| All HTTP requests | 456 | 430 |
| Data pack body bytes | 397,056 | 397,056 |
| All request body bytes | 2,578,497 | 2,806,791 |
| Copy seconds | 27.694 | 37.917 |
| Final fsync seconds | 1.440 | 1.693 |
| Copy + fsync seconds | 29.134 | 39.610 |

Data PUTs fell 82.3% and total HTTP requests
fell 5.7%. Upload bodies increased
8.9%, and completion took
36.0% longer.
This feature adds crash recovery and reduces data PUTs; the sample does not show
an overall copy-speed improvement. Durable checkpoints add local file/directory
syncs. Delaying data across independent CREATE operations also separates some
publications that previously shared a namespace commit, increasing root/COW work.
The copy remains dominated by metadata and durability costs. This run does not
measure separate causal timings for each source of overhead or predict Drive speed.

A deterministic library regression stages 32 files of 4 KiB before draining the
shared writer and verifies **one pack PUT and one root CAS**, including all contents.
Another regression verifies that exact-64-KiB writes do not upload prematurely.
Real `cp` groups fewer files because CREATE calls still await remote publication
and the background timer can expire before 32 files accumulate.

## Crash and conflict checks

The same real MinIO/FUSE script passes all of these before measuring the copy:

- An accepted 4 KiB file has an encrypted local record and zero data PUTs; SIGKILL
  terminates the client before publication. A separate mounted client commits an
  independent file. Recovery preserves both files and uploads the pending file
  with one pack PUT and one root CAS. The recovery/read sample uses ten requests.
- A second restart performs no duplicate data upload.
- After another crash, a separate client changes the same inode. Recovery exits
  before mounting, performs no PUT and retains the encrypted local intent. The
  foreign client's bytes remain unchanged.

Sixteen targeted library regressions also cover a lost local ACK, preserving a
newer foreign size/cache generation, disjoint rebase followed by restart, sparse
shrink/extend history, shared-upload failures, destination binding/authentication,
exclusive cache ownership, pending-byte quotas and failed directory syncs that
must retain the previous acknowledged record. Unpublished clone/share construction
must not create recovery records.

The crash model is process SIGKILL and injected I/O failures, not physical host
power loss. Power-loss durability requires working file/directory fsync and storage
that honors it. Explicit fsync still waits for the S3 root CAS; it does not prove
that a writeback gateway has flushed data to Drive. Pending records are removed
at the existing successful S3 publication boundary.

## Reproduction

Build baseline and candidate separately and verify the executables before copying
them to stable paths. Do not let a shared target directory substitute an older
unhashed executable for the intended build. SHA-256 of the measured binaries:

- Baseline: `d9f9a6a85aeac4df3941ba9964e804ff2091a16e6328c9ea149d77f4a130e30d`
- Candidate: `c1620fa71f8fe23c505ceba5a0e48c7d083abf600ffbda687fc76b511af1abea`

With an existing disposable localhost MinIO bucket and its `S3_*` environment:

```sh
python3 scripts/check-persistent-writeback.py \
  --binary /private/candidate/simultafs \
  --baseline-binary /private/baseline/simultafs \
  --password-file /private/test-password \
  --work-dir /tmp/pwb-unique-run \
  --output /tmp/pwb-result.json --files 96
```

See [configuration and recovery semantics](../encrypted-writeback.md). The script
also runs in S3/FUSE CI without a baseline binary to verify crash recovery,
intervening-client behavior, exact contents and cross-file packing.
