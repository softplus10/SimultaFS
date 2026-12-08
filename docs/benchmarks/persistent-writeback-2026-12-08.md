# Encrypted WAL and local namespace: MinIO/FUSE (2026-12-08)

The timing sample below describes `4a69c70`, before the subsequent review fixes.
Those fixes have separate correctness checks; the timings are not a measurement
of the latest PR head.

A disposable localhost MinIO bucket and unique prefixes were used. Both binaries
are default-feature debug builds, with two upload slots, eight S3 request slots,
a 20-second metadata TTL, a 2,000 ms background delay and a 32-file batch limit.
The encrypted queue is on host XFS, not tmpfs. No compilation or other test suite
ran during measurement. Production gateway and Drive data were untouched.

The baseline runtime matches merged main `4cdc8c6` (`dc56b9f` control binary).
The candidate enables a 64 MiB encrypted WAL and local namespace acknowledgement.
Input: 96 files of 4,096 bytes, copied by ordinary `cp -a`, then explicitly fsynced.
Format, startup, crash checks and remount verification are outside copy counters.
Every file is verified after remount. Counts include actual HTTP attempts; bytes
are uploaded bodies, excluding HTTP headers. Timer grouping and random tree IDs
change page counts. This is one matched local sample, not a latency guarantee.

| Metric | Main baseline | Encrypted WAL + local namespace |
| --- | ---: | ---: |
| Data object PUTs | 96 | 96 |
| Namespace root PUT attempts | 99 | 10 |
| Namespace page PUTs | 239 | 34 |
| GETs | 2 | 0 |
| All HTTP requests | 436 | 140 |
| Upload body bytes | 2,320,282 | 680,403 |
| Copy seconds | 26.079 | 21.358 |
| Final fsync seconds | 1.414 | 2.937 |
| Copy + fsync seconds | 27.493 | 24.294 |

Requests fell 67.9% and upload body bytes fell
70.7%. Visible copy time fell
18.1%; copy plus remote fsync fell
11.6%. The candidate
leaves more work for final fsync; copy completion is a local durability boundary,
not proof of remote publication. Local WAL work and one data upload per inode
remain. This sample does not separately attribute all remaining CPU/disk costs.

## Phase counters and earlier iteration

The baseline copy phase used 436 requests; final fsync
used 0. The candidate copy phase used
127 requests and final fsync used
13. Both candidate phases used zero GETs. A clean
barrier uses the single worker's completed-publication ordering instead of reading
the root again. Pending changes still publish and validate through root CAS.

An earlier WAL iteration used 239 requests, including 95 GETs, and took 26.46 s
including fsync. Those GETs were primarily redundant clean barriers, not the
steady-state copy path. A separate regression verifies cached-page writes need
no synchronous root GET in local mode and that a later CAS cannot overwrite a
foreign edit. The original PR iteration (`1753ac8`) instead shared packs across
files and took 39.61 s for copy+fsync. That upload policy was canceled; its old
17-pack result is not a claim about this implementation. New objects stay within
one inode, so the candidate correctly performs 96 data PUTs.

## Correctness checks

The same real MinIO/FUSE script verifies:

- SIGKILL after a durable 4 KiB write, before its first data upload, with pending
  directory/inode creation recovered too; an independent client's commit survives.
- Recovery uses one data PUT; a second restart does not replay it again.
- A same-inode remote edit isolates the file and retains encrypted pending bytes;
  another pending file recovers and new healthy writes continue on the same mount.
- Two persistent clients concurrently create files from the same root. All eight
  independent data files survive; same-name creation is isolated to one client.
  This run observes one failed root CAS, followed by successful revalidation.
- Ordinary copy, explicit synchronization, normal shutdown and exact remount reads.

Library coverage includes WAL grouping with rollback of one failed job, local
acknowledgement before root CAS, mixed link/rename/unlink replay, restart recovery,
backend failure without blocking unrelated admission, conflict persistence,
remote cached-page conflicts, sparse writes, quotas, identity/authentication,
upload failures and lost acknowledgements. Legacy multi-inode packs are explicitly
constructed to verify GC keeps them until the last reference is removed, although
new uploads no longer create them.

The crash model is SIGKILL and injected I/O errors, not physical host power loss.
Fsync still relies on the S3 gateway's acknowledgement contract; it does not prove
that a deferred gateway has flushed to Drive. Online GC remains a separate design.

## Reproduction

Keep binaries in separate stable paths and verify hashes. Measured binaries:

- Baseline: `d9f9a6a85aeac4df3941ba9964e804ff2091a16e6328c9ea149d77f4a130e30d`
- Candidate: `1ed221d13aee89ec3a6c5cd4b83e2bbf6dd978b04f1e2c637374941b06bb2c25`

```sh
python3 scripts/check-persistent-writeback.py \
  --binary /private/candidate/simultafs \
  --baseline-binary /private/baseline/simultafs \
  --password-file /private/test-password \
  --work-dir /tmp/pwb-unique-run --output /tmp/pwb-result.json --files 96
```

A disposable localhost MinIO bucket and `S3_*` credentials are required. The
script also runs in S3/FUSE CI without a control binary. See
[configuration and recovery semantics](../encrypted-writeback.md).
