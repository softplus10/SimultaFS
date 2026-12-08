# Delayed-writeback gateway and online GC

The reader heartbeat updates `namespace/root` every 30 seconds. A purely idle
60-second upload delay can otherwise postpone this object indefinitely.

The pinned rclone candidate includes the cached replacement/recovery fixes and
`--vfs-write-back-max-age` (default five minutes; zero disables the bound). It
persists the first unflushed modification time in cache metadata, carries that
time across the temporary-file replacements used by S3 PUT, caps the writeback
deadline and flushes an overdue destination before replacing it again. Closing
an overdue in-place write also flushes it. A subsequent replacement cannot keep
cancelling that synchronous overdue flush. Other object keys retain their normal
idle writeback behavior. Remote upload failures are reported and queued for retry;
a maximum age is not a guarantee of remote availability or durability on a failed
backend. Choose the maximum age for the desired backup delay and backpressure.

Build an isolated candidate without modifying the running executable or service:

```sh
./scripts/build-rclone-gateway.sh /tmp/rclone-drive-s3-candidate
python3 scripts/check-rclone-writeback.py \
  --rclone /tmp/rclone-drive-s3-candidate \
  --work-dir /tmp/rclone-writeback-check-unique
```

The script verifies upstream v1.76.0 commit
`e982ff36668f5130d94b4f70409babb3d964df42`, applies both repository patches and builds
a gateway with Drive, local and memory backends. It does not read a Drive config,
change systemd, restart a service or migrate an existing cache. Runtime rollout
requires the operator to select the candidate and desired maximum age separately.
Keep the gateway's persistent full cache and the natural Drive PartialUploads
capability; do not force `--disable=!PartialUploads`.

The standalone checker uses a disposable local backend. It checks conditional
publication with eight concurrent writers, authoritative cached GET/HEAD data and
ETags, cache replacement growth/shrink, process-crash recovery and final backend
readback. The maximum-age phase replaces an object every 150 ms with an idle delay
of 10 seconds and a maximum age of two seconds. It restarts while dirty and requires
the backend to advance at least twice while replacements continue, followed by an
exact final byte comparison. This validates gateway mechanics, not Google Drive
availability or power-loss durability. Production data is untouched.
