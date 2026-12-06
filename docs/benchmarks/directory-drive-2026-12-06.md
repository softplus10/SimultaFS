# Directory operations through rclone / Google Drive

Measured on 2026-12-06 (Asia/Tokyo). Baseline: `9bce271`; candidate: `4f726db` (the earlier lease-based optimization).
These are historical results; current format/publication uses
[atomic namespace transactions](../atomic-namespace.md).
The [aggregate JSON](directory-drive-2026-12-06.json) contains every measured
phase, S3 status count, Drive method count and request latency summary.

## Results

Two sequential runs of each binary, each on a fresh UUID volume and a fresh
loopback gateway. Times below are arithmetic means, not statistical confidence
intervals. Counts are per operation; ranges show variation between runs.

| Operation | Baseline seconds | Candidate seconds | S3 requests before → after | Drive requests before → after |
| --- | ---: | ---: | ---: | ---: |
| mkdir in root | 15.156 | 9.229 | 7 → 6 | 22 → 14 |
| mkdir below a directory | 26.000 | 15.117 | 13–14 → 12 | 38–39 → 24 |
| Cold listing with attributes, 4 files | 36.208 | 5.982 | 45 → 25 | 45 → 6 |
| Repeat listing with attributes, 4 files | 36.427 | 0.148 | 46 → 15 | 49 → 0 |

Root mkdir ranged from 14.32–15.99 seconds before and 8.65–9.81 after. Nested
mkdir ranged from 25.29–26.71 before and 14.96–15.27 after. Cold listing ranged
from 35.53–36.88 before and 5.86–6.11 after; repeat listing was 36.05–36.81
before and 0.146–0.150 after. Creation remains expensive; this is not a claim
that Drive now behaves like a local filesystem or native S3.

Each volume contained an inline parent directory, a nested directory and four
512-byte files. Files were fsynced before measurement. Cold listing followed
unmount/remount; each listing also waited 1.1 seconds, exceeding the unchanged
one-second FUSE directory attribute TTL. Client settings were `--parallelism 2`,
`--s3-requests 8`, and a 300-second operation deadline. Debug binaries used the
same locked dependencies on Linux x86_64. Results are a small controlled
workload, not a large-directory or throughput benchmark.

## What the requests show

A root mkdir previously issued 4 PUTs: new inode, lease acquisition, directory
edit and lease release. The candidate combines the final two into one exact-ETag
CAS. A nested mkdir still leases both the root and parent; it drops from 6 to
5 PUTs, retaining the independent topology guard.

Each PUT in this gateway entails several Drive calls: temporary-object upload,
path/metadata queries and publication via move/update. The measured root mkdir
therefore drops from 22 to 14 actual Drive requests; nested mkdir drops from
38–39 to 24. Repeated parent reads also become conditional cache validations.

On the first cold listing run, the baseline sent 45 S3 GETs and performed 45
Drive downloads. The candidate sent 25 S3 GETs: 6 returned bodies and 19 returned
304. On repeat listing, all 15 candidate GETs returned 304 and none caused a
Drive API request. There is still a remote S3 validation on every metadata read;
these are not unchecked local cache hits. Native S3 providers still receive the
conditional GET even when the response body is avoided.

Fewer S3 requests during listing are also partly a consequence of finishing
within the existing FUSE attribute TTL: attributes delivered by READDIRPLUS
remain usable for the application's following stat calls. The PR does not
increase that TTL or remove validation from new opens or mutations.

## Consistency and bounds

- The cache stores only ciphertext and the server ETag. Reuse requires a signed
  conditional GET and an actual 304 response. A changed object returns its new
  body; deletion and access errors never return cached content.
- Data-pack/range reads and ambiguous-PUT exact-byte readback stay uncached.
- The cache is shared by connection clones and bounded to 128 entries, 8 MiB of
  payload, 256 KiB per object, and 1 KiB each for cached keys and ETags. This is
  additional bounded SDK-client memory, not an increase to the plaintext budget.
- Final mkdir publication consumes its parent lease and clears it in the same
  conditional PUT. Owner deadlines, exact acquisition ETags, contention retries
  and separate root topology leases remain in force. An expired reply is still
  reported as a conflict even if its PUT applied.
- Unit regressions cover version changes, access denial, deletion, read limits,
  a delayed 304 racing a newer read, stale lease holders and a final CAS reply
  arriving after its holder deadline. Existing namespace, cycle, rmdir-race,
  indexed-directory and writeback tests remain part of the full suite.

The real two-mount check passed cross-client creation, content/size refresh,
disjoint mkdir, same-name mkdir with one published winner, nlink validation,
same-parent file rename and deletion after another client had cached the file.
Expected EAGAIN contention can be retried by that check; it never treats a
failed call as a successful publication.

An additional multi-directory **directory rename** probe returned EAGAIN on
Drive. It is not included among the passing checks. That path still acquires
multiple 30-second leases and is unchanged by this mkdir optimization; this PR
does not establish that all namespace operations fit that deadline. There is
no new transaction recovery or claim of atomic multi-object rename.

## Reproduce and interpret the instrumentation

With provider S3 credentials exported and a configured Drive remote:

```sh
python3 scripts/bench-directory-drive.py \
  --binary /path/to/baseline/simultafs --label baseline \
  --work-dir /private/directory-benchmark-baseline
python3 scripts/bench-directory-drive.py \
  --binary target/debug/simultafs --label candidate \
  --work-dir /private/directory-benchmark-candidate
python3 scripts/check-directory-consistency.py \
  --binary target/debug/simultafs --work-dir /private/directory-consistency
```

The benchmark defaults to `~/.config/rclone/rclone.conf`, `drive-buckets:` and
`~/.local/bin/rclone`; flags can override them. It uses its own loopback gateway
and a fresh test prefix, never an existing user volume. Gateway flags match the
synchronous production behavior: `--vfs-cache-mode=off
--disable=!PartialUploads --etag-hash=MD5`. Polling is disabled to isolate
foreground requests; the directory cache remains one minute. The production
gateway is neither restarted nor reconfigured.

A transparent local proxy counts S3 HTTP attempts and times each full response.
The gateway's `--dump=headers --use-json-log` records outgoing Drive HTTP
requests and responses, including retries. Authorization headers are redacted
by rclone; bodies are not dumped. OAuth configuration copies and raw header logs
stay in the private work directory and must not be published. `report.json`
contains only aggregate method/status counts and timings, without keys, tokens,
object IDs, paths or filenames.

Drive latency is request-to-response-headers (not complete streamed-body time).
S3 latency includes the response body. Summed request durations can overlap and
must not be read as elapsed wall time. The report separately records operation
wall time. Non-Drive requests are excluded from Drive counts. Baseline's repeated
listing also performed three Drive directory-cache list refreshes per run.

Successful benchmarks unmount, remove their UUID volumes and delete their
copied OAuth configuration and disposable password. The consistency check
unmounts and deletes its password, and leaves a private `cleanup.json` containing
the unique prefix for explicit removal after inspection.

Longer-lived unchecked metadata TTLs and asynchronous rclone VFS write caching
were not used: they would change cross-client freshness or the meaning of an
acknowledged write. Further work can reduce READDIRPLUS pagination/attribute
request amplification and shorten multi-directory lease critical sections
without changing those contracts.
