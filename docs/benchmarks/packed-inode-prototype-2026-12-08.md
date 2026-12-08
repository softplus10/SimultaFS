# Packed radix inode prototype — 2026-12-08

This is a comparison experiment, not the selected production architecture. See
[the clustered inode table proposal](../design/clustered-inode-table.md). The new
inode B+Tree and separated file-content format have NOT been implemented.

Baseline is PR #11's cache/batch implementation. The candidate embeds copies of
small encrypted revisions (up to 2 KiB) in radix leaves, retains logical revision
UUIDs and external revision objects, and coalesces concurrent page downloads.
Both use 4,096-entry / 8 MiB ciphertext caches, an 8 MiB encoded-page cache budget,
a 20-second root-validation TTL, upload parallelism 2 and S3 request limit 8.
The comparison does not attribute PR #11's cache enlargement to packing.

Disposable MinIO, local debug binaries, fresh mount processes, `ls -ln`, 50 ms
added delay per S3 attempt during reads. Seeding and metadata-update measurements
use zero added latency. Bootstrap root/catalog pages touched during mounting are
not artificially flushed again. Other validation workloads ran on the same host;
these are individual observations, not stable production latency estimates.

| Foreground / background | Before GETs | Packed GETs | Before seconds | Packed seconds | Before response bytes | Packed response bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 300 empty | 320 | 15 | 6.01 | 1.22 | 107,106 | 92,621 |
| 1,000 empty | 1272 | 264 | 26.38 | 11.57 | 367,088 | 364,341 |
| 300 empty + 3,000 background | 494 | 194 | 9.31 | 6.00 | 302,175 | 847,045 |
| 128 × 4 KiB | 146 | 143 | 2.98 | 3.04 | 571,560 | 569,387 |
| 128 × 32 KiB | 148 | 143 | 4.49 | 4.59 | 4,244,634 | 4,239,735 |

For 300 foreground / 3,000 background inodes, the baseline performed 193 page GETs
and 301 revision GETs; the candidate performed 193 page GETs and one revision GET.
Thus the candidate removed per-inode external reads without creating directory
locality. 4/32 KiB inline file bodies exceed the packing threshold and still need
individual revision GETs. Repeated scans issued zero GETs in these validation
windows in both builds. Some candidate hot-scan timings increased; larger page
copies, cache processing and host load need separate profiling.

## Write/storage cost

Alternate chmod of one file 100 times in a 128-file volume, no snapshots or GC.
PUT-body bytes include overwritten roots; retained bytes below come from listing
physical S3 object sizes before/after the phase. Independently created random
volumes have somewhat different leaf occupancy.

| Measurement | Before | Packed |
| --- | ---: | ---: |
| PUT attempts | 400 | 400 |
| PUT body bytes | 379,473 | 555,950 |
| Additional physical bytes before GC | 78,973 | 255,450 |

The upload ratio was 1.47× and retained-byte growth ratio 3.23×.
The prototype does not save an inode PUT: external revisions are intentionally
retained. Keeping/reclaiming those copies is a separate design choice, not an
unmeasured saving. Small-volume empty-file results do not justify adopting this
breaking format for a large real workload.

## Reproduction

Use two executable builds with the same cache fixes, and separate work directories:

```sh
python3 scripts/bench-namespace-minio.py --binary /path/to/simultafs \
  --minio /path/to/minio --label packed --work-dir /tmp/packed-case \
  --rounds 1 --directory-entries 300 --background-entries 3000 \
  --metadata-cache-seconds 20 --latency-ms 50 --data-parent /dev/shm
```

For content-size controls add `--directory-file-bytes 4096` or `32768`. For
write/storage measurements add `--metadata-updates 100`. All endpoints, credentials,
data and mounts are generated locally; production Drive is untouched. Reports
contain aggregate attempts/bytes and physical inventory sizes, not signed headers.

Validation covers logical-key CAS rebase within a shared packed leaf, one download
for 16 concurrent cold reads, large external values, hardlinks across directories,
snapshot persistence, and malformed versions/lengths/paths. Existing corruption
injection tests now corrupt/delete canonical revisions, including their inline
forms, rather than only corrupting a redundant external copy. Real MinIO tests
passed for conditional PUTs, concurrent cached namespace/file mutations and
snapshot/GC retention; sharing integration tests also passed.

Executable SHA-256 (baseline / experimental candidate):

- before-300-bg0: `f4e20575d9fe8ad50a7bb62b08cdbcab118a293d46d81c1d72d3fe33badfb175`
- after-300-bg0: `0d4387d3e094e10b7d77161b291a625cfa0a5e023fe2262b5a85a51672b8a097`
