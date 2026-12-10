# B+Tree namespace page size comparison with 4 KiB embedding

The selected working-tree configuration returns to a 24 KiB namespace target,
retaining the shared engine and 4 KiB embedding. The sections below preserve
the measurements for each experimental configuration.

A [20 KiB follow-up](#namespace-target-of-20-kib) adds the intermediate
target while preserving the three earlier columns.

A [follow-up comparison with the original engines](#comparison-with-the-original-engines)
adds the pre-common-engine column using nine freshly verified runs.

2026-12-10. Reducing only the namespace target from 24 to 16 KiB lowers the
median upload for 500 individual file deletions by 12.0% and lowers their
median time by 4.5%. Post-open name lists, attribute lists and empty-cache
namespace scans take longer at their medians. The smaller target reduces the
bytes in each rewritten page while increasing page requests.

This follows the [packing and embedding comparison](btree-policy-tuning-2026-12-10.md).
The results below use freshly repeated controls, rather than mixing timings
from the earlier experiment. [Raw runs and derived statistics](btree-namespace-16k-2026-12-10.json)
and the [one-line source patch](btree-namespace-16k-2026-12-10.patch) are retained.

## Settings

| Setting | 24 KiB control | 16 KiB candidate |
| --- | --- | --- |
| Namespace leaf and branch target | 24 KiB | 16 KiB |
| Namespace item limit | 128 | 128 |
| Embedded ciphertext limit | 4 KiB | 4 KiB |
| Directory target | 96 items / 4,032 plaintext bytes | Same |
| File-index target | 128 items / 16 KiB | Same |
| Hard page bounds | 128 items / 64 KiB | Same |
| Header / namespace version | v11 / v6 | Same |

Only `src/btree.rs::TARGET_BYTES` changes. The namespace uses the default
`Spec::PACKING`; directory and file-index adapters keep their explicit settings.
The target controls packing and local merge eligibility. The shared algorithms,
byte-block codec, encryption, caches, transaction checks and root CAS are identical.
The wire decoder keeps its 64 KiB bound, so the target change requires no new
format version.

## Measurement method

Both executables were built with `cargo build --locked -j 2 --example btree_bench`.
The rebuilt 24 KiB executable matches the preceding experiment byte for byte:

| Candidate | Executable SHA-256 |
| --- | --- |
| namespace24k | `bac67212cdfb92453df35ef166ccc64ecf0e9d19fc21e9efc65f8f1890263a64` |
| namespace16k | `2bbe7e8d8b7f0e4ece29855aebf99a5eb8220e0b9fd5fab2df62585ba0fe8e6a` |

The archived before-source and after-source differ only in the constant above.
The unchanged harness has SHA-256
`2ce57cbb6496b9f9229db4893e2422e2891bd01e86dd1fb87e4521c7c2e67921`.
The disposable MinIO executable has SHA-256
`190b95f074b747902c178f27b73a94a05aec9cf8f2c20872b0e23de6b12a5edd`.

Three rounds alternate 24/16, 16/24, 24/16 KiB. Every execution uses a fresh
loopback MinIO, bucket, volume and cache, tmpfs data, 1,000 directory names,
1,000 namespace values and a 2,048-extent file. Writer parallelism is 2, the S3
request limit is 8, and metadata TTL is 20 seconds. Individual file deletion
commits 500 times; batch creation commits 16 times. All 14 phases are unchanged.
No builds or tests run concurrently with measurement.

Rust 1.100.1, default dev profile with opt-level 0 and debug assertions, on the
same shared eight-CPU Linux host. No network latency is added. These are
exploratory local measurements, rather than release-build or WAN latency estimates.
Fresh UUIDs change namespace placement, so request/byte counts can vary between
runs of the same executable. Metrics are aggregated independently.

`directory_cold_list` starts after a new `Volume::open`, which can warm namespace
pages. The compound reopen/list window also includes writer count verification,
password derivation and open. It is not standalone readdir latency. Counts include
all HTTP attempts; bytes are HTTP bodies including encryption/framing and
excluding HTTP headers.

## Operation times

Seconds, median (minimum–maximum), three verified runs per candidate.

| Phase | 24 KiB | 16 KiB | Median change |
| --- | ---: | ---: | ---: |
| `directory_create` | 14.592 (12.487–14.903) | 14.718 (14.262–14.908) | +0.9% |
| `directory_point_insert` | 3.538 (3.498–4.233) | 3.329 (3.320–3.413) | -5.9% |
| `directory_delete` | 60.901 (60.398–68.846) | 58.160 (56.371–59.826) | -4.5% |
| `directory_cold_list` | 0.026 (0.024–0.027) | 0.035 (0.022–0.067) | +34.1% |
| `directory_warm_list` | 0.012 (0.012–0.013) | 0.013 (0.013–0.032) | +2.3% |
| `directory_cold_attributes` | 1.052 (0.858–1.111) | 1.161 (1.152–1.332) | +10.4% |
| `file_index_build` | 1.697 (1.597–1.799) | 1.627 (1.606–1.696) | -4.1% |
| `file_index_point_updates` | 8.599 (8.313–8.741) | 8.746 (8.251–9.014) | +1.7% |
| `file_index_cold_reads` | 1.633 (1.627–1.653) | 1.663 (1.613–1.673) | +1.8% |
| `file_index_truncate` | 0.263 (0.241–0.284) | 0.254 (0.233–0.268) | -3.3% |
| `namespace_build` | 2.483 (2.422–2.497) | 2.607 (2.550–2.711) | +5.0% |
| `namespace_point_updates` | 1.790 (1.790–1.797) | 1.597 (1.584–1.598) | -10.8% |
| `namespace_cold_scan` | 2.382 (2.379–2.394) | 2.803 (2.787–2.805) | +17.7% |
| `namespace_delete` | 0.576 (0.567–0.578) | 0.661 (0.659–0.663) | +14.8% |

## Requests and transfer sizes

24 → 16 KiB, medians. MiB = 1,048,576 bytes; KiB = 1,024 bytes.

| Phase | GETs | PUTs | Uploaded MiB | Downloaded KiB |
| --- | ---: | ---: | ---: | ---: |
| `directory_create` | 16 → 16 | 220 → 308 | 3.184 → 3.104 | 0.0 → 0.0 |
| `directory_point_insert` | 32 → 32 | 185 → 204 | 2.058 → 1.756 | 0.0 → 0.0 |
| `directory_delete` | 501 → 503 | 2,618 → 2,993 | 29.990 → 26.394 | 14.3 → 32.8 |
| `directory_cold_list` | 1 → 2 | 0 → 0 | 0.000 → 0.000 | 13.8 → 17.4 |
| `directory_warm_list` | 0 → 0 | 0 → 0 | 0.000 → 0.000 | 0.0 → 0.0 |
| `directory_cold_attributes` | 20 → 32 | 0 → 0 | 0.000 → 0.000 | 350.9 → 357.5 |
| `file_index_build` | 1 → 1 | 23 → 24 | 0.281 → 0.278 | 0.0 → 0.0 |
| `file_index_point_updates` | 32 → 32 | 224 → 250 | 2.089 → 1.958 | 0.0 → 0.0 |
| `file_index_cold_reads` | 82 → 82 | 0 → 0 | 0.000 → 0.000 | 178.6 → 178.1 |
| `file_index_truncate` | 1 → 1 | 4 → 5 | 0.043 → 0.039 | 0.0 → 0.0 |
| `namespace_build` | 16 → 16 | 125 → 172 | 1.916 → 1.866 | 0.0 → 0.0 |
| `namespace_point_updates` | 32 → 32 | 100 → 97 | 0.798 → 0.578 | 0.0 → 0.0 |
| `namespace_cold_scan` | 84 → 128 | 0 → 0 | 0.000 → 0.000 | 1,650.4 → 1,655.4 |
| `namespace_delete` | 12 → 12 | 36 → 36 | 0.118 → 0.199 | 0.0 → 0.0 |

Total upload across the original measured phase windows is
40.478 MiB → 36.123 MiB
(10.8% less). This total excludes initialization/verification outside those windows.

## Individual file deletion

Each execution removes the same 500 alternating names, committing each deletion.
The smaller target changes the balance between page size and page count:

| Metric | 24 KiB | 16 KiB |
| --- | ---: | ---: |
| GETs | 501 | 503 |
| Total PUTs | 2,618 | 2,993 |
| Uploaded bytes | 31,446,727 | 27,676,013 |
| Global page PUTs | 2,118 | 2,493 |
| Separate revision PUTs | 0 | 0 |
| Root PUTs | 500 | 500 |
| Global page uploaded bytes | 29,682,939 | 25,912,225 |

The global page PUT count rises 17.7%. Dividing independently aggregated page
bytes by page PUTs gives approximately 13.7 → 10.2 KiB per PUT. The total
upload reduction is therefore smaller than the one-third decrease in the target.
Both versions keep directory revisions embedded: neither performs a separate
revision PUT in this phase. Root publication remains exactly 500 times and its
uploaded bytes remain identical. No run has a root CAS conflict.

Deleting a name rewrites the directory path, updates the parent and target
inodes, and replaces the affected global-tree paths. New directory page IDs
and retired IDs can affect different global leaves. Smaller global pages
rewrite fewer neighboring bytes but can require more pages and ancestors.
This comparison changes their size and merge boundaries without changing the
publication mechanism.

All three 16 KiB deletion times are below the three 24 KiB deletion times in
this sample, but the median gain is only 4.5% and the slowest/fastest ranges
are close. The increased PUT count matters when extrapolating beyond loopback.
The HTTP request-duration sum is not CPU profiling and cannot apportion the
wall-time difference between copying, serialization, encryption and transport.

## Read performance and batch operations

Post-open name-list time changes 25.8 → 34.7 ms at the median, with GETs 1 → 2.
The name-list timing ranges overlap substantially. Attribute-list time changes
1.052 → 1.161 seconds, with GETs 20 → 32. The empty-cache namespace scan changes
2.382 → 2.803 seconds, with GETs 84 → 128 and nearly unchanged total downloaded
bytes. Keeping 4 KiB embedding avoids external revision fetches, but the smaller
namespace target requires more page fetches. Repeated name lists use zero GETs
in both versions.

| Reopen and first list diagnostic | 24 KiB | 16 KiB |
| --- | ---: | ---: |
| Seconds | 3.584 | 3.562 |
| GETs | 6 | 7 |
| Downloaded bytes | 42,226 | 43,424 |

The compound window includes password derivation and shows little wall-time
change. It accounts for initialization requests as well as the post-open list;
it does not establish a standalone mount/list speedup.

Batch file creation has nearly unchanged median time (14.592 → 14.718 seconds),
but PUTs rise 220 → 308. Namespace point replacements improve their median
upload by 27.6% and time by 10.8%. The batched raw-namespace deletion phase
instead takes 14.8% longer and uploads 68.7% more: packing and merge boundaries
change which pages those batches rewrite. The per-file deletion result does
not generalize to all deletion workloads.

16 KiB was the working-tree setting for that experiment. It
reduces total measured upload bytes; 24 KiB retains the better
attribute/full-scan behavior and fewer requests in this workload.

## Validation

All six benchmark runs verify directory counts/inode kinds, sparse-file sample
bytes and EOF, namespace values/survivors and a pinned old namespace tree.
Every phase has the same operation and root-publication count in all six runs,
and every root CAS conflict count is zero.

`cargo test --locked -j 2 --all-targets --all-features -- --test-threads=4`
passes 315 tests with zero failures; 15 environment-dependent/manual tests are
ignored. This includes common-engine multi-level splits/merges/root collapse,
upload failures and pinned roots, plus the namespace, directory, file-index,
snapshot and GC regressions. Formatting, diff and reverse-patch checks pass.
`cargo clippy --locked -j 2 --all-targets --all-features -- -D warnings` also
passes without warnings.

## Comparison with the original engines

The original implementation at `6e54c93c7a1bbb90ad28eda7b61f524cda730b9b`
is added as one column to the same summary table. All three executables were
rerun three times in this experiment: before/24/16, 16/24/before, before/24/16.
Earlier timing samples are excluded from this table. Profile, harness, MinIO,
tmpfs, concurrency, TTL and workload match the preceding comparison.
The original executable retains its original policies, including 2 KiB
embedding and 64-item directory nodes; both shared candidates retain 4 KiB
embedding and the same 96-item directory policy. This compares the original
engines and settings with the shared engine and its tuned settings.

Values are medians. The final column retains the 24 → 16 KiB comparison.
The [nine raw runs and statistics](btree-original-recheck-2026-12-10.json)
include all 14 phases, time ranges, transfer sizes and executable hashes.

| Metric | Before shared engine | Shared 24 KiB | Shared 16 KiB | 24 → 16 KiB |
| --- | ---: | ---: | ---: | ---: |
| Individual file deletion, 500 commits | 60.95 s | 61.55 s | 59.33 s | -3.6% |
| Deletion upload | 29.23 MiB | 30.62 MiB | 27.47 MiB | -10.3% |
| Name list after open | 33.4 ms | 24.5 ms | 36.3 ms | +48.2% |
| Attribute list | 1.256 s | 1.083 s | 1.160 s | +7.1% |
| Full namespace scan | 3.775 s | 2.377 s | 2.803 s | +17.9% |
| Batch file creation | 14.07 s | 13.48 s | 14.86 s | +10.2% |

Compared with the original implementation, the current 16 KiB candidate's
individual-deletion time changes -2.7% and deletion
upload changes -6.1%. Post-open name-list time
changes +8.4%, attribute-list time -7.7%, and full
namespace-scan time -25.8%.

Deletion time ranges, in seconds, are: before 56.564–61.986; namespace24k 59.076–65.781; namespace16k 59.153–61.907.
Name-list timers start after open, which can warm namespace pages. The raw
compound window includes verification, password derivation, open and list;
it remains separate from standalone list latency.

All nine runs pass data verification, preserve pinned namespace contents,
and have identical operation/root-publication counts with zero root CAS
conflicts. Source hashes confirm no production or harness edits during this
recheck. The preceding two-candidate measurements remain preserved above.

To reproduce this table, build the unchanged harness in a detached checkout
of the original commit with the same Cargo.lock and dev profile. Supply
`--candidate before=/path/to/original/target/debug/examples/btree_bench`
as the first candidate before the two existing candidates in the command
below, keeping three rounds and 1,000 items.

## Namespace target of 20 KiB

The shared engine and 4 KiB canonical embedding remain unchanged. Only
`src/btree.rs::TARGET_BYTES` changes from 16 to 20 KiB. Directory packing
stays at 96 items / 4,032 plaintext bytes and file-index packing at 128 items
/ 16 KiB. Hard format limits, wire versions, ownership and publication
mechanisms remain unchanged. This experiment used 20 KiB; the working tree
subsequently returns to 24 KiB after comparison.

The existing three numerical columns are preserved from the preceding
nine-run comparison. Only the 20 KiB column is newly measured, with three
fresh MinIO/volume/cache runs using the same unchanged harness, dev profile,
tmpfs, concurrency, TTL and 1,000-item workload. Matching machine, harness
and MinIO metadata are checked. These execution blocks are separate, so
small timing differences are exploratory rather than paired significance
claims. All entries are medians; the final column now compares 16 → 20 KiB.

| Metric | Before shared engine | Shared 24 KiB | Shared 16 KiB | Shared 20 KiB | 16 → 20 KiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Individual file deletion, 500 commits | 60.95 s | 61.55 s | 59.33 s | 61.36 s | +3.4% |
| Deletion upload | 29.23 MiB | 30.62 MiB | 27.47 MiB | 30.17 MiB | +9.8% |
| Name list after open | 33.4 ms | 24.5 ms | 36.3 ms | 24.9 ms | -31.3% |
| Attribute list | 1.256 s | 1.083 s | 1.160 s | 1.163 s | +0.3% |
| Full namespace scan | 3.775 s | 2.377 s | 2.803 s | 2.566 s | -8.4% |
| Batch file creation | 14.07 s | 13.48 s | 14.86 s | 13.78 s | -7.3% |

The [three raw runs and reference statistics](btree-namespace-20k-2026-12-10.json)
record all 14 phases and the compound reopen/list window. The reference
report SHA-256 identifies the unchanged earlier columns. The
[one-line patch](btree-namespace-20k-2026-12-10.patch) records the 16 → 20 KiB
source change. The 20 KiB executable SHA-256 is
`2a77de5955ffc53a35408171d1f9313e5e5e2c40dac3b8adb21eaef637a568a9`.

Relative to the retained 16 KiB values, median individual-deletion time
changes +3.4% and uploaded bytes
+9.8%. Deletion PUTs change
3,078 → 2,879;
root publications remain exactly 500 in every run.

Post-open name-list GETs change 2 →
1; attribute-list GETs change
32 → 27.
The empty-cache full namespace scan uses
104 GETs, between the retained 16 KiB
(128) and 24 KiB
(84) results.
Name-list timers start after open, which can warm namespace pages.
The compound verification/open/list median is
3.540 →
3.530 seconds, including password derivation.

20 KiB deletion times range from
59.605 to
65.261 seconds;
name-list times range from
13.6 to
40.6 ms.
Fresh UUIDs and resulting namespace page layouts vary between runs.

All three runs verify directory counts and inode kinds, sparse-file samples
and EOF, namespace survivors and pinned old tree contents. Operation and
root-publication counts match the reference, with zero root CAS conflicts.
`cargo test --locked -j 2 --all-targets --all-features -- --test-threads=4`
passes 315 tests with zero failures and 15 environment-dependent/manual
tests ignored.

To reproduce the added column, use an isolated source copy and set
`src/btree.rs::TARGET_BYTES` to `20 * 1024`. Build the example with the default
dev profile and run the unchanged runner with only
`--candidate namespace20k=/path/to/20k/target/debug/examples/btree_bench`,
the same MinIO executable, `--rounds 3 --items 1000 --data-parent /dev/shm`,
and a new output directory.

## Reproduction

For the earlier 24/16 KiB comparison, use two isolated copies of the current
tree. Set `src/btree.rs::TARGET_BYTES` to `24 * 1024` and `16 * 1024`,
respectively, preserving all other policies. Build the identical example
in both copies with the default dev profile, then run:

```sh
python3 scripts/bench-btree.py \
  --candidate namespace24k=/path/to/24k/target/debug/examples/btree_bench \
  --candidate namespace16k=/path/to/16k/target/debug/examples/btree_bench \
  --minio /path/to/minio \
  --work-dir .runtime/btree-namespace-size-reproduction \
  --rounds 3 --items 1000 --data-parent /dev/shm
```

The output directory must be new. The runner creates private disposable
credentials and loopback servers and removes their temporary data.
