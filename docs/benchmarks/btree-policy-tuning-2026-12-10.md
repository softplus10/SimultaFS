# B+Tree packing and embedding tuning (2026-12-10)

The [follow-up namespace size comparison](btree-namespace-16k-2026-12-10.md)
keeps 4 KiB embedding and changes only the namespace target from 24 to 16 KiB.
The measurements and source patch below preserve the earlier 24 KiB experiment.

This follows the [initial shared-engine comparison](shared-btree-2026-12-10.md).
The repeated comparison improves batch creation modestly and improves post-open
name/metadata scans, while increasing point-update/deletion upload cost.
The shared split/merge/COW engine remains in place. The change adds static
`Spec::PACKING` parameters, makes directory pages small enough for canonical
embedding, and increases the namespace's embedded-ciphertext limit.
Canonical ciphertext uses the existing byte-block serde codec, avoiding
per-byte sequence traversal during size calculation, encoding and decoding.
An interoperability test verifies identical Postcard bytes and decoding in both
directions against the previous sequence representation. The final results
include this codec optimization as well as the packing/embedding changes.

## Policies

| Setting | Previous shared implementation | Tuned implementation |
| --- | --- | --- |
| Directory writer | 128 items, 16 KiB target | 96 items, 4,032-byte plaintext target |
| File-index writer | 128 items, 16 KiB target | Same |
| Namespace writer | 128 items, 16 KiB target | 128 items, 24 KiB target |
| Canonical embedded revision | Up to 2 KiB ciphertext | Up to 4 KiB ciphertext |
| Hard page format bounds | 128 items, 64 KiB | Same |
| Header / namespace version | v10 / v5 | v11 / v6 |

The directory target reserves 64 bytes below the embedded limit for its inode's
chunk encryption. Packing also retains the existing 32-byte framing reserve.
Both leaves and branches use the same policy, including selective merging.
The maximum name size is 255 bytes; a regression test checks encrypted pages
built with names of that size against the embedded limit. The file-index target
stays at 16 KiB. Codecs, encryption owners, cache budgets, expected-revision
checks, root CAS and physical reclamation are unchanged.

Header v11 is required because older namespace decoders bound an embedded value
to 2 KiB. The directory page v2, file-index page v4 and inode v13 encodings are
unchanged. All measurements use newly created volumes.

## Measurement method

The retained previous executable has SHA-256
`60131663c22522a597cbdd2076877bc1012f6d21e12122e4de62bebe336d0687`.
The same unchanged `examples/btree_bench.rs` is used by both candidates; its
SHA-256 is `2ce57cbb6496b9f9229db4893e2422e2891bd01e86dd1fb87e4521c7c2e67921`.
The [raw measurements](btree-policy-tuning-2026-12-10.json) identify the candidate
and MinIO executable hashes.

The final comparison alternates previous/tuned, tuned/previous, previous/tuned,
with a fresh loopback MinIO, bucket, volume and cache directory each time. It
uses the same 1,000-name/1,000-value workloads and 2,048-extent file as the
initial report, dev profile with opt-level 0, tmpfs data, no added latency,
writer parallelism 2, S3 limit 8 and metadata TTL 20 seconds. No builds or tests
run concurrently with measurement. This is a shared eight-CPU Linux host; timings are
exploratory, not release-build, WAN, dedicated-host or p95 measurements.

All 14 original phases remain unchanged. In particular, `directory_cold_list`
starts **after** a new `Volume::open`; open can warm namespace pages. The runner
also records `directory_reopen_and_list`, covering the preceding writer-side
count verification, password derivation/new open and first list. This extra
HTTP window exposes initialization requests as well as list requests. It is
derived after execution and adds no operations to either candidate. Its wall
time includes password derivation and is not a standalone `readdir` latency.

Counts include all HTTP attempts. Upload/download sizes are HTTP bodies, with
encryption/framing and without headers. Each run verifies directory counts and
inode kinds, sparse-file sample bytes/EOF, namespace values and a pinned old
tree. Peak RSS covers the entire program, including password derivation.

## Candidate screening

Before the repeated comparison, single-run probes tested uniform 12/24 KiB
targets and directory caps of 64/96 items. These probes are selection data;
they precede the byte-codec optimization and are excluded from the final
three-run medians. They show why making every
page smaller or larger is insufficient: 12 KiB increased creation requests,
while uniform 24 KiB increased deletion work. Directory sizing and namespace
embedding need to be considered together.

All probes use a 4 KiB embedded limit. Times are single-run seconds, except
name-list latency in milliseconds; list GETs exclude open.

| Probe | Create seconds / requests | Name list ms / GETs | Attribute list seconds / GETs | Delete seconds |
| --- | ---: | ---: | ---: | ---: |
| Uniform 128 items / 12 KiB | 16.944 / 391 | 33.8 / 2 | 1.437 / 44 | 63.698 |
| Uniform 128 items / 24 KiB | 15.763 / 238 | 25.9 / 1 | 1.326 / 24 | 67.720 |
| Directory 64; namespace/file 16 KiB | 13.875 / 324 | 77.5 / 2 | 1.323 / 30 | 66.195 |
| Directory 96; namespace/file 16 KiB | 15.220 / 322 | 71.9 / 2 | 1.133 / 29 | 61.890 |
| Directory 96; namespace 24 / file 16 KiB | 15.441 / 241 | 31.3 / 0 | 1.337 / 21 | 61.036 |

## Repeated comparison

Seconds, median (min–max), from the six final verified runs. Individual metrics
are aggregated independently. Probe data is not included. Ranges overlap in
some phases; small differences are not statistical significance claims.

| Phase | Previous seconds | Tuned seconds | Change |
| --- | ---: | ---: | ---: |
| `directory_create` | 15.179 (14.916–15.688) | 14.723 (14.091–14.836) | -3.0% |
| `directory_point_insert` | 3.418 (3.401–3.468) | 3.769 (3.520–3.840) | +10.3% |
| `directory_delete` | 58.859 (56.165–60.688) | 65.863 (61.231–67.556) | +11.9% |
| `directory_cold_list` | 0.064 (0.056–0.069) | 0.027 (0.024–0.030) | -58.3% |
| `directory_warm_list` | 0.012 (0.012–0.013) | 0.012 (0.012–0.019) | +3.3% |
| `directory_cold_attributes` | 1.158 (0.879–1.462) | 1.041 (0.973–1.142) | -10.1% |
| `file_index_build` | 1.628 (1.395–1.686) | 1.719 (1.581–1.723) | +5.6% |
| `file_index_point_updates` | 8.852 (8.636–9.033) | 8.652 (8.600–8.875) | -2.3% |
| `file_index_cold_reads` | 1.658 (1.629–1.689) | 1.640 (1.613–1.674) | -1.1% |
| `file_index_truncate` | 0.248 (0.241–0.276) | 0.276 (0.260–0.298) | +11.4% |
| `namespace_build` | 2.651 (2.601–2.688) | 2.594 (2.523–2.645) | -2.2% |
| `namespace_point_updates` | 1.659 (1.648–1.663) | 1.793 (1.789–1.802) | +8.1% |
| `namespace_cold_scan` | 3.801 (3.790–3.852) | 2.366 (2.365–2.375) | -37.7% |
| `namespace_delete` | 0.619 (0.556–0.640) | 0.568 (0.563–0.573) | -8.3% |

## HTTP requests and uploaded bytes

Before → tuned, medians. MiB means 1,048,576 bytes.

| Phase | GETs | PUTs | Uploaded MiB |
| --- | ---: | ---: | ---: |
| `directory_create` | 16 → 16 | 317 → 217 | 3.052 → 3.160 |
| `directory_point_insert` | 32 → 32 | 197 → 191 | 1.611 → 2.288 |
| `directory_delete` | 500 → 502 | 2939 → 2746 | 24.084 → 35.552 |
| `directory_cold_list` | 6 → 1 | 0 → 0 | 0.000 → 0.000 |
| `directory_warm_list` | 0 → 0 | 0 → 0 | 0.000 → 0.000 |
| `directory_cold_attributes` | 36 → 21 | 0 → 0 | 0.000 → 0.000 |
| `file_index_build` | 1 → 1 | 23 → 23 | 0.273 → 0.278 |
| `file_index_point_updates` | 32 → 32 | 223 → 223 | 1.794 → 1.989 |
| `file_index_cold_reads` | 81 → 82 | 0 → 0 | 0.000 → 0.000 |
| `file_index_truncate` | 1 → 1 | 4 → 4 | 0.035 → 0.040 |
| `namespace_build` | 16 → 16 | 344 → 125 | 1.806 → 1.916 |
| `namespace_point_updates` | 32 → 32 | 114 → 100 | 0.561 → 0.798 |
| `namespace_cold_scan` | 309 → 84 | 0 → 0 | 0.000 → 0.000 |
| `namespace_delete` | 12 → 12 | 36 → 36 | 0.145 → 0.118 |

## Open-inclusive diagnostic

This window includes writer-side list verification, new open/password
derivation and the first reader list. It exposes requests outside the original
list phase; its duration is not standalone directory-list latency.

| Metric | Previous | Tuned |
| --- | ---: | ---: |
| Seconds | 3.430 | 3.508 |
| GET requests | 12 | 7 |
| Downloaded bytes | 48,396 | 59,741 |

## Interpretation

The 1,000-file batch workload improves 15.179 → 14.723 seconds (3.0%); requests
fall 333 → 233. This is a modest time gain. The post-open name list improves
64.2 → 26.8 ms (58.3%), with GETs 6 → 1. The attribute scan's median improves
1.158 → 1.041 seconds with GETs 36 → 21, but its timing ranges overlap.
The empty-cache namespace scan improves 3.801 → 2.366 seconds (37.7%), with
GETs 309 → 84 and nearly identical downloaded byte totals.

The open-inclusive window drops 12 → 7 GETs, so request savings are not merely
shifted into initialization. It downloads more bytes (48,396 → 59,741), and its
3.430 → 3.508 seconds show no end-to-end open/list speedup in this sample:
password derivation dominates that window. The repeated name list needs zero
GETs in both versions.

Larger namespace pages and embedded directory ciphertext increase COW upload
amplification. Individually deleting 500 names takes 58.859 → 65.863 seconds
(11.9% longer), despite fewer requests (3,439 → 3,248). Its uploaded bytes rise
25,254,282 → 37,278,558 (47.6%). The namespace point-update workload uploads
588,147 → 836,498 bytes (42.2% more), with median time increasing 8.1%.
Directory point inserts also upload more. File-index writer sizes are unchanged;
their volume-level phases still traverse the modified namespace tree.

This is a creation/read-oriented configuration with a measurable mutation cost,
not an across-the-board performance win. The byte-block codec preserves wire
bytes and reduces sequence traversal, but the final timing gains cannot be
attributed to that change or to packing alone. No durability boundary was
removed: every run publishes exactly 16 roots for batch create, 32 for point
insert, 500 for delete, 32 for file updates, and 16/32/12 for namespace
build/update/delete. There were no root CAS conflicts in these sequential runs.

## Validation

- `cargo clippy --locked -j 2 --all-targets --all-features -- -D warnings`:
  passed without warnings.
- `cargo test --locked -j 2 --all-targets --all-features -- --test-threads=4`:
  315 passed, zero failures, 15 environment-dependent/manual cases ignored.
- The standalone namespace-format suite passes all eight cases, including
  byte-for-byte compatibility with the sequence codec at empty, length-prefix
  and 2/4 KiB boundaries, with all byte values represented.
- A separate disposable MinIO bucket passes 13 ignored integration tests:
  independent clients, common commit queues, byte-range merges, key handling,
  root-collapse rebase without reupload, snapshots under continuous writers,
  cached metadata and offline GC. The manual 100,000-object stress test is
  excluded, matching the initial experiment.
- Python benchmark-support tests: five passed. Rust formatting and diff checks
  pass.
- A separate FUSE run created 300 files, verified first/repeated attribute
  listings and performed 20 chmod updates. Content verification and cleanup
  succeeded. This is after-only validation, excluded from the paired timing
  tables. Its sanitized report is included in the raw JSON.

Regression coverage includes 255-byte directory names whose encrypted pages
must fit the embedded limit, values at/above the 4 KiB boundary, cold reads,
pinned-tree sweep and upload failure. Failure-injection fixtures now size their
padding from the inline limit while keeping each extension within its own
format bound; their original error/publication assertions remain in place.

## Reproduction

The [production-source patch](btree-policy-tuning-2026-12-10.patch) describes the
change from the previous shared implementation to this policy. Reversing it
reproduces the five archived production source files byte for byte. For a
baseline benchmark build, copy the current sources outside the checkout and
reverse that patch; the test sources in the copy are not a historical CI suite.

```sh
BTREE_POLICY_SOURCE=$(pwd)
BTREE_POLICY_BASELINE=$(mktemp -d)
cp -R src Cargo.toml Cargo.lock examples "$BTREE_POLICY_BASELINE/"
(cd "$BTREE_POLICY_BASELINE" && git apply -R "$BTREE_POLICY_SOURCE/docs/benchmarks/btree-policy-tuning-2026-12-10.patch")
cargo build --manifest-path "$BTREE_POLICY_BASELINE/Cargo.toml" --locked -j 2 --example btree_bench
cargo build --locked -j 2 --example btree_bench
python3 scripts/bench-btree.py \
  --candidate previous="$BTREE_POLICY_BASELINE/target/debug/examples/btree_bench" \
  --candidate tuned=target/debug/examples/btree_bench \
  --minio /path/to/minio \
  --work-dir .runtime/btree-policy-reproduction \
  --rounds 3 --items 1000
```

Use a new output directory for each invocation. The runner creates private
temporary credentials and loopback servers and removes their temporary data.
