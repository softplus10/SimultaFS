# Atomic batch creation with one directory edit

In the default dev-profile loopback MinIO test, the 1,000-file batch-creation
workload improves 58.5% at the median
(14.791 → 6.140 seconds) while retaining exactly
16 root publications. The common engine, 24 KiB namespace target, 4 KiB
canonical embedding, 96-item/4,032-byte directory policy and 16 KiB file-index
target remain unchanged.

## Change

`create_files_batch` previously called the single-file creation path for
every name inside an already atomic transaction. That repeatedly prepared
directory pages and resealed the parent inode, even though only the final
transaction state became visible. It now collects exact entry changes and
applies them through the shared engine once, then publishes the parent once.
The parent generation still increases by the number of created names.
Inode allocation and its create-only collision retries are shared with the
single-file path. Payload writes keep their existing file-session path.

This optimizes the explicit library import API. Ordinary single-entry FUSE
creation is unchanged. Coalescing input can change final directory page
packing, so the subsequent deletion and read phases are also measured.

## Measurement method

Before: `44b78cab3f1fe77ab7d16b6a0422963c5b06fb02` ([PR #15](https://github.com/softplus10/SimultaFS/pull/15)).
After source: `0a24fcf0c87a2b847d8d9bd8c35f8cb9143361a2`.
Both include the current-main online GC and persistent writeback integration.
Earlier pre-GC benchmark timings are excluded from this comparison.

The same unchanged harness runs before/after, after/before, before/after,
each time with fresh loopback MinIO, volume and cache and tmpfs data.
The workload has 1,000 directory names, 1,000 raw namespace values and a
2,048-extent file. Writer parallelism is 2, S3 limit 8 and metadata TTL
20 seconds. Builds and tests do not run concurrently with measurement.
Rust 1.100.1, default dev profile with opt-level 0, on the same shared
eight-CPU Linux host. Debug CPU savings do not establish release-build,
production FUSE or WAN latency gains.

Counts include HTTP attempts; transfer sizes are encrypted/framed HTTP bodies
without headers. Fresh UUIDs vary page placement, so individual metrics are
aggregated independently. Directory cold-list timing starts after open,
which can warm metadata pages. The extra reopen/list window includes writer
verification, password derivation, open and the first list.

Online GC reader-fence registration, 30-second renewal and release also update
the root using a separate control revision. Raw root PUTs therefore include
control traffic as well as foreground publications, and background renewal can
cause CAS retries. The 500-deletion phases record 502 successful root PUTs;
creation records exactly 16 with zero conflicts in every run. The raw data
preserves the control requests and conflicts rather than filtering them out.

The [raw runs](batched-directory-edits-2026-12-10.json) retain executable,
harness and MinIO hashes and source hashes. The
[source patch](batched-directory-edits-2026-12-10.patch) applies to the before
commit, the head of PR #15.

## Operation times

Seconds, median (minimum–maximum), three runs per candidate.

| Phase | Before | Batched edits | Median change |
| --- | ---: | ---: | ---: |
| `directory_create` | 14.791 (14.744–14.955) | 6.140 (6.105–6.299) | -58.5% |
| `directory_point_insert` | 3.850 (3.710–4.047) | 3.874 (3.702–4.097) | +0.6% |
| `directory_delete` | 65.137 (63.157–68.636) | 65.450 (63.522–68.040) | +0.5% |
| `directory_cold_list` | 0.032 (0.026–0.056) | 0.025 (0.013–0.026) | -21.8% |
| `directory_warm_list` | 0.032 (0.013–0.032) | 0.013 (0.012–0.014) | -60.1% |
| `directory_cold_attributes` | 1.101 (0.853–1.156) | 1.091 (0.797–1.098) | -1.0% |
| `file_index_build` | 1.699 (1.696–1.757) | 1.662 (1.623–1.936) | -2.2% |
| `file_index_point_updates` | 9.395 (9.103–10.109) | 9.554 (8.931–9.968) | +1.7% |
| `file_index_cold_reads` | 1.882 (1.787–1.922) | 1.850 (1.793–1.871) | -1.7% |
| `file_index_truncate` | 0.323 (0.271–0.330) | 0.291 (0.279–0.292) | -9.8% |
| `namespace_build` | 2.865 (2.785–2.940) | 2.857 (2.826–2.952) | -0.3% |
| `namespace_point_updates` | 2.123 (2.123–2.129) | 2.096 (2.075–2.122) | -1.3% |
| `namespace_cold_scan` | 2.388 (2.384–2.416) | 2.421 (2.403–2.425) | +1.4% |
| `namespace_delete` | 0.697 (0.679–0.707) | 0.697 (0.696–0.702) | +0.1% |

## Requests and uploaded bodies

Before → batched edits, medians. MiB = 1,048,576 bytes.

| Phase | GETs | PUTs | Uploaded MiB |
| --- | ---: | ---: | ---: |
| `directory_create` | 16 → 16 | 242 → 238 | 3.177 → 3.138 |
| `directory_point_insert` | 32 → 32 | 218 → 213 | 1.972 → 1.955 |
| `directory_delete` | 504 → 504 | 3,068 → 3,109 | 28.818 → 29.575 |
| `directory_cold_list` | 1 → 1 | 0 → 0 | 0.000 → 0.000 |
| `directory_warm_list` | 0 → 0 | 0 → 0 | 0.000 → 0.000 |
| `directory_cold_attributes` | 22 → 22 | 0 → 0 | 0.000 → 0.000 |
| `file_index_build` | 1 → 1 | 24 → 24 | 0.319 → 0.314 |
| `file_index_point_updates` | 32 → 34 | 253 → 258 | 2.223 → 2.082 |
| `file_index_cold_reads` | 82 → 81 | 0 → 0 | 0.000 → 0.000 |
| `file_index_truncate` | 1 → 1 | 6 → 5 | 0.051 → 0.045 |
| `namespace_build` | 17 → 17 | 142 → 142 | 1.919 → 1.919 |
| `namespace_point_updates` | 33 → 32 | 133 → 132 | 0.807 → 0.803 |
| `namespace_cold_scan` | 86 → 86 | 2 → 2 | 0.005 → 0.005 |
| `namespace_delete` | 12 → 12 | 48 → 48 | 0.120 → 0.120 |

Creation HTTP requests change 258 → 254, while root publications remain 16.
Reducing intermediate preparation is consistent with a time reduction
without a comparable reduction in HTTP traffic. No CPU profile apportions
that gain between copying, encoding, encryption or bookkeeping.

Later directory phases can be affected by the changed initial layout.
Individual deletion changes 65.137 → 65.450 seconds (+0.5%) and uploaded bytes
increase 2.6% at the median, with overlapping time/byte ranges. The change is
not an across-the-board reduction in mutation cost. The verification/open/list
window changes 3.484 → 3.558 seconds and shows no end-to-end open/list gain.
The raw namespace phases have no modified implementation and provide
context for host and placement variation. Small differences with overlapping
ranges are not significance claims.

## Validation

`cargo test --locked -j 2 --all-targets --all-features -- --test-threads=4`:
376 passed, zero failures, 20 environment-dependent/manual cases ignored.
The added regressions cover inline-to-tree promotion and existing-tree
insertion, reversed input order, file payloads, cold reads, unchanged link
counts, one generation increment per entry, one root publication per batch,
and duplicate-name rollback. The existing partial-batch failure regression
also passes. All-target/all-feature Clippy passes with warnings denied.
All six benchmark runs verify counts/kinds, sparse file samples/EOF,
namespace survivors and pinned old tree contents.

## Reproduction

Build the same example in isolated before/after source trees with
`cargo build --locked -j 2 --example btree_bench`, then run:

```sh
python3 scripts/bench-btree.py \
  --candidate before=/path/to/before/btree_bench \
  --candidate batched=/path/to/after/btree_bench \
  --minio /path/to/minio \
  --work-dir .runtime/batched-directory-edits-reproduction \
  --rounds 3 --items 1000 --data-parent /dev/shm
```

Use a new output directory. The runner owns its disposable credentials
and servers and removes temporary MinIO data.
