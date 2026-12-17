# File index and offline GC measurements

Measured on Linux x86-64 with Rust 1.100.1, an unoptimized test build and
`CARGO_PROFILE_DEV_DEBUG=0`. The base was `5460970` with just the timing
test copied into the existing scaling fixture. The candidate was `7b62d8e`.
Both executions used the same host and ran consecutively after the test
suites. Times describe this loopback workload and can vary with the host.

## Cold file edits and offline reporting

The fixture creates 5,000 encrypted 128-byte extents in one pack and
5,000 version records. Each of five edits opens the file with empty
namespace caches, overwrites five bytes inside an existing extent, and
commits. The timer starts after opening the file. Each edit uses a
different offset. The collector then runs three times with 10,000
additional foreign keys, for 10,102 listed objects per scan.

| Median | Base | Candidate |
| --- | ---: | ---: |
| Write and commit | 899.1 ms | 132.8 ms |
| Fixture payload GET count | 41 | 1 |
| Managed bytes retained after commit | 5,134,168 | 5,592 |
| Read-only offline GC | 3.387 s | 3.025 s |

The GET counter includes logical revisions and non-namespace objects.
It excludes namespace traversal and is not a total HTTP request count.
The resource counter samples the live session after commit. It excludes
peak working memory, SQLite caches and process overhead. The edit leaves
a reference to the original pack. Removing a pack's last local slice can
require a scan of the remaining extent leaves. These timings do not cover
that case, a large truncate or a networked provider.

| Samples in execution order | Base | Candidate |
| --- | --- | --- |
| Edit, µs | 704836, 899125, 865042, 1488199, 965382 | 131590, 138132, 132373, 132768, 137767 |
| Payload GETs | 39, 40, 41, 42, 43 | 1, 1, 1, 1, 1 |
| GC, µs | 3317910, 3428188, 3387008 | 3014189, 3025430, 3107657 |

## One million inventory rows

A separate test process built two independent temporary SQLite inventories
of 1,000,000 ordered synthetic pack keys with sizes and ETags. The first
database also had a reachability bit set. Builds took 9.275 s and 8.189 s.
Comparing every key, ETag and size took 2.144 s. Each database used
74,407,936 bytes by SQLite page count, about 71 MiB. Peak process RSS was
16,280 KiB on Linux. This isolates the inventory stage. A full sweep also
needs space for candidate keys, file validation, inode tracking and any
checkpoint rebuild. Longer keys and insertion order affect database size.

## Integration checks

The loopback MinIO scale test retained 4,106 live and 4,106 snapshot
inodes and removed 101,027 retired namespace objects, including 100,005
seeded unpublished objects. The three-client FUSE test verified 1,050
append/fsync cycles, directory seeks, and remount after deleting 184
unreferenced objects and 47,770 retired namespace objects. These ran
during development with other jobs active. The full 16-million-record
format limit and a TiB-scale data set were not benchmarked.

## Reproduction

Run the two manual tests separately. For a baseline copy only
`benchmark_cold_index_and_inventory` and its attributes from
`src/volume/session/tests/scaling.rs` onto the base revision.
To capture peak RSS run the compiled test executable directly under a
resource monitor, excluding Cargo and the compiler.

```sh
export CARGO_PROFILE_DEV_DEBUG=0
cargo test --locked --lib benchmark_cold_index_and_inventory -- --ignored --nocapture
cargo test --locked --lib benchmark_million_object_recheck -- --ignored --nocapture
```
