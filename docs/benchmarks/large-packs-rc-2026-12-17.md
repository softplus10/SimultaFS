# Large packs and reference counts

These checks ran on a Linux x86-64 host with other builds and tests in progress.
They measure a particular fixture and exercise the format boundary. They do
not establish a maximum usable volume size.

## SQLite census and checkpoint

The test at `7ea875e` uses a private temporary SQLite database with a 4 MiB
page-cache target and an in-memory object store for encrypted remote pages.
The timed section creates the census, marks a small namespace, inserts 100,000
synthetic inode references and a pack shared by two owners, orders the counts
and publishes the checkpoint. Verification then reads every row. A subsequent
transaction changes one inode count and a namespace key.

| Run | Rebuild | Total RC pages | Pages loaded for the edit |
| --- | ---: | ---: | ---: |
| 1 | 1.694 s | 4,369 | 10 |
| 2 | 1.624 s | 4,369 | 10 |
| 3 | 1.571 s | 4,369 | 10 |

The median was 1.624 s. The timings exclude the verification pass, traversal
of a real 100,000-file volume and remote network latency. Page counts depend
on the hashes of the affected identities.

```sh
export CARGO_PROFILE_RELEASE_OPT_LEVEL=2 CARGO_PROFILE_RELEASE_LTO=false
export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
SIMULTAFS_TEST_LARGE_CENSUS=1 cargo test --locked --release --lib \
    disk_rebuild_preserves_owners -- --nocapture
```

## 8 GiB direct pack

The full loopback MinIO run at `975b7c1` wrote 1,024 consecutive 8 MiB
records to one file before committing. The client used a 192 MiB managed
memory budget during the write, a spool budget of 16 GiB plus 1 MiB and two
upload slots. Listing the pack prefix returned one object of 8,589,975,552
bytes (8 GiB plus 40 KiB of record overhead). The observed process memory
high-water mark before reopening was about 75 MiB, excluding the server and
OS page cache.

After reopening with the default policy, the test read 64 bytes from each of
records 0, 511, 512 and 1,023. A full scrub verified all 8 GiB in 1,024 records.
The offline filesystem check found zero issues and a read-only GC reported zero
unreferenced objects. The observed process high-water mark during verification
reached about 330 MiB. The entire run took 1,244.58 s including contention for
the same local disk. This is a correctness check, not a throughput estimate.

This full run preceded the additional pre-completion digest check and the
disk-backed checkpoint rebuild. The regular multipart fixture uses 80 MiB
to exercise the same upload path quickly. For the full run, provide a
disposable MinIO bucket, credentials, `S3_ENDPOINT_URL`, `S3_BUCKET` and
space for the plaintext spool, ciphertext scratch file and stored object.

```sh
SIMULTAFS_TEST_8GIB_PACK=1 cargo test --locked --release --test volume_minio \
    multipart_pack_survives -- --ignored --nocapture
```

At `7ea875e`, the 80 MiB fixture passed with a single 83,886,480-byte
object. A separate MinIO test rejected scratch data with a mismatched digest
and verified that a conditional multipart collision preserved the existing
object. Offline sweep, snapshot retention and online GC also passed on MinIO.
