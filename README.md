> Reservation GC test branch. See [the design and measured cost](docs/design/reservation-gc.md), [the common engine](docs/shared-btree.md), [packing/embedding tuning](docs/benchmarks/btree-policy-tuning-2026-12-10.md), [16 KiB namespace comparison](docs/benchmarks/btree-namespace-16k-2026-12-10.md), [initial comparison](docs/benchmarks/shared-btree-2026-12-10.md) and [clustered inode architecture](docs/design/clustered-inode-table.md). Header v17 requires fresh experimental volumes. This format is not deployed to the existing Drive volume.

# SimultaFS

Client-side encrypted filesystem with concurrent multi-client access. **Early development.**

Formerly CoCryptFS. The binary, Rust crate, default S3 prefix (`simultafs/`),
wire format magics (`SMTFS*`), cryptographic domain labels (`SimultaFS/...`),
and independent test vectors all use the SimultaFS identifiers. Password-file
configuration uses `SIMULTAFS_PASSWORD_FILE` (the former
`COCRYPTFS_PASSWORD_FILE` variable is no longer read). Use `--prefix` to choose
a different S3 prefix. Historical benchmark reports retain the names used when
they were recorded.

SimultaFS is a Rust/FUSE filesystem targeting shared, S3-compatible object storage.
The experimental `format` / `mount` commands provide encrypted S3-backed
file and directory operations, fsync commits and remount persistence. The
`mount_test` command remains a read-only development scaffold. See the
[S3/FUSE guide](docs/s3-fuse.md) for setup, supported behavior and limitations,
and the [MinIO/filesystem benchmark](docs/benchmarks/s3-fuse-2026-11-24.md) for
10 GiB and three-client results.
The [namespace/sparse validation](docs/benchmarks/namespace-2026-11-26.md) records
the current policies, three-client checks and a new 10 GiB run.
Disjoint cross-client writes merge and cross-client append uses first-CAS-wins.
Local handles share one inode working state/spool per mount; independent opens
and hard links observe local writes and resize before fsync. File data uses shared
UUID packs with independent encrypted records. `--chunk-size` sets the record/read
unit (default 8 MiB). `--pack-size` sets the plaintext target per object (default
32 MiB, maximum 8 GiB). Before selecting more than 64 MiB, check the spool and
multipart requirements for [large direct packs](docs/data-packs.md#large-direct-packs).
Committed retired versions and dead packs support [online GC](docs/online-gc.md)
with retention and snapshot protection. Mounted volumes
run online GC every five minutes by default. Run `simultafs gc --online --delete`
to collect immediately. Both paths read the encrypted header policy, which can
be updated with `set-gc-policy --offline`. Use `simultafs gc --orphans --delete`
to collect abandoned uploads from closed batch reservations. Both passes
also run on the mount schedule. The [protocol and TLA+ models](formal/gc/RUST-MAPPING.md)
explain publication fencing and delayed PUT limitations. New clean opens validate the latest inode.
Numeric uid/gid/mode/timestamps are persisted. Full POSIX semantics remain future work. Offline namespace checking
and repair use [fsck](docs/fsck.md); offline inspection and collection use
[gc](docs/garbage-collection.md). Use [scrub](docs/scrub.md) to authenticate
live and snapshot data records. See the [policy contract](docs/concurrency-and-metadata.md).
Large directories promote to an [encrypted B+tree](docs/directory-index.md), with
path-copy updates published by the same directory inode CAS.
Large file references and last-writer ranges use an [encrypted file index](docs/file-index.md).
Mounts have [local resource budgets, virtual capacity and on-demand S3 usage reporting](docs/resources-and-usage.md).
Read/private/shared memory mappings and msync are supported on S3 mounts; see
the [mapping contract](docs/memory-mapping.md) for durability and remote conflicts.

## Development environment

Use Linux, Rust stable, a C linker, and the FUSE 3 runtime. SimultaFS uses `fuser`'s
pure Rust mount implementation; libfuse development headers are not required.

```sh
# Debian / Ubuntu
sudo apt-get install build-essential fuse3

# Fedora
sudo dnf install gcc fuse3
```

With rustup installed, `rust-toolchain.toml` selects stable Rust, rustfmt, and
clippy. Mounting requires access to `/dev/fuse`; S3 mounts also require kernel
support for FUSE `DIRECT_IO_ALLOW_MMAP`.

```sh
cargo build --locked
mkdir -p mnt
cargo run --locked -- mount_test ./mnt
```

The process runs in the foreground. Use another terminal to inspect and unmount
it. The mountpoint must be an existing, empty directory.

```sh
ls -la mnt
cat mnt/README.txt
fusermount3 -u ./mnt
```

Set `RUST_LOG=debug` for debug logging. Run `cargo run -- --help` for CLI help.

## S3 connection check

For S3-compatible providers supporting Signature Version 4, set `S3_ACCESS_KEY_ID` and
`S3_SECRET_ACCESS_KEY` to the credentials issued by that provider. Set
`S3_SESSION_TOKEN` as well when using temporary credentials. Both keys must be
provided together; incomplete or empty values are rejected. Credentials are not
accepted as CLI arguments or stored by SimultaFS. Do not commit credentials.

Only these explicit S3 credentials are used. SimultaFS does not load AWS profiles,
SSO, workload roles, or instance metadata, and it ignores `AWS_*` credentials.
The AWS SDK is used as an S3 protocol client; no AWS account is needed for
non-AWS providers.

For an S3-compatible service, supply its endpoint and signing region. Use
path-style addressing if required by the provider:

```sh
cargo run --locked -- s3 check \
  --bucket my-bucket \
  --endpoint-url https://s3.example.com \
  --region us-east-1 \
  --force-path-style
```

For Cloudflare R2, use the S3 API endpoint shown in the bucket's dashboard
(normally `https://<ACCOUNT_ID>.r2.cloudflarestorage.com`) and `--region auto`.
Use the **Access Key ID and Secret Access Key** generated for R2's S3 API,
not a Cloudflare management API bearer token. Jurisdiction-specific buckets
may use a different endpoint; copy the endpoint from the dashboard.

```sh
# With S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY already exported:
cargo run --locked -- s3 check \
  --endpoint-url https://ACCOUNT_ID.r2.cloudflarestorage.com \
  --bucket my-bucket --region auto --force-path-style
```

`S3_BUCKET`, `S3_ENDPOINT_URL`, `S3_REGION`, and `S3_FORCE_PATH_STYLE`
can replace the corresponding flags. The signing region defaults to
`us-east-1`; set it to the value required by your provider. Without an endpoint
override, the SDK uses the standard AWS S3 endpoint for the specified region.

The command sends a signed **HeadBucket** request only. It does not create a
bucket, list objects, upload data, or connect the FUSE scaffold to S3. Success
confirms bucket access for this operation, not object read/write permissions.
AWS S3 requires `s3:ListBucket` permission for this check; errors such as 403
can indicate a missing bucket or insufficient access and are not always
specific enough to distinguish the two.

Before formatting a volume on a new backend, run the optional **write test**
with the same S3 settings. Use a disposable prefix where you have permission
to create, read, list and delete objects.

```sh
simultafs s3 capabilities --bucket my-bucket --prefix scratch/
```

The command checks HeadBucket, then writes a randomly named probe object.
It verifies duplicate creation is rejected, exactly one of two concurrent
If-Match writes succeeds, and a stale ETag cannot overwrite the winner. It
compares the stored bytes and ETag, tests Range GET, HEAD and ListObjectsV2,
then deletes the object and verifies it is gone. A failure returns a nonzero
exit code. Cleanup runs after confirmed creation even if a later check fails.
Versioned buckets may retain older versions and delete markers. Omitting
`--prefix` places the probe at the bucket root. Each operation has its own
timeout. One successful race cannot guarantee atomicity under every workload.

`--timeout-seconds` defaults to 120 seconds, including adaptive SDK retries (at
most three attempts). Non-PUT requests have a per-attempt timeout of half the
operation timeout; GET body reads also have an idle timeout of that length.
PUT requests can use the full operation timeout to upload a pack on a slow
uplink, with all retries sharing that same total budget. The timeout bounds the
complete `s3 check` command and each individual S3 operation (including GET body streaming) during a mount, not a
whole file transfer. The reusable `storage::s3::Connection` uses
`RequestChecksumCalculation::WhenRequired` for S3-compatible provider
compatibility and shares an SDK HTTP connection pool across clones.

## Validation

The [directory/Drive request profile](docs/benchmarks/directory-drive-2026-12-06.md)
records the earlier lease-based optimization. The new [atomic namespace](docs/atomic-namespace.md)
supersedes that protocol; its [1/2/4/8-client contention measurements](docs/benchmarks/atomic-namespace-2026-12-06.md)
include actual S3/Drive requests, successes, CAS conflicts and latency tradeoffs.
The [local MinIO profile](docs/benchmarks/minio-namespace-2026-12-06.md) separates XFS/tmpfs write latency
from root contention and lists GET/PUT counts for individual filesystem operations.
The [immutable-cache and retry comparison](docs/benchmarks/minio-namespace-cache-2026-12-06.md)
measures request reductions alongside the remaining contention and latency regressions.
The [Drive/writeback follow-up](docs/benchmarks/drive-namespace-cache-2026-12-06.md) distinguishes
local-cache response time from completed Drive upload and verifies post-flush updates.

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo build --locked
./scripts/smoke-fuse.sh
```

The smoke test mounts a temporary filesystem and checks directory listing, file
contents, write rejection, and clean unmount. It requires `/dev/fuse`.
GitHub Actions runs these checks. The S3 integration tests use a local HTTP
server and dummy credentials to verify signed HEAD requests and access-denied
handling; they do not contact a cloud provider. They also verify rejection of
incomplete credentials and the absence of an AWS credential fallback. The MinIO
integration workflow also runs `s3 capabilities` against a disposable bucket.

## Object formats and encryption

- [Header v17](docs/header-format.md): password keyslots, protected root inode ID
  and filesystem-wide inode naming configuration.
- [Inode v16/UUID data packs](docs/object-format.md): wrapped per-inode key, common
  inode/data encryption profile, inline data or partial-record slice extents.
  UUID-named packs contain independent nonce/ciphertext/tag records; private
  metadata pages retain keyed allocation/index names.
- [UUID data packs](docs/data-packs.md): shared immutable packs, record-local range
  reads and volume-wide GC.
- [Whole-file COW clones](docs/copy-on-write.md): independent inode keys with shared
  immutable-record capabilities; `clone SOURCE DESTINATION` in one volume.
- [Online snapshots](docs/offline-snapshots.md): immutable tree references, shared
  metadata/data, catalog-based GC retention and online directory restore.
- [Crypto profiles and key hierarchy](docs/crypto.md): XChaCha20-Poly1305,
  AES-256-GCM-SIV, Argon2id, HKDF-SHA256, HMAC-SHA256; explicit stable algorithm IDs.

`crypto::objects` creates/unlocks headers, seals/opens inode objects, and seals/opens
chunks in memory, including shared access using a separately granted inode key.
The [S3 volume layer](docs/s3-fuse.md) connects these helpers to writable FUSE
and encrypted directory indexes. Old experimental formats are incompatible and
rejected. Basic POSIX attributes and keyslot management are included; master-key
rotation and revocation remain future work. The cryptographic integration has
not received a security audit.

### Storage format stability

The current storage schema intentionally breaks compatibility with previous volumes:

- Header `SMTFSHDR` / `SMTFSCFG` v17 ([header-format.md](docs/header-format.md))
- Inode `SMTFSINO` / `SMTFSINB` v16 and data-chunk / pack-record v2 ([object-format.md](docs/object-format.md), [data-packs.md](docs/data-packs.md))
- Directory payload `SMTFSDIR` v1/v2 and directory page `SMTFSDPG` v2 ([directory-index.md](docs/directory-index.md))
- Namespace root/B+Tree pages v14 ([atomic-namespace.md](docs/atomic-namespace.md))
- File index page `SMTFSFPG` v5 ([file-index.md](docs/file-index.md))
- Snapshot catalog `SMTFSSCT` / `SMTFSSCO` v4 ([offline-snapshots.md](docs/offline-snapshots.md))

Filenames are fixed as UTF-8 (1–255 bytes) and inode kinds are fixed to regular
files, directories and symlinks (no FIFO/socket/device `mknod` kinds). Earlier
experimental versions (header v1–v16, inode v1–v15, namespace v1–v13,
file-index v1–v4, snapshot catalog v1–v3) remain rejected. Future format additions should prefer
forward-compatible `Extension` records, new algorithm IDs, versioned frames or
separate reserved object namespaces, and any breaking version bump requires a
documented compatibility or migration path.

Optional [encrypted persistent small-file writeback](docs/encrypted-writeback.md)
adds an encrypted WAL with restart recovery and local namespace acknowledgement
through `mount --writeback-cache-dir`. Conflicting files are isolated while healthy
changes continue. Data objects remain private to each inode; fsync waits for S3
namespace publication. It uses the existing volume format.

## Key management

See [keyslots and header recovery](docs/key-management.md) for `inspect`, `add-key`,
`change-key`, `remove-key`, `header-backup`, and `header-restore`. Slots are named
by UUID; a single slot is selected automatically.

### Changing a key password

With the S3 connection environment already configured:

Run `simultafs change-key --prefix test/` to enter the current and new passwords
with terminal echo disabled. New passwords are entered twice. `format`,
`mount`, and `gc` also prompt when `--password-file` (or
`SIMULTAFS_PASSWORD_FILE`) is omitted. For unattended use, provide password files:

```sh
simultafs change-key --prefix test/ \
  --password-file /private/old-password \
  --new-password-file /private/new-password
```

The command authenticates the selected password slot (`--slot UUID` is required
when multiple slots exist), wraps the same master
key using fresh Argon2id salt/AEAD nonces, reseals the authenticated header and
replaces it with one If-Match PUT. Concurrent header changes fail without rebasing.
Inodes/chunks are unchanged and existing mounts keep working. This replaces a
password wrapper; it does not revoke a master key or cached old header. Keep the
new password file private. Additional keyslots, if present, are preserved.

## Source layout and writeback

Command-line parsing, password input and command execution live in `src/cmd/`.
`mount` runs the encrypted S3 filesystem; `mount_test` runs the read-only development scaffold.
FUSE wiring lives in `src/handlers/`, separated into file/directory callbacks and
adapter state. `src/volume/` owns file buffers, write generations and inode commits;
`src/storage/` owns S3 I/O. `src/format/` and `src/crypto/` remain independent
format and cryptographic implementation groups.

The [writeback contract](docs/writeback.md) defines background upload during writes,
partial fsync and append, retained errors, asynchronous close and shutdown drain. No stored format
change is required. Public S3 transport types now live under `simultafs::storage::s3`. The
[streaming writeback validation](docs/benchmarks/writeback-2026-11-25.md) records
mid-stream fsync/close checks, fault injection and a mounted 10 GiB run.

## Local crypto benchmark

```sh
cargo run --release --locked --example crypto_bench -- --ten-gib
```

CSV on stdout, metadata sizes on stderr. Three samples per case by default;
`--mib-per-sample` controls the logical input size (default 64 MiB). Cases cover
4 KiB, 64 KiB, 1 MiB and 8 MiB chunks, raw in-place AEAD, complete chunk seal/open,
three-worker aggregate encryption, inode serialization, and password KDF latency.
The [recorded benchmark](docs/benchmarks/crypto-2026-11-24.md) includes raw CSV
and environment details. The optional 10 GiB stream retains one chunk at a time; it performs no network or
disk I/O. Results measure CPU/allocation costs, not NAS throughput.

## Design direction

- Per-file inodes and independent encrypted data chunks.
- Inline data in inode objects for small files.
- Immutable data/metadata uploads followed by one atomic namespace root CAS.
- Metadata conflict detection, merge, and retry.
- Client-side encryption of object names and contents.

Rename, rmdir, hard links, symlinks and object-free sparse ranges are implemented.
Whole-file [COW clones](docs/copy-on-write.md) use `simultafs clone SOURCE DESTINATION`
within one volume, reusing committed data records with private inode keys/index pages.
Cross-directory rename, mkdir and link-count changes commit atomically through the
[namespace root CAS](docs/atomic-namespace.md). Header v17/inode v16 are a breaking
format change: recreate a fresh volume or export/import with separate old/new clients.
Online orphan collection uses encrypted upload reservations.

## License

[The Unlicense](LICENSE). Dependencies retain their respective licenses.

[Atomic namespace transactions](docs/atomic-namespace.md) replace all directory
leases with immutable metadata path copies and one root CAS. The existing file
byte-range merge policy remains in force.
