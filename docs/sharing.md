# UUID sharing

Sharing is an optional feature of the existing binary and repository:

```sh
cargo build --release --features sharing
```

The server and publisher are separate commands. The server has S3 read access,
serves ciphertext over HTTP, and keeps UUID grants in SQLite. The publisher
opens the source volume locally, prepares and uploads an immutable encrypted
bundle, and registers it with the server. Recipients need only the private ticket
and HTTP access; they need neither S3 credentials nor the volume password.

Create a random administrative token file, then run the server:

```sh
umask 077
openssl rand -hex 32 > share-admin.token
simultafs share-server --bucket example --database shares.sqlite \
  --admin-token-file share-admin.token --listen 127.0.0.1:8080
```

The usual `S3_ACCESS_KEY_ID` and `S3_SECRET_ACCESS_KEY` environment variables and
S3 endpoint/region flags apply. See `simultafs share-server --help`. Expose the
server through HTTPS when accessing it across a network. The default listener
is loopback. The server needs `GetObject` for `simultafs-shares/`; publishing needs
write access to that prefix in the same bucket and read access to the source
volume. No bucket listing or volume password is needed by the server.

Publish a regular file's committed contents:

```sh
simultafs share create dir/file --bucket example \
  --server http://127.0.0.1:8080 --admin-token-file share-admin.token \
  --ticket recipient.json --cache-dir /private/share-cache
```

Deliver `recipient.json` privately to the recipient, who runs:

```sh
simultafs share get --ticket recipient.json --output received-file
```

The ticket contains the server URL, UUID, and decryption key. It is written with
mode 0600, and existing ticket/output files are never overwritten. The recipient
output is also created with mode 0600 and is removed if a transfer or
cryptographic check fails. Server redirects are disabled.

Revoke subsequent HTTP reads:

```sh
simultafs share revoke UUID --server http://127.0.0.1:8080 \
  --admin-token-file share-admin.token
```

Anyone possessing the UUID can request the encrypted manifest and its granted
ranges. Possessing the ticket also permits decryption. This is a bearer
capability protocol, without user accounts or per-person permissions. The admin
token authorizes registration and revocation only and is never included in a
recipient ticket. Revocation cannot erase bytes already downloaded.

## Packs and permitted ranges

A share is a stable copy of the selected file's visible bytes. Publishing repacks
those bytes with a fresh share key into 4 MiB packs of independently authenticated
128 KiB records. This keeps source history and other files out of a grant, even
when the original volume packs contain several files or partially visible
records. Inline and sparse files work too; sparse holes are materialized as zeros.
Directories and symlinks are currently unsupported. Publishing resolves the path and
reads the bytes from one pinned, committed namespace tree, so concurrent writers
can neither tear the copy nor make publishing fail; their later commits are
simply not part of the share.

The encrypted manifest specifies record order, pack UUIDs, ciphertext offsets,
and plaintext lengths. SQLite stores its ciphertext and an explicit allowlist of
`(share UUID, pack UUID, offset, ciphertext length)` tuples. The server checks an
exact tuple before issuing an S3 ranged GET and checks it again after fetching.
It never fetches whole packs. Arbitrary subranges, adjacent records, packs from
another share, and raw S3 keys are not exposed. Recipients authenticate the
manifest and each record locally before writing plaintext.

Version 1 endpoints:

| Method | Path | Authorization / result |
| --- | --- | --- |
| POST | `/v1/shares/{uuid}` | Admin bearer token; JSON encrypted manifest and range grants; 201 or 409 |
| GET | `/v1/shares/{uuid}` | UUID capability; encrypted manifest bytes |
| GET | `/v1/shares/{uuid}/packs/{pack}?offset=N&len=N` | UUID capability and exact granted range; ciphertext bytes |
| DELETE | `/v1/shares/{uuid}` | Admin bearer token; revoke manifest and all range grants |

Unknown or revoked UUIDs and unauthorized ranges return 404. Responses use
`Cache-Control: no-store`. Manifest encryption uses an HKDF subkey of the ticket key
and binds the share UUID; record AEAD uses a separate `DataRecord` subkey and
binds the share UUID, pack identity, and physical offset. The admin bearer token
is checked before a POST or DELETE body is read. No decryption key is transmitted to the server.

`--share-prefix` defaults to `simultafs-shares/` on both publishing and serving.
Keep it outside every live volume prefix so volume GC cannot remove shared
objects. Publishing refuses a prefix that overlaps its source volume prefix in either
direction. Revocation removes
SQLite grants but retains S3 ciphertext. Failed publication attempts clean up
uploaded packs where possible; process interruption can leave orphan packs.
Automatic share storage cleanup and expiry are not implemented. Each share is
limited to 100,000 records (about 12 GiB) and an 8 MiB encrypted manifest.
