# Metadata read caching

New mounts default to a 20-second metadata root cache. This reduces repeated S3
GETs for lookup, getattr, directory listing and clean opens. Changes made by other
clients may remain invisible until the cached root expires and another lookup or
listing refreshes it. Existing kernel directory caching can add a small delay;
this is not a cross-device notification service. Already-open descriptors retain
their pinned data view as before.

```sh
# Default; existing mount scripts need no new option after upgrading the client.
simultafs mount /path/to/mount --cache-dir /private/cache \
  --metadata-cache-seconds 20 [existing S3/volume options]

# Validate each backend metadata read instead of reusing a timed root.
simultafs mount /path/to/mount --cache-dir /private/cache \
  --metadata-cache-seconds 0 [existing S3/volume options]
```

The setting accepts 0–300 seconds. The library defaults to zero until explicitly
configured with `Volume::set_metadata_cache_ttl`; only the mount CLI defaults to
20 seconds. There is no storage-format change. The cache is in client memory and
starts from a freshly authenticated root when a new client opens the volume.
It is independent of rclone's persistent disk cache and delayed Drive writeback.

## Writes and local visibility

Confirmed local commits replace the cached root immediately. Cache hits do not
extend its validation age. Reads within an operation use one immutable tree, so
a cached view is older but internally consistent, not a mixture of half a commit.
Concurrent expiry readers share one refresh. If refresh fails after expiry, the
operation returns the error rather than serving an expired root indefinitely.
Validation age starts before the network request, not when a delayed response
arrives. Older responses cannot replace a newer observed root or renew its age.

Only ordinary metadata reads use the timed policy. Write transactions, CAS
conflict/read-set validation, cached-precondition error guards, administrative
scans and file-session recovery still use fresh roots. Cached mmap-origin checks
also remain fresh. Missing-key checks and revision comparisons continue to detect
concurrent creates/deletes, overlapping writes and ABA changes. Disjoint file
updates retain the existing merge policy; conflicting edits stay dirty and return
an error. Fsync still publishes pending writes; it does not turn a cached read
into a cross-device synchronization request.

The cache introduces bounded stale reads, including positive and negative name
lookups. A stale lookup can temporarily hide a remote create, but attempting a
write still validates against the actual root. For example, create cannot succeed
over an unseen remote create of the same name: CAS/revalidation returns EEXIST.
Local create/rename/delete results use the newly committed root immediately.

Offline GC/fsck/restore keep their existing exclusive/offline requirements. The
metadata read cache does not make online physical reclamation safe. Data-pack
streaming, resource budgets and writeback durability boundaries are unchanged.

## Verification and profiling

`SIMULTAFS_TRACE_REQUESTS=1` attributes actual root reads by static operation/call
site without logging names, object keys or credentials. Cache hits perform no root
request. The benchmark scripts expose `--metadata-cache-seconds`, defaulting to zero
for legacy strict-visibility assertions. MinIO accepts a nonzero value with
`--copy-only`; cached concurrent writers are tested separately using a fresh
strict observer, so legitimate stale reads are not mistaken for lost writes.
