# Data integrity scrub

`simultafs scrub` authenticates committed file data reachable from the live
namespace and each saved snapshot. Inline contents are authenticated while
opening inode metadata. For packed data it fetches each referenced record
range and verifies its authenticated encryption tag with the recorded key,
pack name and record offset.

```sh
simultafs scrub --prefix test/ --password-file /private/password
```

The check counts each pack record once across hard links, COW clones and
snapshots. It reads the complete encrypted record when any slice is reachable.
It skips sparse holes, follows no symlink targets and leaves unreferenced packs
and records outside the scan. The report's byte count is the amount of pack
plaintext authenticated, counted once per unique record.

`--max-objects` bounds the inventory for each tree (default 100,000).
`--max-records` bounds the number of distinct records across all trees
(default 1,000,000). The scanner uses a single record buffer at a time and
charges descriptor and buffer memory to the volume's resource budget.

The command exits nonzero on the first failed reference, read or
authentication check. Record errors identify the pack key, record offset and
an inode that references it. It also fails if the namespace content root or
object inventory changes during the scan. Use a quiet volume for a complete
result. The existing reader lease protects the captured live tree and snapshot
catalog from online GC while the check runs. The lease uses the namespace
control register and requires conditional S3 PUT permission for that register.
The scrub does not change or repair filesystem content.
Exclusive offline maintenance still requires all clients, including scrub
readers, to finish or stop.
