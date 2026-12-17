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

`--max-objects` bounds the inventory for each tree (default 1,000,000).
`--max-records` bounds the number of distinct records across all trees
(default 1,000,000). Scrub combines consecutive records in the same pack
into one range GET, up to the local pack size target. Each record is still
authenticated separately. Independent ranges run in parallel, up to the
writer policy's concurrency limit (eight by default). Descriptor and buffer
memory count against the volume budget. When buffers are scarce, scrub
shortens ranges or waits for outstanding reads to finish.

Scrub exits nonzero on the first detected reference, read or authentication
failure. It rechecks the object inventory and namespace content root even
after a verification failure. If either changed, the command reports a
volume change and asks you to retry. Otherwise an authentication error
identifies the pack key, record offset and a referencing inode. A failed
range GET identifies the first record in that range.

Use a quiet volume for a complete result. Scrub reads a captured metadata
root without registering a reader lease or writing to the namespace control
register. It does not change or repair filesystem content. Exclusive offline
maintenance still requires all clients, including scrub readers, to finish
or stop.
