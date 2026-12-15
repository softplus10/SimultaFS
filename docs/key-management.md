# Keys, slots and header recovery

`format` creates one password keyslot. Slot IDs and new volume IDs are random
UUID v4 values; the header stores each ID as 16 bytes. `change-key` preserves the
selected slot's UUID. `add-key` creates another UUID and another password wrapper
for the **same master key**. These commands do not rotate master/inode keys or
rewrite file data. `change-password` has been replaced by `change-key` without
an alias.

## Inspection and slot selection

```sh
simultafs inspect --prefix test/
simultafs inspect --prefix test/ --id-only
simultafs inspect --prefix test/ --verify --password-file /private/password
```

Default inspection prints only public header metadata: format version, volume
ID, current ETag, slot UUIDs, algorithm IDs and Argon2id work settings. It labels
the metadata **NOT VERIFIED**. `--verify` authenticates the complete header with
a selected password; a failed verification produces an error before printing
metadata. No master, inode or naming key is printed. `--id-only` is a read-only,
unverified volume ID query, not a UUID setter.

A single slot is selected automatically. With multiple slots, explicitly supply
`--slot UUID` to `mount`, `gc`, `change-key`, `add-key`, `remove-key`,
`inspect --verify`, `set-gc-policy`, or `header-restore`. This selects exactly one KDF; passwords
are never tried against every slot. `inspect` without verification and
`header-backup` do not need passwords. `--password-file` retains the existing
file/TTY input policy; it does not select a slot.

## Adding, changing and removing keys

With UUIDs obtained from `inspect`:

```sh
simultafs add-key --prefix test/ --slot "$EXISTING_SLOT" \
  --password-file /private/current --new-password-file /private/recovery
simultafs change-key --prefix test/ --slot "$RECOVERY_SLOT" \
  --password-file /private/recovery --new-password-file /private/new-recovery
simultafs remove-key --prefix test/ --slot "$RECOVERY_SLOT" \
  --password-file /private/new-recovery --target-slot "$EXISTING_SLOT"
```

`add-key` prints the new slot UUID. Up to 64 slots are supported. To remove a
slot, authenticate with a **different slot that will remain**; removing the last
slot is rejected. There is no password-search removal command. When password
files are omitted, new passwords are entered twice with terminal echo disabled.

Every edit authenticates the original header, uses fresh nonces (and fresh KDF
salt for a new/replaced password), reseals the slot-authenticating configuration,
and publishes one conditional PUT using the exact original ETag. Concurrent
edits fail rather than rebase. Existing mounts keep their unlocked keys.

Deleting a slot or changing a password does not revoke a master key or old
header already held by another client. Old header backups, S3 object versions
and cached keys can preserve access. Recovery passwords provide full volume
access, not limited user permissions.

## Header backup and restore

```sh
simultafs header-backup --prefix test/ --output /private/test.header
```

This saves the exact encrypted header bytes to a new local file, created with
mode 0600 and synchronized before reporting success. Existing files (including
symlinks) are not overwritten. Backup performs structural validation but does
not authenticate metadata. A backup is only the header, not an inode/chunk or
whole-volume backup; keep data backups separately.

Stop **all clients and mappings** before restoring, and leave them stopped until
completion. The `--offline` flag is an assertion by the operator, not a remote
lock or an automatic check. Supply the volume ID from a trusted record:

```sh
simultafs header-restore --prefix test/ --input /private/test.header \
  --expected-id "$VOLUME_ID" --expected-etag "$CURRENT_HEADER_ETAG" \
  --password-file /private/backup-password --offline
```

The backup password and `--slot` refer to the slots in the backup. The command
bounds the input size, checks the expected volume ID, authenticates the backup,
and loads/authenticates its root inode at the target S3 prefix before any write.
This also prevents treating a different prefix as a volume clone.

If a header exists, its exact current ETag is mandatory. Obtain it from `inspect`
or from the provider's HEAD response if the current header cannot be decoded.
A structurally valid destination header from another volume is rejected. An
unreadable header can be replaced only after the backup/root validation and the
same ETag check. When the header is missing, omit `--expected-etag`; the PUT is
create-only. A concurrent change returns a conflict, with no automatic retry on
a newer ETag. Failed validation does not publish anything.

Restoration replaces all slots with those in the backup, restoring old passwords
and losing subsequent slot edits. It does not recover missing data objects,
repair namespace operations, revoke cached keys, or migrate a volume. A transport
error can still have an ambiguous outcome under the normal S3 PUT contract;
inspect and authenticate the destination before deciding what to do next.
