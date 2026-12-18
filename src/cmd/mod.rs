//! Command-line parsing and command execution for the simultafs binary.
mod add_key;
mod args;
mod change_key;
mod clone;
mod format;
mod fsck;
mod gc;
mod header_backup;
mod header_restore;
mod inspect;
mod mount;
mod mount_session;
mod mount_test;
mod password_input;
mod remove_key;
mod s3;
mod scrub;
mod set_gc_policy;
#[cfg(feature = "sharing")]
mod share;
mod snapshot;
mod writeback;

use clap::{Parser, Subcommand};
use simultafs::storage::s3::ConnectionError;

#[derive(Parser)]
#[command(
    version,
    about = "SimultaFS: client-side encrypted filesystem with multi-client access"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Serve, create, receive or revoke UUID-based encrypted shares.
    #[cfg(feature = "sharing")]
    Share(share::Args),
    /// Run the optional axum/SQLite sharing server with S3 access.
    #[cfg(feature = "sharing")]
    ShareServer(share::ServerArgs),
    /// Manage online, read-only snapshots of committed metadata.
    Snapshot(snapshot::Args),
    /// COW-clone a committed regular file into a new path in the same volume.
    Clone(clone::Args),
    /// Mount the read-only development filesystem in the foreground.
    #[command(name = "mount_test")]
    MountTest(mount_test::Args),
    /// Initialize a new encrypted volume in an unused S3 prefix.
    Format(format::Args),
    /// Replace the password wrapping a selected keyslot.
    ChangeKey(change_key::Args),
    /// Add another password for this volume.
    AddKey(add_key::Args),
    /// Remove a keyslot, authenticating with a remaining slot.
    RemoveKey(remove_key::Args),
    /// Inspect public header metadata, optionally authenticating it.
    Inspect(inspect::Args),
    /// Save the encrypted header to a new private local file.
    HeaderBackup(header_backup::Args),
    /// Restore a header while all clients are stopped.
    HeaderRestore(header_restore::Args),
    /// Check namespace consistency; repairs require all clients to be stopped.
    Fsck(fsck::Args),
    /// Authenticate data in the live tree and saved snapshots.
    Scrub(scrub::Args),
    /// Inspect objects or collect them in online or exclusive offline mode.
    Gc(gc::Args),
    /// Update the encrypted online GC policy while mounts and collectors are stopped.
    SetGcPolicy(set_gc_policy::Args),
    /// Mount an encrypted S3 volume with experimental writable FUSE support.
    Mount(mount::Args),
    /// List, export and recover local writeback conflicts.
    Writeback {
        #[command(subcommand)]
        command: writeback::Command,
    },
    /// Check S3 access, test backend capabilities, or inspect usage.
    S3 {
        #[command(subcommand)]
        command: s3::Command,
    },
}

pub(crate) fn run() -> Result<(), ConnectionError> {
    match Cli::parse().command {
        #[cfg(feature = "sharing")]
        Command::Share(args) => share::run(args),
        #[cfg(feature = "sharing")]
        Command::ShareServer(args) => share::serve(args),
        Command::Snapshot(args) => snapshot::run(args),
        Command::Clone(args) => clone::run(args),
        Command::MountTest(args) => mount_test::run(args),
        Command::Format(args) => format::run(args),
        Command::ChangeKey(args) => change_key::run(args),
        Command::AddKey(args) => add_key::run(args),
        Command::RemoveKey(args) => remove_key::run(args),
        Command::Inspect(args) => inspect::run(args),
        Command::HeaderBackup(args) => header_backup::run(args),
        Command::HeaderRestore(args) => header_restore::run(args),
        Command::Fsck(args) => fsck::run(args),
        Command::Scrub(args) => scrub::run(args),
        Command::Gc(args) => gc::run(args),
        Command::SetGcPolicy(args) => set_gc_policy::run(args),
        Command::Mount(args) => mount::run(args),
        Command::Writeback { command } => writeback::run(command),
        Command::S3 { command } => s3::run(command),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::{CommandFactory, error::ErrorKind};

    #[cfg(feature = "sharing")]
    #[test]
    fn sharing_server_publisher_and_recipient_are_separate_commands() {
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "share-server",
                "--bucket",
                "b",
                "--database",
                "shares.sqlite",
                "--admin-token-file",
                "token",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "share",
                "create",
                "dir/file",
                "--bucket",
                "b",
                "--server",
                "https://share.example",
                "--admin-token-file",
                "token",
                "--ticket",
                "recipient.json",
                "--cache-dir",
                "/cache",
            ])
            .is_ok()
        );
        // Receiving requires no S3 configuration, administrator token or password.
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "share",
                "get",
                "--ticket",
                "recipient.json",
                "--output",
                "file",
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["simultafs", "share", "serve"]).is_err());
    }

    #[test]
    fn command_definitions_are_consistent() {
        Cli::command().debug_assert();
    }

    #[test]
    fn format_and_mount_accept_independent_pack_sizes() {
        for command in ["format", "mount"] {
            let mut args = vec!["simultafs", command, "--bucket", "b"];
            if command == "mount" {
                args.extend(["/mnt", "--cache-dir", "/cache"]);
            }
            assert!(Cli::try_parse_from(&args).is_ok());
            args.extend(["--chunk-size", "131072", "--pack-size", "524288"]);
            assert!(Cli::try_parse_from(args).is_ok());
        }
        let cli = Cli::try_parse_from(["simultafs", "format", "--bucket", "b"]).unwrap();
        let Command::Format(args) = cli.command else {
            panic!()
        };
        assert_eq!(args.volume.pack_size, simultafs::volume::DEFAULT_PACK_SIZE);

        let cli = Cli::try_parse_from([
            "simultafs",
            "format",
            "--bucket",
            "b",
            "--chunk-size",
            "131072",
            "--pack-size",
            "65536",
            "--create-bucket",
        ])
        .unwrap();
        let Command::Format(args) = cli.command else {
            panic!()
        };
        // Reject before prompting for a password or creating/accessing a bucket.
        let error = format::run(args).unwrap_err();
        assert!(error.to_string().contains("must be at least record size"));
    }

    #[test]
    fn clone_requires_source_and_destination_in_one_volume() {
        let cli = Cli::try_parse_from([
            "simultafs",
            "clone",
            "dir/source",
            "dir/copy",
            "--bucket",
            "b",
        ])
        .unwrap();
        assert!(matches!(cli.command, Command::Clone(_)));
        assert!(Cli::try_parse_from(["simultafs", "clone", "source", "--bucket", "b"]).is_err());
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "clone",
                "source",
                "copy",
                "--bucket",
                "b",
                "--for-share"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "clone",
                "source",
                "copy",
                "--bucket",
                "b",
                "--for-share",
                "--cache-dir",
                "/cache"
            ])
            .is_ok()
        );
    }

    #[test]
    fn snapshot_operations_support_online_use() {
        let args = [
            "simultafs",
            "snapshot",
            "--bucket",
            "b",
            "restore",
            "saved",
            "copy",
        ];
        assert!(Cli::try_parse_from(args).is_ok());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--offline"])).is_ok());
        for operation in [
            vec!["create", "saved"],
            vec!["delete", "saved"],
            vec!["list"],
            vec!["ls", "saved"],
            vec!["cat", "saved", "file", "--cache-dir", "/cache"],
        ] {
            assert!(
                Cli::try_parse_from(
                    ["simultafs", "snapshot", "--bucket", "b"]
                        .into_iter()
                        .chain(operation)
                )
                .is_ok()
            );
        }
    }

    #[test]
    fn mount_selects_the_s3_filesystem_and_requires_a_cache_directory() {
        let cli = Cli::try_parse_from([
            "simultafs",
            "mount",
            "/mnt",
            "--bucket",
            "test-bucket",
            "--cache-dir",
            "/cache",
        ])
        .unwrap();
        assert!(matches!(cli.command, Command::Mount(_)));

        let error = Cli::try_parse_from(["simultafs", "mount", "/mnt", "--bucket", "test-bucket"])
            .err()
            .expect("S3 mounts require --cache-dir");
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        assert!(error.to_string().contains("--cache-dir"));
    }

    #[test]
    fn writeback_controls_are_local_and_recovery_accepts_a_header_backup() {
        let id = "7fe5dd55-4941-4ceb-a1f7-a5b03256c812";
        for args in [
            vec![
                "mount",
                "/mnt",
                "--bucket",
                "b",
                "--cache-dir",
                "/cache",
                "--writeback-dir",
                "/wb",
            ],
            vec!["writeback", "list", "--writeback-dir", "/wb"],
            vec!["writeback", "export", id, "--writeback-dir", "/wb"],
            vec![
                "writeback",
                "recover",
                "--input",
                "a",
                "--output",
                "b",
                "--header",
                "backup",
                "--slot",
                id,
            ],
            vec![
                "writeback",
                "recover",
                "--input",
                "a",
                "--output",
                "b",
                "--bucket",
                "bucket",
            ],
        ] {
            Cli::try_parse_from(["simultafs"].into_iter().chain(args)).unwrap();
        }
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "writeback",
                "export",
                "invalid",
                "--writeback-dir",
                "/wb"
            ])
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "writeback",
                "recover",
                "--input",
                "a",
                "--header",
                "backup"
            ])
            .is_err()
        );
    }

    #[test]
    fn mount_test_selects_the_development_filesystem_without_s3_arguments() {
        let cli = Cli::try_parse_from(["simultafs", "mount_test", "/mnt"]).unwrap();
        assert!(matches!(cli.command, Command::MountTest(_)));
    }

    #[test]
    fn auto_unmount_requires_explicit_access_policy() {
        let args = [
            "simultafs",
            "mount",
            "/mnt",
            "--bucket",
            "b",
            "--cache-dir",
            "/cache",
            "--auto-unmount",
        ];
        let error = Cli::try_parse_from(args).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        assert!(error.to_string().contains("--allow-other"));
        for access in ["--allow-other", "--allow-root"] {
            assert!(Cli::try_parse_from(args.into_iter().chain([access])).is_ok());
        }
        assert!(
            Cli::try_parse_from(args.into_iter().chain(["--allow-other", "--allow-root"])).is_err()
        );
        let mount = &args[..args.len() - 1];
        assert!(
            Cli::try_parse_from(mount.iter().copied().chain(["--shutdown-timeout", "1"])).is_ok()
        );
        for value in ["0", "86401"] {
            assert!(
                Cli::try_parse_from(mount.iter().copied().chain(["--shutdown-timeout", value]))
                    .is_err()
            );
        }
    }

    #[test]
    fn online_gc_policy_flags_belong_to_volume_creation() {
        let gc_flags = [
            "--gc-interval-seconds",
            "600",
            "--gc-retention-seconds",
            "172800",
            "--gc-target-objects",
            "1234",
            "--gc-max-objects",
            "5000000000",
        ];
        assert!(
            Cli::try_parse_from(
                ["simultafs", "format", "--bucket", "b"]
                    .into_iter()
                    .chain(gc_flags),
            )
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(
                [
                    "simultafs",
                    "mount",
                    "--bucket",
                    "b",
                    "--cache-dir",
                    "/cache",
                    "/mnt"
                ]
                .into_iter()
                .chain(gc_flags),
            )
            .is_err()
        );
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "gc",
                "--bucket",
                "b",
                "--online",
                "--max-objects",
                "50000",
            ])
            .is_err()
        );
    }

    #[test]
    fn gc_policy_edit_requires_offline_assertion_and_a_valid_update() {
        let command = ["simultafs", "set-gc-policy", "--bucket", "b"];
        for flags in [
            vec!["--max-objects", "200000"],
            vec!["--offline"],
            vec!["--offline", "--max-objects", "0"],
            vec!["--offline", "--target-objects", "0"],
            vec!["--offline", "--interval-seconds", "4294967296"],
        ] {
            assert!(Cli::try_parse_from(command.into_iter().chain(flags)).is_err());
        }
        assert!(
            Cli::try_parse_from(command.into_iter().chain([
                "--offline",
                "--max-objects",
                "200000",
                "--interval-seconds",
                "0",
                "--retention-seconds",
                "172800",
                "--target-objects",
                "1000",
            ]))
            .is_ok()
        );
    }

    #[test]
    fn gc_deletion_requires_an_explicit_collection_mode() {
        let error = Cli::try_parse_from(["simultafs", "gc", "--bucket", "test-bucket", "--delete"])
            .err()
            .expect("GC deletion requires --online or --offline");
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        assert!(error.to_string().contains("--offline"));

        let cli = Cli::try_parse_from([
            "simultafs",
            "gc",
            "--bucket",
            "test-bucket",
            "--delete",
            "--offline",
        ])
        .unwrap();
        assert!(matches!(cli.command, Command::Gc(_)));
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "gc",
                "--bucket",
                "test-bucket",
                "--delete",
                "--online",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "gc",
                "--bucket",
                "test-bucket",
                "--delete",
                "--online",
                "--offline"
            ])
            .is_err()
        );
    }

    #[test]
    fn fsck_repair_requires_explicit_offline_mode() {
        let cli = Cli::try_parse_from(["simultafs", "fsck", "--bucket", "test-bucket"]).unwrap();
        assert!(matches!(cli.command, Command::Fsck(_)));

        let error =
            Cli::try_parse_from(["simultafs", "fsck", "--bucket", "test-bucket", "--repair"])
                .err()
                .expect("fsck --repair requires --offline");
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        assert!(error.to_string().contains("--offline"));

        let cli = Cli::try_parse_from([
            "simultafs",
            "fsck",
            "--bucket",
            "test-bucket",
            "--repair",
            "--offline",
        ])
        .unwrap();
        assert!(matches!(cli.command, Command::Fsck(_)));
    }
    #[test]
    fn capacity_is_display_only_and_delta_usage_is_unavailable() {
        let mount = [
            "simultafs",
            "mount",
            "/mnt",
            "--bucket",
            "b",
            "--cache-dir",
            "/cache",
        ];
        assert!(Cli::try_parse_from(mount.into_iter().chain(["--capacity-gib", "1024"])).is_ok());
        assert!(Cli::try_parse_from(mount.into_iter().chain(["--capacity-gib", "0"])).is_err());
        assert!(Cli::try_parse_from(mount.into_iter().chain(["--usage-mode", "delta"])).is_err());
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "usage-checkpoint",
                "--bucket",
                "b",
                "--offline"
            ])
            .is_err()
        );
    }

    #[test]
    fn key_commands_require_valid_uuids_and_restore_requires_offline_mode() {
        let slot = "7fe5dd55-4941-4ceb-a1f7-a5b03256c812";
        for command in ["add-key", "change-key"] {
            assert!(
                Cli::try_parse_from(["simultafs", command, "--bucket", "b", "--slot", slot])
                    .is_ok()
            );
            assert!(
                Cli::try_parse_from(["simultafs", command, "--bucket", "b", "--slot", "bad"])
                    .is_err()
            );
        }
        assert!(Cli::try_parse_from(["simultafs", "change-password", "--bucket", "b"]).is_err());
        let arguments = [
            "simultafs",
            "header-restore",
            "--bucket",
            "b",
            "--input",
            "header",
            "--expected-id",
            slot,
        ];
        let error = Cli::try_parse_from(arguments).err().unwrap();
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        assert!(error.to_string().contains("--offline"));
        assert!(Cli::try_parse_from(arguments.into_iter().chain(["--offline"])).is_ok());
        assert!(
            Cli::try_parse_from([
                "simultafs",
                "inspect",
                "--bucket",
                "b",
                "--id-only",
                "--verify"
            ])
            .is_err()
        );
    }
}
