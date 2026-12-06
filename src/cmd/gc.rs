use simultafs::volume::WriterPolicy;
use std::path::PathBuf;

use clap::Args as ClapArgs;
use simultafs::storage::s3::ConnectionError;

use super::{
    args::{S3Args, connection},
    password_input,
};

#[derive(ClapArgs)]
pub(super) struct Args {
    #[command(flatten)]
    s3: S3Args,
    #[arg(long, default_value = "simultafs/")]
    prefix: String,
    /// Keyslot UUID; required for volumes with multiple slots.
    #[arg(long)]
    slot: Option<uuid::Uuid>,
    #[arg(long, env = "SIMULTAFS_PASSWORD_FILE")]
    password_file: Option<PathBuf>,
    /// Delete unreachable objects instead of reporting only.
    #[arg(long, requires = "offline")]
    delete: bool,
    /// Assert all clients, mappings and upload workers are stopped until completion.
    #[arg(long)]
    offline: bool,
    /// Bound the inventory; fail before deletion if exceeded.
    #[arg(long, default_value_t = 100_000, value_parser = clap::value_parser!(u64).range(1..))]
    max_objects: u64,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    let Args {
        s3,
        prefix,
        slot,
        password_file,
        delete,
        offline: _offline,
        max_objects,
    } = args;
    let password = password_input::read(password_file.as_deref(), "Volume password: ", false)?;
    let max_objects = usize::try_from(max_objects)?;
    let report = tokio::runtime::Runtime::new()?.block_on(async {
        let volume = simultafs::volume::Volume::open(
            connection(s3)?,
            prefix,
            &password,
            slot.map(|id| *id.as_bytes()),
            WriterPolicy::default(),
        )
        .await?;
        volume
            .collect_garbage(simultafs::volume::GcOptions {
                delete,
                max_objects,
            })
            .await
            .map_err(ConnectionError::from)
    })?;
    println!(
        "Mode: {}",
        if delete {
            "offline sweep"
        } else {
            "report only (no deletes)"
        }
    );
    println!(
        "Listed: {} objects, {} bytes",
        report.listed_objects, report.listed_bytes
    );
    println!(
        "Reachable: {} inodes, {} objects, {} stored bytes",
        report.live_inodes, report.live_objects, report.live_bytes
    );
    println!(
        "Logical regular-file bytes (hard links counted once): {}",
        report.logical_file_bytes
    );
    println!(
        "Snapshots: {}, retained snapshot inodes: {}",
        report.snapshots, report.snapshot_inodes
    );
    println!(
        "Unreferenced: {} objects, {} bytes",
        report.unreferenced_objects, report.unreferenced_bytes
    );
    println!(
        "Ignored keys outside the reserved object-name pattern: {}",
        report.ignored_objects
    );
    println!(
        "Deleted: {} objects, {} listed bytes",
        report.deleted_objects, report.deleted_bytes
    );
    println!(
        "Retired physical namespace objects deleted: {}",
        report.namespace_versions_deleted
    );
    Ok(())
}
