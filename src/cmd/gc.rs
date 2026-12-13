use simultafs::volume::WriterPolicy;
use std::path::PathBuf;

use clap::Args as ClapArgs;
use simultafs::storage::s3::ConnectionError;

use super::{
    args::{S3Args, connection},
    password_input,
};

#[derive(ClapArgs)]
#[command(group(clap::ArgGroup::new("gc_mode").args(["online", "offline"])))]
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
    #[arg(long, requires = "gc_mode")]
    delete: bool,
    /// Assert all clients, mappings and upload workers are stopped until completion.
    #[arg(long)]
    offline: bool,
    /// Collect committed retirements while mounts and writers remain online.
    #[arg(long, conflicts_with = "offline")]
    online: bool,
    /// Bound the offline inventory. Online collection uses the encrypted volume policy.
    #[arg(long, conflicts_with = "online", value_parser = clap::value_parser!(u64).range(1..))]
    max_objects: Option<u64>,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    let Args {
        s3,
        prefix,
        slot,
        password_file,
        delete,
        offline,
        online,
        max_objects,
    } = args;
    if delete && !offline && !online {
        return Err("--delete requires --online or --offline".into());
    }
    let password = password_input::read(password_file.as_deref(), "Volume password: ", false)?;
    if online {
        let (report, retention_seconds) = tokio::runtime::Runtime::new()?.block_on(async {
            let volume = simultafs::volume::Volume::open(
                connection(s3)?,
                prefix,
                &password,
                slot.map(|id| *id.as_bytes()),
                WriterPolicy::default(),
            )
            .await?;
            let report = volume.collect_garbage_online(delete).await?;
            Ok::<_, ConnectionError>((report, volume.gc_policy().retention_seconds))
        })?;
        println!(
            "Mode: online {} (retention {} seconds)",
            if delete { "collection" } else { "report only" },
            retention_seconds
        );
        println!(
            "History: {} records, {} retained roots, {} expired roots",
            report.history_records, report.retained_roots, report.expired_roots
        );
        println!(
            "Candidates: {} metadata objects, {} packs; {} snapshot-protected packs",
            report.candidate_metadata, report.candidate_packs, report.snapshot_protected_packs
        );
        println!("Pruned unlinked inodes: {}", report.unlinked_inodes_pruned);
        println!(
            "Deleted: {} objects; resumed: {}",
            report.deleted_objects, report.resumed_deletions
        );
        return Ok(());
    }
    let max_objects = usize::try_from(max_objects.unwrap_or(100_000))?;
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
