use simultafs::{
    format::gc::Deferral,
    volume::{GcStatus, WriterPolicy},
};
use std::path::PathBuf;

use clap::Args as ClapArgs;
use simultafs::storage::s3::ConnectionError;

use super::{
    args::{S3Args, connection},
    password_input,
};

#[derive(ClapArgs)]
#[command(group(clap::ArgGroup::new("gc_mode").args(["online", "offline", "orphans"])))]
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
    /// Inspect expired upload reservations and collect abandoned objects online.
    #[arg(long)]
    orphans: bool,
    /// Bound the offline inventory. Online collection uses the encrypted volume policy.
    #[arg(long, conflicts_with_all = ["online", "orphans"], value_parser = clap::value_parser!(u64).range(1..))]
    max_objects: Option<u64>,
    /// Soft limit on expired generations per online batch.
    #[arg(long, requires = "online", conflicts_with_all = ["offline", "orphans"], value_parser = clap::value_parser!(u64).range(1..))]
    batch_generations: Option<u64>,
    /// Maximum deletion keys acknowledged per online batch.
    #[arg(long, requires = "online", conflicts_with_all = ["offline", "orphans"], value_parser = clap::value_parser!(u64).range(1..))]
    batch_deletes: Option<u64>,
    /// Soft elapsed time at safe online checkpoints, in seconds.
    #[arg(long, requires = "online", conflicts_with_all = ["offline", "orphans"], value_parser = clap::value_parser!(u64).range(1..))]
    batch_seconds: Option<u64>,
    /// Run online deletion batches until complete, retrying transient contention.
    #[arg(long, requires_all = ["online", "delete"], conflicts_with_all = ["offline", "orphans"])]
    until_complete: bool,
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
        orphans,
        max_objects,
        batch_generations,
        batch_deletes,
        batch_seconds,
        until_complete,
    } = args;
    if delete && !offline && !online && !orphans {
        return Err("--delete requires --online, --orphans or --offline".into());
    }
    let password = password_input::read(password_file.as_deref(), "Volume password: ", false)?;
    let runtime = tokio::runtime::Runtime::new()?;
    let volume = runtime.block_on(simultafs::volume::Volume::open(
        connection(s3)?,
        prefix,
        &password,
        slot.map(|id| *id.as_bytes()),
        WriterPolicy::default(),
    ))?;
    if orphans {
        let report = runtime.block_on(volume.collect_orphans(delete))?;
        println!(
            "Mode: orphan {}",
            if delete { "collection" } else { "report only" },
        );
        println!(
            "Reservations: {} logs, {} in closed epochs",
            report.logs, report.expired_logs
        );
        if let Some(epoch) = report.epoch {
            println!("Selected reservation epoch {epoch}");
        }
        if report.more_epochs {
            println!("Additional closed epochs remain for subsequent batches.");
        }
        if let Some(min) = report.budget_min_members {
            eprintln!(
                "Reservation inventory needs at least {min} members. No objects or logs were deleted."
            );
        }
        for entry in &report.deferred_epochs {
            let epoch = entry.epoch;
            match entry.reason {
                Deferral::Mismatch { failures, retry_at } => eprintln!(
                    "Epoch {epoch} deferred for mismatch ({failures} failures). Retry after Unix time {retry_at}."
                ),
                Deferral::BudgetExceeded { min_members } => eprintln!(
                    "Epoch {epoch} deferred until the member budget is at least {min_members}."
                ),
            }
        }
        if report.deferred_index_full {
            eprintln!("Deferral index full. Additional logs remain discoverable by listing.");
        }
        if report.mismatched > 0 {
            eprintln!(
                "Skipped {} mismatched reservation members and retained their logs.",
                report.mismatched
            );
        }
        if report.deferred {
            println!("Sweep deferred due to concurrent GC activity.");
            return Ok(());
        }
        println!(
            "Members: {} tracked by RC, {} marked GC objects, {} absent",
            report.adopted, report.marked, report.absent
        );
        println!(
            "Candidates: {} objects, {} logs",
            report.candidate_objects, report.candidate_logs
        );
        println!(
            "Deleted: {} objects, {} logs",
            report.deleted_objects, report.deleted_logs
        );
        return Ok(());
    }
    if online {
        let mut batch = simultafs::volume::GcBatch::default();
        if let Some(n) = batch_generations {
            batch.generations = usize::try_from(n)?;
        }
        if let Some(n) = batch_deletes {
            batch.deletions = usize::try_from(n)?;
        }
        if let Some(n) = batch_seconds {
            batch.duration = std::time::Duration::from_secs(n);
        }
        let mut deferrals = 0;
        loop {
            let report = runtime.block_on(volume.collect_garbage_online_batch(delete, batch))?;
            println!("Batch status: {:?}", report.status);
            let retention_seconds = volume.gc_policy().retention_seconds;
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
            if !until_complete || report.status == GcStatus::Complete {
                return Ok(());
            }
            if report.status == GcStatus::Deferred {
                if deferrals >= 8 {
                    return Err("online GC still contended after eight retries".into());
                }
                if let Some(delay) = report.status.retry_delay(deferrals) {
                    std::thread::sleep(delay);
                }
                deferrals += 1;
            } else {
                deferrals = 0;
            }
        }
    }
    let max_objects = max_objects
        .map(usize::try_from)
        .transpose()?
        .unwrap_or_else(|| simultafs::volume::GcOptions::default().max_objects);
    let report = runtime.block_on(volume.collect_garbage(simultafs::volume::GcOptions {
        delete,
        max_objects,
    }))?;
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

#[cfg(test)]
mod tests {
    use clap::Parser;

    #[test]
    fn until_complete_requires_mutating_online_collection() {
        let args = ["simultafs", "gc", "--bucket", "b", "--until-complete"];
        for flags in [
            vec!["--online"],
            vec!["--offline", "--delete"],
            vec!["--orphans", "--delete"],
        ] {
            assert!(crate::cmd::Cli::try_parse_from(args.into_iter().chain(flags)).is_err());
        }
        assert!(
            crate::cmd::Cli::try_parse_from(args.into_iter().chain(["--online", "--delete"]))
                .is_ok()
        );
    }

    #[test]
    fn batch_options_require_online_mode_and_positive_values() {
        for flag in ["--batch-generations", "--batch-deletes", "--batch-seconds"] {
            let args = ["simultafs", "gc", "--bucket", "b", flag];
            assert!(
                crate::cmd::Cli::try_parse_from(args.into_iter().chain(["1", "--online"])).is_ok()
            );
            assert!(
                crate::cmd::Cli::try_parse_from(args.into_iter().chain(["0", "--online"])).is_err()
            );
            assert!(
                crate::cmd::Cli::try_parse_from(args.into_iter().chain(["1", "--offline"]))
                    .is_err()
            );
        }
    }

    #[test]
    fn orphan_gc_is_an_independent_online_mode() {
        let args = ["simultafs", "gc", "--bucket", "b", "--orphans"];
        assert!(crate::cmd::Cli::try_parse_from(args).is_ok());
        assert!(crate::cmd::Cli::try_parse_from(args.into_iter().chain(["--delete"])).is_ok());
        for flags in [
            vec!["--online"],
            vec!["--offline"],
            vec!["--max-objects", "10"],
        ] {
            assert!(crate::cmd::Cli::try_parse_from(args.into_iter().chain(flags)).is_err());
        }
    }
}
