use std::path::PathBuf;

use clap::Args as ClapArgs;
use simultafs::{
    storage::s3::ConnectionError,
    volume::{FsckOptions, Volume, WriterPolicy},
};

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
    /// Apply namespace and link-count repairs instead of running a read-only check.
    #[arg(long, requires = "offline")]
    repair: bool,
    /// Assert all clients, mappings, uploaders and GC are stopped until completion.
    #[arg(long)]
    offline: bool,
    /// Bound the inventory; fail before modifying anything if exceeded.
    #[arg(long, default_value_t = FsckOptions::default().max_objects as u64, value_parser = clap::value_parser!(u64).range(1..))]
    max_objects: u64,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    let Args {
        s3,
        prefix,
        slot,
        password_file,
        repair,
        offline,
        max_objects,
    } = args;
    let password = password_input::read(password_file.as_deref(), "Volume password: ", false)?;
    let max_objects = usize::try_from(max_objects)?;
    let report = tokio::runtime::Runtime::new()?.block_on(async {
        let volume = Volume::open(
            connection(s3)?,
            prefix,
            &password,
            slot.map(|id| *id.as_bytes()),
            WriterPolicy::default(),
        )
        .await?;
        volume
            .fsck(FsckOptions {
                offline,
                repair,
                max_objects,
            })
            .await
            .map_err(ConnectionError::from)
    })?;
    println!(
        "Mode: {}",
        if repair {
            "offline repair"
        } else {
            "read-only check (no repairs)"
        }
    );
    println!(
        "Scanned: {} listed objects, {} live inodes",
        report.listed_objects, report.checked_inodes
    );
    println!(
        "Issues found: {} (deleted-dir entries: {}, missing entries: {}, kind mismatches: {}, duplicate dir links: {}, nlink mismatches: {}, unrepairable: {})",
        report.issues_found(),
        report.deleted_dir_entries,
        report.missing_entries,
        report.kind_mismatch_entries,
        report.duplicate_dir_links,
        report.nlink_mismatches,
        report.unrepairable_issues.len(),
    );
    for issue in &report.unrepairable_issues {
        eprintln!("Unrepairable: {issue}");
    }
    if repair {
        println!(
            "Repaired: {} directories, {} file/symlink inodes",
            report.repaired_directories, report.repaired_inodes
        );
        if report.repaired_directories > 0 {
            println!("Run offline GC to reclaim any newly unreferenced objects.");
        }
        if !report.unrepairable_issues.is_empty() {
            return Err(format!(
                "fsck found {} unrepairable issue(s)",
                report.unrepairable_issues.len()
            )
            .into());
        }
    } else if !report.is_clean() {
        return Err(format!(
            "fsck found {} issue(s); stop all clients and re-run with --offline --repair",
            report.issues_found()
        )
        .into());
    }
    Ok(())
}
