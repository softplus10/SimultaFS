use clap::Args as ClapArgs;
use simultafs::{
    storage::s3::ConnectionError,
    volume::{CompactOptions, Volume, WriterPolicy},
};

use super::{
    args::{KeyArgs, connection},
    password_input,
};

#[derive(ClapArgs)]
pub(super) struct Args {
    #[command(flatten)]
    key: KeyArgs,
    /// Assert all mounts, snapshot readers, uploaders and other administrators are stopped.
    #[arg(long, required = true)]
    offline: bool,
    /// Bound the inventory for each tree.
    #[arg(long, default_value_t = CompactOptions::default().max_objects as u64, value_parser = clap::value_parser!(u64).range(1..))]
    max_objects: u64,
    /// Maximum pack replacements in this run.
    #[arg(long, default_value_t = CompactOptions::default().max_packs as u64, value_parser = clap::value_parser!(u64).range(1..))]
    max_packs: u64,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    let options = CompactOptions {
        offline: args.offline,
        max_objects: usize::try_from(args.max_objects)?,
        max_packs: usize::try_from(args.max_packs)?,
    };
    let key = args.key;
    let password = password_input::read(key.password_file.as_deref(), "Volume password: ", false)?;
    let report = tokio::runtime::Runtime::new()?.block_on(async {
        let volume = Volume::open(
            connection(key.s3)?,
            key.prefix,
            &password,
            key.slot.map(|id| *id.as_bytes()),
            WriterPolicy::default(),
        )
        .await?;
        volume.compact_packs(options).await
    })?;
    println!(
        "Repacked {} packs ({} fewer stored bytes once GC reclaims the retired packs)",
        report.compacted_packs, report.bytes_saved_after_gc,
    );
    println!(
        "Skipped {} snapshot-protected, {} shared or non-owner, {} without a smaller valid replacement",
        report.snapshot_packs, report.shared_packs, report.unreduced_packs,
    );
    Ok(())
}
