use clap::Args as ClapArgs;
use simultafs::{
    storage::s3::ConnectionError,
    volume::{ScrubOptions, Volume, WriterPolicy},
};

use super::{
    args::{KeyArgs, connection},
    password_input,
};

#[derive(ClapArgs)]
pub(super) struct Args {
    #[command(flatten)]
    key: KeyArgs,
    /// Bound the inventory for each tree.
    #[arg(long, default_value_t = ScrubOptions::default().max_objects as u64, value_parser = clap::value_parser!(u64).range(1..))]
    max_objects: u64,
    /// Bound the number of distinct data records across all checked trees.
    #[arg(long, default_value_t = ScrubOptions::default().max_records as u64, value_parser = clap::value_parser!(u64).range(1..))]
    max_records: u64,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    let options = ScrubOptions {
        max_objects: usize::try_from(args.max_objects)?,
        max_records: usize::try_from(args.max_records)?,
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
        match volume.scrub(options).await {
            Err(simultafs::volume::Error::Conflict) => {
                Err("volume changed during scrub; retry on a quiet volume".into())
            }
            result => result.map_err(ConnectionError::from),
        }
    })?;
    println!(
        "Checked {} live inodes and {} inodes across {} snapshots",
        report.live_inodes, report.snapshot_inodes, report.snapshots,
    );
    println!(
        "Authenticated {} records in {} packs ({} plaintext bytes)",
        report.checked_records, report.checked_packs, report.checked_bytes,
    );
    Ok(())
}
