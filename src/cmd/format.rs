use clap::Args as ClapArgs;
use simultafs::storage::s3::ConnectionError;
use simultafs::volume::GcPolicy;

use super::{
    args::{VolumeArgs, connection},
    password_input,
};

#[derive(ClapArgs)]
pub(super) struct Args {
    #[command(flatten)]
    pub(super) volume: VolumeArgs,
    /// Schedule online GC at this interval. Zero selects manual collection.
    #[arg(long, default_value_t = GcPolicy::DEFAULT.interval_seconds, value_parser = clap::value_parser!(u64).range(0..=u32::MAX as u64))]
    gc_interval_seconds: u64,
    /// Retain retired roots and packs for at least this many seconds.
    #[arg(long, default_value_t = GcPolicy::DEFAULT.retention_seconds)]
    gc_retention_seconds: u64,
    /// Bound the history, marks and deletion plan for each online sweep.
    #[arg(long, default_value_t = GcPolicy::DEFAULT.max_objects, value_parser = clap::value_parser!(u64).range(1..))]
    gc_max_objects: u64,
    /// Rotate allocation near this many reservation log objects.
    #[arg(long, default_value_t = GcPolicy::DEFAULT.target_objects, value_parser = clap::value_parser!(u64).range(1..))]
    gc_target_objects: u64,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    let gc_policy = GcPolicy {
        interval_seconds: args.gc_interval_seconds,
        retention_seconds: args.gc_retention_seconds,
        max_objects: args.gc_max_objects,
        target_objects: args.gc_target_objects,
    };
    let args = args.volume;
    let writer = args.writer_policy();
    writer.validate_sizes()?;
    let runtime = tokio::runtime::Runtime::new()?;
    let password =
        password_input::read(args.password_file.as_deref(), "New volume password: ", true)?;
    let c = connection(args.s3)?;
    runtime.block_on(async {
        if args.create_bucket {
            c.create_bucket().await?;
        }
        simultafs::volume::Volume::format_with_metadata_and_gc_policy(
            c,
            args.prefix,
            &password,
            writer,
            // POSIX effective IDs; no remote identity mapping.
            simultafs::format::metadata::Metadata::new(
                unsafe { libc::geteuid() },
                unsafe { libc::getegid() },
                0o755,
            ),
            gc_policy,
        )
        .await?;
        Ok::<_, ConnectionError>(())
    })?;
    println!("Encrypted S3 volume initialized");
    Ok(())
}
