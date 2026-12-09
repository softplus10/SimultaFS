use std::{path::PathBuf, sync::Arc, time::Duration};

use clap::Args as ClapArgs;
use fuser::{Config, MountOption};
use simultafs::storage::s3::ConnectionError;

use super::{
    args::{VolumeArgs, connection, prepare_private_cache_dir},
    password_input,
};
use crate::handlers;

#[derive(ClapArgs)]
pub(super) struct Args {
    mountpoint: PathBuf,
    /// Display capacity in GiB; never enforces a remote quota (default: 1 PiB).
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    capacity_gib: Option<u64>,
    /// Keyslot UUID; required for volumes with multiple slots.
    #[arg(long)]
    slot: Option<uuid::Uuid>,
    #[command(flatten)]
    volume: VolumeArgs,
    /// Private local directory for anonymous plaintext staging files.
    #[arg(long)]
    cache_dir: PathBuf,
    /// Private encrypted persistent small-file writeback queue; recovered before mounting.
    #[arg(long)]
    writeback_cache_dir: Option<PathBuf>,
    /// Maximum encrypted pending bytes; pending writes are never evicted.
    #[arg(long,default_value_t=1024,value_parser=clap::value_parser!(u64).range(1..))]
    writeback_cache_mib: u64,
    #[arg(long, default_value_t = 8)]
    threads: usize,
    /// Poll metadata for open snapshots without changing their content.
    #[arg(long,default_value_t=5,value_parser=clap::value_parser!(u64).range(1..))]
    inode_poll_seconds: u64,
    /// Cache ordinary metadata reads for this many seconds; 0 validates every read.
    #[arg(long, default_value_t=20, value_parser=clap::value_parser!(u64).range(0..=300))]
    metadata_cache_seconds: u64,
    #[command(flatten)]
    access: super::mount_session::Access,
    /// Force exit after this many shutdown seconds; may discard uncommitted data.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..=86_400))]
    shutdown_timeout: Option<u64>,
    #[arg(long, default_value_t = 512)]
    memory_mib: u64,
    #[arg(long, default_value_t = 4096)]
    spool_mib: u64,
    #[arg(long, default_value_t = 64)]
    s3_requests: usize,
    #[arg(long, default_value_t = 65_536)]
    max_cached_inodes: usize,
    /// Coalesce background closes/attributes; fsync bypasses this delay.
    #[arg(long, default_value_t = 2000, value_parser = clap::value_parser!(u64).range(0..=5000))]
    writeback_delay_ms: u64,
    /// Maximum small-file publications in one namespace commit.
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u32).range(1..=64))]
    writeback_batch_files: u32,
    /// Run elected online GC every N seconds; 0 disables automatic collection.
    #[arg(long, default_value_t = 300)]
    gc_interval_seconds: u64,
    /// Retain committed retired roots and packs for at least N seconds.
    #[arg(long, default_value_t = 86400)]
    gc_retention_seconds: u64,
    /// Bound GC history, metadata marks and each deletion plan.
    #[arg(long, default_value_t = 100_000, value_parser = clap::value_parser!(u64).range(1..))]
    gc_max_objects: u64,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    let Args {
        mountpoint,
        capacity_gib,
        slot,
        volume: args,
        cache_dir,
        writeback_cache_dir,
        writeback_cache_mib,
        threads,
        inode_poll_seconds,
        metadata_cache_seconds,
        access,
        shutdown_timeout,
        memory_mib,
        spool_mib,
        s3_requests,
        max_cached_inodes,
        writeback_delay_ms,
        writeback_batch_files,
        gc_interval_seconds,
        gc_retention_seconds,
        gc_max_objects,
    } = args;
    let gc_max_objects = usize::try_from(gc_max_objects)?;
    let writer = args.writer_policy();
    writer.validate_sizes()?;
    if threads == 0 || threads > 64 {
        return Err("threads must be 1..64".into());
    }
    if args.create_bucket {
        return Err("--create-bucket is only valid with format".into());
    }
    let capacity_bytes = capacity_gib
        .map(|gib| gib.checked_mul(1 << 30).ok_or("capacity overflow"))
        .transpose()?;
    let mountpoint = mountpoint.canonicalize()?;
    if !mountpoint.is_dir() || std::fs::read_dir(&mountpoint)?.next().is_some() {
        return Err("mountpoint must be an existing empty directory".into());
    }
    let cache = prepare_private_cache_dir(&cache_dir)?;
    if cache.starts_with(&mountpoint) {
        return Err("cache directory must be outside mountpoint".into());
    }
    let runtime = tokio::runtime::Runtime::new()?;
    let destination = format!(
        "{:?}",
        (
            &args.s3.endpoint_url,
            &args.s3.bucket,
            &args.s3.region,
            args.s3.force_path_style
        )
    );
    let persistent = writeback_cache_dir
        .map(|dir| simultafs::volume::persistent_writeback::prepare_directory(&dir))
        .transpose()?;
    if let Some(dir) = &persistent
        && (dir.starts_with(&mountpoint) || dir == &cache)
    {
        return Err(
            "writeback cache must be outside the mount and separate from plaintext staging".into(),
        );
    }
    let volume = runtime.block_on(simultafs::volume::Volume::open(
        connection(args.s3)?.with_request_limit(s3_requests)?,
        args.prefix,
        &password_input::read(args.password_file.as_deref(), "Volume password: ", false)?,
        slot.map(|id| *id.as_bytes()),
        writer,
    ))?;
    volume
        .resources
        .configure(simultafs::volume::resources::Limits {
            memory_bytes: memory_mib
                .checked_mul(1024 * 1024)
                .ok_or("memory limit overflow")?,
            spool_bytes: spool_mib
                .checked_mul(1024 * 1024)
                .ok_or("spool limit overflow")?,
        })?;
    volume.set_metadata_cache_ttl(Duration::from_secs(metadata_cache_seconds))?;
    if let Some(directory) = persistent {
        let pending = volume.enable_persistent_writeback(
            simultafs::volume::persistent_writeback::Options {
                directory,
                destination,
                max_bytes: writeback_cache_mib
                    .checked_mul(1024 * 1024)
                    .ok_or("writeback cache limit overflow")?,
            },
        )?;
        if pending > 0 {
            log::info!("found {pending} encrypted pending files");
        }
    }
    let volume = if volume.persistent_writeback_enabled() {
        runtime.block_on(volume.with_local_namespace())?
    } else {
        volume
    };
    let shutdown = Arc::new(crate::shutdown::Shutdown::new(
        shutdown_timeout.map(Duration::from_secs),
    ));
    let _gc = if gc_interval_seconds == 0 {
        None
    } else {
        Some(runtime.block_on(async {
            volume.start_background_gc(simultafs::volume::BackgroundGcOptions {
                interval: Duration::from_secs(gc_interval_seconds),
                retention: Duration::from_secs(gc_retention_seconds),
                max_objects: gc_max_objects,
            })
        })?)
    };
    let mut filesystem = handlers::S3Filesystem::new(
        volume,
        runtime,
        cache,
        Duration::from_secs(inode_poll_seconds),
        shutdown.clone(),
    )?;
    filesystem.writeback_status().set_batch_policy(
        Duration::from_millis(writeback_delay_ms),
        writeback_batch_files as usize,
    )?;
    if let Some(bytes) = capacity_bytes {
        filesystem.set_capacity_bytes(bytes);
    }
    filesystem.set_node_limit(max_cached_inodes)?;
    let mut config = Config::default();
    config.n_threads = Some(threads);
    config.mount_options = vec![
        MountOption::FSName("simultafs-s3".into()),
        MountOption::Subtype("simultafs".into()),
        MountOption::RW,
        MountOption::NoAtime,
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
    ];
    access.apply(&mut config);
    let writeback = filesystem.writeback_status();
    let session_result = super::mount_session::mount(filesystem, &mountpoint, &config, &shutdown);
    let writeback_result = writeback.shutdown_result();
    // Inspect both outcomes; a session error must not hide the storage error.
    if let Err(error) = &session_result {
        log::error!("FUSE session failed: {error}");
    }
    writeback_result?;
    session_result?;
    Ok(())
}
