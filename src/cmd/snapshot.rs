use super::{
    args::{KeyArgs, connection, prepare_private_cache_dir},
    clone::{components, resolve},
    password_input,
};
use clap::{Args as ClapArgs, Subcommand};
use simultafs::volume::WriterPolicy;
use simultafs::{
    format::inode,
    storage::s3::ConnectionError,
    volume::{SnapshotOptions, SnapshotView, Volume},
};
use std::{io::Write, path::PathBuf};

#[derive(ClapArgs)]
pub(super) struct Args {
    #[command(flatten)]
    key: KeyArgs,
    #[command(subcommand)]
    command: Command,
}

#[derive(ClapArgs)]
struct Offline {
    /// Assert ALL clients, mappings, uploaders, GC and other administrators are stopped.
    #[arg(long, required = true)]
    offline: bool,
    /// Bound the entire volume inventory, including snapshots and orphan objects.
    #[arg(long, default_value_t = 100_000, value_parser = clap::value_parser!(u64).range(1..))]
    max_objects: u64,
}
impl Offline {
    fn options(&self) -> Result<SnapshotOptions, ConnectionError> {
        Ok(SnapshotOptions {
            offline: self.offline,
            max_objects: usize::try_from(self.max_objects)?,
        })
    }
}

#[derive(Subcommand)]
enum Command {
    /// Capture committed metadata and reuse immutable data packs.
    Create { name: String },
    /// List published snapshots.
    List,
    /// Remove a snapshot from the catalog; offline GC reclaims its objects later.
    Delete { snapshot: String },
    /// Restore a complete snapshot under a NEW directory in the live volume.
    Restore {
        snapshot: String,
        destination: String,
        #[command(flatten)]
        offline: Offline,
    },
    /// Replace the live volume with a saved snapshot in exclusive offline maintenance.
    Rollback {
        snapshot: String,
        #[command(flatten)]
        offline: Offline,
    },
    /// List one directory in a read-only snapshot; symlinks are not followed.
    Ls {
        snapshot: String,
        #[arg(default_value = "/")]
        path: String,
    },
    /// Write a regular snapshot file to stdout; symlinks are not followed.
    Cat {
        snapshot: String,
        path: String,
        #[arg(long)]
        cache_dir: PathBuf,
    },
}

async fn select(volume: &Volume, selector: &str) -> Result<[u8; 16], ConnectionError> {
    let snapshots = volume.list_snapshots().await?;
    if let Some(info) = snapshots.iter().find(|s| s.name == selector) {
        return Ok(info.id);
    }
    let id = *uuid::Uuid::parse_str(selector)
        .map_err(|_| "unknown snapshot name or UUID")?
        .as_bytes();
    snapshots
        .into_iter()
        .find(|s| s.id == id)
        .map(|s| s.id)
        .ok_or_else(|| "unknown snapshot UUID".into())
}

async fn snapshot_path(view: &SnapshotView, path: &str) -> Result<[u8; 16], ConnectionError> {
    let mut id = view.root();
    if path == "/" {
        return Ok(id);
    }
    let parts = components(path)?;
    for (index, part) in parts.iter().enumerate() {
        let entry = view
            .lookup(id, part)
            .await?
            .ok_or("snapshot path does not exist")?;
        if index + 1 < parts.len() && entry.kind != inode::DIRECTORY {
            return Err("snapshot path parent is not a directory".into());
        }
        id = entry.id;
    }
    Ok(id)
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    let password = password_input::read(
        args.key.password_file.as_deref(),
        "Volume password: ",
        false,
    )?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let volume = Volume::open(
            connection(args.key.s3)?,
            args.key.prefix,
            &password,
            args.key.slot.map(|s| *s.as_bytes()),
            WriterPolicy::default(),
        )
        .await?;
        match args.command {
            Command::Create { name } => {
                let info = volume
                    .create_snapshot(&name, SnapshotOptions::default())
                    .await?;
                println!(
                    "Created snapshot {} ({})",
                    info.name,
                    uuid::Uuid::from_bytes(info.id)
                );
            }
            Command::List => {
                for info in volume.list_snapshots().await? {
                    println!(
                        "{}\t{}\t{}",
                        uuid::Uuid::from_bytes(info.id),
                        info.created.seconds,
                        info.name
                    );
                }
            }
            Command::Delete { snapshot } => {
                let id = select(&volume, &snapshot).await?;
                volume
                    .delete_snapshot(id, SnapshotOptions::default())
                    .await?;
                println!("Deleted snapshot {snapshot}; run offline GC to reclaim unused objects");
            }
            Command::Restore {
                snapshot,
                destination,
                offline,
            } => {
                let parts = components(&destination)?;
                let (name, parents) = parts.split_last().ok_or("missing restore destination")?;
                let parent = resolve(&volume, parents).await?;
                let id = select(&volume, &snapshot).await?;
                volume
                    .restore_snapshot(id, parent, name, offline.options()?)
                    .await?;
                println!("Restored snapshot {snapshot} into {destination}");
            }
            Command::Rollback { snapshot, offline } => {
                let id = select(&volume, &snapshot).await?;
                volume.rollback_snapshot(id, offline.options()?).await?;
                println!("Rolled back the live volume to snapshot {snapshot}");
            }
            Command::Ls { snapshot, path } => {
                let view = volume
                    .open_snapshot(select(&volume, &snapshot).await?)
                    .await?;
                let id = snapshot_path(&view, &path).await?;
                for entry in view.list(id).await? {
                    println!("{}\t{}", entry.kind, entry.name);
                }
            }
            Command::Cat {
                snapshot,
                path,
                cache_dir,
            } => {
                let cache_dir = prepare_private_cache_dir(&cache_dir)?;
                let view = volume
                    .open_snapshot(select(&volume, &snapshot).await?)
                    .await?;
                let id = snapshot_path(&view, &path).await?;
                let mut file = view.file(view.load(id).await?, &cache_dir)?;
                let mut offset = 0;
                let stdout = std::io::stdout();
                let mut out = stdout.lock();
                while offset < file.size() {
                    let bytes = file
                        .read(offset, (file.size() - offset).min(64 * 1024) as usize)
                        .await?;
                    if bytes.is_empty() {
                        return Err("unexpected snapshot EOF".into());
                    }
                    out.write_all(&bytes)?;
                    offset += bytes.len() as u64;
                }
                out.flush()?;
            }
        }
        Ok::<_, ConnectionError>(())
    })
}
