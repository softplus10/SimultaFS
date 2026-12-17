use super::{
    args::{S3Args, S3Options, connection},
    password_input,
};
use crate::writeback_control;
use clap::{Args as ClapArgs, Subcommand};
use simultafs::{
    format::header::{Header, MAX_SIZE},
    storage::s3::ConnectionError,
    volume::{HeaderSession, recover_writeback},
};
use std::{fs::File, io::Read, path::PathBuf};
use uuid::Uuid;

#[derive(Subcommand)]
pub(super) enum Command {
    /// Show conflicts retained by a running mount.
    List {
        /// Directory passed to mount --writeback-dir.
        #[arg(long)]
        writeback_dir: PathBuf,
    },
    /// Save a retained local version in the mount's private directory.
    Export {
        #[arg(long)]
        writeback_dir: PathBuf,
        /// Inode UUID from writeback list.
        inode: Uuid,
    },
    /// Decrypt a complete export into a new private local file.
    Recover(Recover),
}

#[derive(ClapArgs)]
pub(super) struct Recover {
    /// Encrypted .smtwb file.
    #[arg(long)]
    input: PathBuf,
    /// New plaintext file. Existing paths are never overwritten.
    #[arg(long)]
    output: PathBuf,
    /// Use a trusted header backup offline, skipping all S3 access.
    #[arg(long)]
    header: Option<PathBuf>,
    /// Fetch the header from this bucket unless --header is given.
    #[arg(long, env = "S3_BUCKET", required_unless_present = "header")]
    bucket: Option<String>,
    #[command(flatten)]
    options: S3Options,
    #[arg(long, default_value = "simultafs/")]
    prefix: String,
    #[arg(long, env = "SIMULTAFS_PASSWORD_FILE")]
    password_file: Option<PathBuf>,
    /// Keyslot UUID. Required when the header has multiple slots.
    #[arg(long)]
    slot: Option<Uuid>,
}

pub(super) fn run(command: Command) -> Result<(), ConnectionError> {
    match command {
        Command::List { writeback_dir } => {
            print!("{}", writeback_control::request(&writeback_dir, None)?)
        }
        Command::Export {
            writeback_dir,
            inode,
        } => print!(
            "{}",
            writeback_control::request(&writeback_dir, Some(inode))?
        ),
        Command::Recover(args) => {
            let header = if let Some(path) = args.header {
                let mut bytes = Vec::new();
                File::open(path)?
                    .take(MAX_SIZE as u64 + 1)
                    .read_to_end(&mut bytes)?;
                Header::decode(&bytes)?
            } else {
                let s3 = S3Args {
                    bucket: args.bucket.ok_or("missing --bucket or --header")?,
                    options: args.options,
                };
                tokio::runtime::Runtime::new()?
                    .block_on(HeaderSession::open(connection(s3)?, &args.prefix))?
                    .header()
                    .clone()
            };
            let password =
                password_input::read(args.password_file.as_deref(), "Volume password: ", false)?;
            let info = recover_writeback(
                &header,
                args.slot.map(Uuid::into_bytes),
                &password,
                &args.input,
                &args.output,
            )?;
            println!(
                "Recovered {} bytes from inode {} (base generation {}) to {}",
                info.size,
                Uuid::from_bytes(info.inode),
                info.base_generation,
                args.output.display()
            );
        }
    }
    Ok(())
}
