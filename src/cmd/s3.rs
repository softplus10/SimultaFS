mod capabilities;

use std::time::Duration;

use clap::Subcommand;
use simultafs::storage::s3::{Connection, ConnectionError};

use super::args::{S3Args, connection};

#[derive(Subcommand)]
pub(super) enum Command {
    /// Verify bucket access using a signed HeadBucket request.
    Check(S3Args),
    /// Test backend semantics by writing and deleting a temporary object.
    Capabilities {
        #[command(flatten)]
        s3: S3Args,
        /// Optional parent prefix for the temporary object, ending in /.
        #[arg(long, default_value = "")]
        prefix: String,
    },
    /// Scan current object sizes without downloading inode or data bodies.
    Usage {
        #[command(flatten)]
        s3: S3Args,
        #[arg(long, default_value = "simultafs/")]
        prefix: String,
        #[arg(long, default_value_t = 1_000_000)]
        max_objects: usize,
    },
}

pub(super) fn run(command: Command) -> Result<(), ConnectionError> {
    match command {
        Command::Check(args) => tokio::runtime::Runtime::new()?.block_on(check_s3(args)),
        Command::Capabilities { s3, prefix } => {
            tokio::runtime::Runtime::new()?.block_on(capabilities::check(&connection(s3)?, &prefix))
        }
        Command::Usage {
            s3,
            prefix,
            max_objects,
        } => {
            let usage = tokio::runtime::Runtime::new()?.block_on(scan_usage(
                &connection(s3)?,
                &prefix,
                max_objects,
            ))?;
            println!(
                "Current listed objects: {}\nCurrent listed bytes: {}\nScanned at Unix seconds: {}\nNo fixed capacity or quota is inferred; this is a scan estimate.",
                usage.objects, usage.bytes, usage.scanned_at
            );
            Ok(())
        }
    }
}

async fn check_s3(args: S3Args) -> Result<(), ConnectionError> {
    let timeout_seconds = args.options.timeout_seconds;
    let timeout = Duration::from_secs(timeout_seconds);
    let bucket = args.bucket.clone();
    tokio::time::timeout(timeout, async {
        let connection = connection(args)?;
        connection.check_bucket().await
    })
    .await
    .map_err(|_| {
        format!(
            "S3 connection check timed out after {} seconds",
            timeout_seconds
        )
    })??;
    println!("S3 bucket access verified: {bucket}");
    Ok(())
}

/// Read-only scan used only by this CLI; each invocation lists current objects.
struct Usage {
    objects: usize,
    bytes: u128,
    scanned_at: u64,
}

async fn scan_usage(
    connection: &Connection,
    prefix: &str,
    max_objects: usize,
) -> Result<Usage, ConnectionError> {
    if prefix.is_empty() || !prefix.ends_with('/') || max_objects == 0 {
        return Err(
            "usage requires a volume prefix ending in / and a positive object limit".into(),
        );
    }
    let mut token = None;
    let mut tokens = std::collections::BTreeSet::new();
    let mut objects = 0usize;
    let mut bytes = 0u128;
    loop {
        let page = connection.list_page(prefix, token.as_deref()).await?;
        for object in page.objects {
            objects = objects
                .checked_add(1)
                .ok_or("usage object count overflow")?;
            if objects > max_objects {
                return Err("usage inventory exceeds object limit".into());
            }
            bytes = bytes
                .checked_add(u128::from(object.size))
                .ok_or("usage byte count overflow")?;
        }
        match page.next {
            Some(next) => {
                if !tokens.insert(next.clone()) {
                    return Err("usage pagination repeated a token".into());
                }
                token = Some(next)
            }
            None => break,
        }
    }
    let usage = Usage {
        objects,
        bytes,
        scanned_at: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_secs(),
    };
    Ok(usage)
}
