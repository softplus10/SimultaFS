use std::{
    fs::DirBuilder,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    time::Duration,
};

use clap::Args;
use simultafs::storage::s3::{Connection, ConnectionConfig, ConnectionError};

#[derive(Args)]
pub(super) struct S3Args {
    #[arg(long, env = "S3_BUCKET")]
    pub(super) bucket: String,
    #[command(flatten)]
    pub(super) options: S3Options,
}

#[derive(Args)]
pub(super) struct S3Options {
    /// Signing region; use auto for Cloudflare R2.
    #[arg(long, env = "S3_REGION", default_value = "us-east-1")]
    pub(super) region: String,
    /// S3-compatible base URL; omitted for the standard AWS S3 regional endpoint.
    #[arg(long, env = "S3_ENDPOINT_URL")]
    pub(super) endpoint_url: Option<String>,
    /// Address buckets as endpoint/bucket instead of bucket.endpoint.
    #[arg(long, env = "S3_FORCE_PATH_STYLE", default_value_t = false)]
    pub(super) force_path_style: bool,
    /// Per-S3-operation deadline, including SDK retries (not the whole transfer).
    #[arg(long, default_value_t = 120, value_parser = clap::value_parser!(u64).range(1..))]
    pub(super) timeout_seconds: u64,
}

#[derive(Args)]
pub(super) struct VolumeArgs {
    #[command(flatten)]
    pub(super) s3: S3Args,
    #[arg(long, default_value = "simultafs/")]
    pub(super) prefix: String,
    /// Password file; omit for hidden terminal input. A trailing LF/CRLF is removed.
    #[arg(long, env = "SIMULTAFS_PASSWORD_FILE")]
    pub(super) password_file: Option<PathBuf>,
    /// Plaintext bytes per independently authenticated/readable data record.
    #[arg(long, default_value_t = simultafs::volume::DEFAULT_CHUNK_SIZE)]
    pub(super) chunk_size: usize,
    /// Plaintext target per S3 data pack, between chunk-size and 64 MiB.
    #[arg(long, default_value_t = simultafs::volume::DEFAULT_PACK_SIZE)]
    pub(super) pack_size: usize,
    #[arg(long, default_value_t = simultafs::volume::WriterPolicy::default().parallelism)]
    pub(super) parallelism: usize,
    /// Test/development setup only: explicitly create a missing bucket at format.
    #[arg(long)]
    pub(super) create_bucket: bool,
}
impl VolumeArgs {
    pub(super) fn writer_policy(&self) -> simultafs::volume::WriterPolicy {
        simultafs::volume::WriterPolicy {
            chunk_size: self.chunk_size,
            pack_size: self.pack_size,
            parallelism: self.parallelism,
        }
    }
}

pub(super) fn connection(args: S3Args) -> Result<Connection, ConnectionError> {
    Connection::new(ConnectionConfig {
        bucket: args.bucket,
        region: args.options.region,
        endpoint_url: args.options.endpoint_url,
        force_path_style: args.options.force_path_style,
        timeout: Duration::from_secs(args.options.timeout_seconds),
    })
}

/// Authentication shared by key administration commands.
#[derive(Args)]
pub(super) struct KeyArgs {
    #[command(flatten)]
    pub(super) s3: S3Args,
    #[arg(long, default_value = "simultafs/")]
    pub(super) prefix: String,
    #[arg(long, env = "SIMULTAFS_PASSWORD_FILE")]
    pub(super) password_file: Option<PathBuf>,
    /// Keyslot UUID. Required when the header has more than one slot.
    #[arg(long)]
    pub(super) slot: Option<uuid::Uuid>,
}

/// Ensure a local plaintext staging directory exists as a non-symlink directory
/// owned by the current effective user with no group/other permissions.
/// Never modifies permissions of an existing directory.
pub(super) fn prepare_private_cache_dir(path: &Path) -> Result<PathBuf, ConnectionError> {
    if let Err(error) = std::fs::symlink_metadata(path) {
        if error.kind() == std::io::ErrorKind::NotFound {
            DirBuilder::new().recursive(true).mode(0o700).create(path)?;
        } else {
            return Err(error.into());
        }
    }
    let euid = unsafe { libc::geteuid() };
    let validate = |meta: &std::fs::Metadata| -> Result<(), ConnectionError> {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err("cache directory must be a real directory, not a symlink or file".into());
        }
        if meta.uid() != euid {
            return Err("cache directory must be owned by the current user".into());
        }
        // Only group/other access matters; setgid (inherited from a setgid
        // parent on Linux) and sticky bits do not expose the contents.
        let mode = meta.mode() & 0o7777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "cache directory must not be accessible by group or others (found {mode:04o}); run `chmod 700` on it or pass a dedicated private directory"
            )
            .into());
        }
        Ok(())
    };
    validate(&std::fs::symlink_metadata(path)?)?;
    let canonical = path.canonicalize()?;
    validate(&std::fs::symlink_metadata(&canonical)?)?;
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs::Permissions, os::unix::fs::PermissionsExt};

    fn unique_temp(label: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "simultafs-cache-test-{label}-{}-{nanos}",
            std::process::id()
        ))
    }

    #[test]
    fn prepare_private_cache_dir_creates_0700_and_rejects_permissive_without_chmod() {
        let base = unique_temp("create");
        let nested = base.join("nested");
        let prepared = prepare_private_cache_dir(&nested).unwrap();
        assert_eq!(
            std::fs::symlink_metadata(&prepared).unwrap().mode() & 0o7777,
            0o700
        );

        // Existing 0700 directory owned by current user is accepted.
        assert_eq!(prepare_private_cache_dir(&prepared).unwrap(), prepared);

        // Existing permissive directory is rejected and its permissions are NOT altered.
        std::fs::set_permissions(&prepared, Permissions::from_mode(0o755)).unwrap();
        assert!(prepare_private_cache_dir(&prepared).is_err());
        assert_eq!(
            std::fs::symlink_metadata(&prepared).unwrap().mode() & 0o7777,
            0o755
        );

        // Group-only access is also rejected unchanged.
        std::fs::set_permissions(&prepared, Permissions::from_mode(0o750)).unwrap();
        assert!(prepare_private_cache_dir(&prepared).is_err());
        assert_eq!(
            std::fs::symlink_metadata(&prepared).unwrap().mode() & 0o7777,
            0o750
        );

        // Setgid (inherited under a setgid parent) and sticky bits grant no
        // group/other access, so they are accepted and left unchanged.
        for special in [0o2700, 0o1700] {
            std::fs::set_permissions(&prepared, Permissions::from_mode(special)).unwrap();
            assert_eq!(prepare_private_cache_dir(&prepared).unwrap(), prepared);
            assert_eq!(
                std::fs::symlink_metadata(&prepared).unwrap().mode() & 0o7777,
                special
            );
        }

        // Regular file is rejected.
        let file = base.join("regular");
        std::fs::write(&file, b"x").unwrap();
        assert!(prepare_private_cache_dir(&file).is_err());

        // Symlink to a 0700 directory is rejected.
        std::fs::set_permissions(&prepared, Permissions::from_mode(0o700)).unwrap();
        let link = base.join("link");
        std::os::unix::fs::symlink(&prepared, &link).unwrap();
        assert!(prepare_private_cache_dir(&link).is_err());

        std::fs::remove_dir_all(&base).unwrap();
    }
}
