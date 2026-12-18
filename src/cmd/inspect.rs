use super::{
    args::{KeyArgs, connection},
    password_input,
};
use clap::Args as ClapArgs;
use simultafs::{
    crypto::kdf::argon2id, format::header, storage::s3::ConnectionError, volume::HeaderSession,
};

#[derive(ClapArgs)]
pub(super) struct Args {
    #[command(flatten)]
    key: KeyArgs,
    /// Authenticate header metadata with the selected slot's password.
    #[arg(long)]
    verify: bool,
    /// Print only the volume ID, without authenticating it.
    #[arg(long, conflicts_with = "verify")]
    id_only: bool,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    if args.key.slot.is_some() && !args.verify {
        return Err("inspect --slot requires --verify".into());
    }
    let session = tokio::runtime::Runtime::new()?.block_on(HeaderSession::open(
        connection(args.key.s3)?,
        &args.key.prefix,
    ))?;
    let gc_policy = if args.verify {
        let password = password_input::read(
            args.key.password_file.as_deref(),
            "Volume password: ",
            false,
        )?;
        Some(session.verify(args.key.slot.map(|id| *id.as_bytes()), &password)?)
    } else {
        None
    };
    let h = session.header();
    if args.id_only {
        println!("{}", uuid::Uuid::from_bytes(h.filesystem_id));
        return Ok(());
    }
    println!(
        "Authentication: {}",
        if args.verify {
            "verified"
        } else {
            "NOT VERIFIED (public metadata only)"
        }
    );
    println!("Header version: {}", header::VERSION);
    println!("Volume ID: {}", uuid::Uuid::from_bytes(h.filesystem_id));
    println!("ETag: {}", session.etag());
    println!("Header cipher ID: {}", h.protected.algorithm.id);
    if let Some(policy) = gc_policy {
        println!(
            "Online GC: interval={} seconds (0 means manual), retention={} seconds, max objects={}, target logs={}",
            policy.interval_seconds,
            policy.retention_seconds,
            policy.max_objects,
            policy.target_objects
        );
    }
    println!("Keyslots: {}", h.keyslots.len());
    for s in &h.keyslots {
        println!("Slot UUID: {}", uuid::Uuid::from_bytes(s.id));
        println!(
            "  KDF ID: {}; wrapping cipher ID: {}",
            s.kdf.id, s.wrapped_master_key.algorithm.id
        );
        if s.kdf.id == argon2id::ID {
            match s
                .kdf
                .decode_parameters::<argon2id::Parameters>(argon2id::ID, 1)
            {
                Ok(p) => println!(
                    "  Argon2id: memory={} KiB, iterations={}, parallelism={}",
                    p.memory_kib, p.iterations, p.parallelism
                ),
                Err(_) => println!("  KDF parameters: invalid or unsupported"),
            }
        }
    }
    Ok(())
}
