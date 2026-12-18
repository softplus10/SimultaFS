use super::{
    args::{KeyArgs, connection},
    password_input,
};
use clap::{ArgAction, ArgGroup, Args as ClapArgs};
use simultafs::{
    storage::s3::ConnectionError,
    volume::{GcPolicyUpdate, HeaderSession},
};

#[derive(ClapArgs)]
#[command(group(ArgGroup::new("policy")
    .args(["interval_seconds", "retention_seconds", "max_objects", "target_objects"])
    .required(true)
    .multiple(true)))]
pub(super) struct Args {
    #[command(flatten)]
    key: KeyArgs,
    /// Assert that mounts and GC jobs are stopped until the update finishes.
    #[arg(long, required = true, action = ArgAction::SetTrue)]
    offline: bool,
    /// Schedule online GC at this interval. Zero selects manual collection.
    #[arg(long, value_parser = clap::value_parser!(u64).range(0..=u32::MAX as u64))]
    interval_seconds: Option<u64>,
    /// Retain retired roots and packs for at least this many seconds.
    #[arg(long)]
    retention_seconds: Option<u64>,
    /// Bound history, marks and the deletion plan for each online sweep.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    max_objects: Option<u64>,
    /// Rotate allocation near this many reservation log objects.
    #[arg(long, value_parser = clap::value_parser!(u64).range(1..))]
    target_objects: Option<u64>,
}

pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    if !args.offline {
        return Err("stop all mounts and GC jobs before changing the GC policy".into());
    }
    let password = password_input::read(
        args.key.password_file.as_deref(),
        "Volume password: ",
        false,
    )?;
    let policy = tokio::runtime::Runtime::new()?.block_on(async {
        let mut header = HeaderSession::open(connection(args.key.s3)?, &args.key.prefix).await?;
        header
            .set_gc_policy(
                args.key.slot.map(|id| *id.as_bytes()),
                &password,
                GcPolicyUpdate {
                    interval_seconds: args.interval_seconds,
                    retention_seconds: args.retention_seconds,
                    max_objects: args.max_objects,
                    target_objects: args.target_objects,
                },
            )
            .await
            .map_err(ConnectionError::from)
    })?;
    println!(
        "Online GC policy updated (interval {} seconds, retention {} seconds, max objects {}, target logs {})",
        policy.interval_seconds,
        policy.retention_seconds,
        policy.max_objects,
        policy.target_objects
    );
    Ok(())
}
