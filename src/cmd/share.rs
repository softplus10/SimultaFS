use super::{
    args::{KeyArgs, S3Args, connection, prepare_private_cache_dir},
    clone::components,
    password_input,
};
use clap::{Args as ClapArgs, Subcommand};
use simultafs::{
    format::inode,
    sharing::{self, Ticket, client},
    storage::{ObjectStore, s3::ConnectionError},
    volume::{CommittedView, Volume, WriterPolicy},
};
use std::{
    fs::OpenOptions,
    io::{Read, Write},
    net::SocketAddr,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};
use zeroize::Zeroizing;

#[derive(ClapArgs)]
pub(super) struct ServerArgs {
    #[command(flatten)]
    s3: S3Args,
    #[arg(long, default_value = "127.0.0.1:8080")]
    listen: SocketAddr,
    #[arg(long)]
    database: PathBuf,
    #[arg(long, default_value = "simultafs-shares/")]
    share_prefix: String,
    #[command(flatten)]
    admin: AdminArgs,
}
#[derive(ClapArgs)]
struct AdminArgs {
    /// File containing a random administrative bearer token of at least 32 bytes.
    #[arg(long, env = "SIMULTAFS_SHARE_ADMIN_TOKEN_FILE")]
    admin_token_file: PathBuf,
}
impl AdminArgs {
    fn token(&self) -> Result<Zeroizing<String>, ConnectionError> {
        let bytes = read_local(&self.admin_token_file, 4096)?;
        let token = Zeroizing::new(
            String::from_utf8(bytes)?
                .trim_end_matches(['\r', '\n'])
                .to_owned(),
        );
        if token.len() < 32 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("admin token requires at least 32 printable non-space ASCII bytes".into());
        }
        Ok(token)
    }
}
#[derive(ClapArgs)]
pub(super) struct Args {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Upload a committed regular file as a UUID bundle and save its private recipient ticket.
    Create(Box<CreateArgs>),
    /// Fetch permitted record ranges over HTTP and decrypt locally without S3 credentials.
    Get {
        #[arg(long)]
        ticket: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
    /// Remove the UUID grant; ciphertext packs remain in S3.
    Revoke {
        id: String,
        #[arg(long)]
        server: String,
        #[command(flatten)]
        admin: AdminArgs,
    },
}
#[derive(ClapArgs)]
struct CreateArgs {
    source: String,
    #[command(flatten)]
    key: KeyArgs,
    #[arg(long)]
    server: String,
    #[command(flatten)]
    admin: AdminArgs,
    #[arg(long)]
    ticket: PathBuf,
    #[arg(long)]
    cache_dir: PathBuf,
    /// S3 namespace outside the live volume prefix, matching share-server.
    #[arg(long, default_value = "simultafs-shares/")]
    share_prefix: String,
}
fn read_local(path: &Path, limit: usize) -> Result<Vec<u8>, ConnectionError> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err("local sharing file too large".into());
    }
    Ok(bytes)
}
fn new_private(path: &Path) -> Result<std::fs::File, ConnectionError> {
    Ok(OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?)
}
pub(super) fn serve(args: ServerArgs) -> Result<(), ConnectionError> {
    let token = args.admin.token()?;
    tokio::runtime::Runtime::new()?.block_on(async {
        let server = sharing::server::Server::open(
            &args.database,
            Arc::new(connection(args.s3)?),
            args.share_prefix,
            &token,
        )?;
        let listener = tokio::net::TcpListener::bind(args.listen).await?;
        log::info!("Sharing server listening on {}", listener.local_addr()?);
        axum::serve(listener, server.router()).await?;
        Ok(())
    })
}
/// Resolve a path inside one pinned tree; symlinks are not followed.
async fn resolve(view: &CommittedView, parts: &[&str]) -> Result<[u8; 16], ConnectionError> {
    let mut id = view.root();
    for (index, part) in parts.iter().enumerate() {
        let entry = view
            .lookup(id, part)
            .await?
            .ok_or("share source does not exist")?;
        if index + 1 < parts.len() && entry.kind != inode::DIRECTORY {
            return Err(
                "share source parent must be a directory; symlinks are not followed".into(),
            );
        }
        id = entry.id;
    }
    Ok(id)
}
async fn create(args: CreateArgs) -> Result<(), ConnectionError> {
    let CreateArgs {
        source,
        key,
        server,
        admin,
        ticket,
        cache_dir,
        share_prefix,
    } = args;
    let server = sharing::server_url(&server)?;
    let admin = admin.token()?;
    let parts = components(&source)?;
    client::check_prefix(&share_prefix, &key.prefix)?;
    let cache_dir = prepare_private_cache_dir(&cache_dir)?;
    let password = password_input::read(key.password_file.as_deref(), "Volume password: ", false)?;
    let store = Arc::new(connection(key.s3)?);
    let volume = Volume::open(
        store.clone() as Arc<dyn ObjectStore>,
        key.prefix,
        &password,
        key.slot.map(|s| *s.as_bytes()),
        WriterPolicy::default(),
    )
    .await?;
    // Read path and bytes from one committed tree: concurrent writers cannot tear the copy.
    let view = volume.pin_committed().await?;
    let file = resolve(&view, &parts).await?;
    let mut ticket_file = new_private(&ticket)?;
    let mut uploaded = Vec::new();
    let mut registered = None;
    let result = async {
        let prepared = client::prepare(
            &view,
            file,
            &cache_dir,
            store.as_ref(),
            &share_prefix,
            &mut uploaded,
        )
        .await?;
        client::register(&server, &admin, &prepared).await?;
        registered = Some(prepared.id.clone());
        let encoded = Zeroizing::new(serde_json::to_vec(&prepared.ticket(&server))?);
        ticket_file.write_all(&encoded)?;
        ticket_file.sync_all()?;
        Ok::<_, ConnectionError>(prepared.id.clone())
    }
    .await;
    let id = match result {
        Ok(id) => id,
        Err(error) => {
            if let Some(id) = registered
                && let Err(cleanup) = client::revoke(&server, &admin, &id).await
            {
                log::warn!("share revocation during cleanup failed: {cleanup}");
            }
            drop(ticket_file);
            let _ = std::fs::remove_file(&ticket);
            for object in uploaded {
                if let Err(cleanup) = store.delete(&object).await {
                    log::warn!("share cleanup failed: {cleanup}");
                }
            }
            return Err(error);
        }
    };
    println!("Created share {id}; recipient ticket: {}", ticket.display());
    Ok(())
}
pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    tokio::runtime::Runtime::new()?.block_on(async {
        match args.command {
            Command::Create(args) => create(*args).await,
            Command::Get { ticket, output } => {
                let encoded = Zeroizing::new(read_local(&ticket, 16 * 1024)?);
                let ticket: Ticket = serde_json::from_slice(&encoded)?;
                client::receive(&ticket, &output).await?;
                println!("Received share into {}", output.display());
                Ok(())
            }
            Command::Revoke { id, server, admin } => {
                client::revoke(&server, &admin.token()?, &id).await?;
                println!("Revoked share {id}");
                Ok(())
            }
        }
    })
}
