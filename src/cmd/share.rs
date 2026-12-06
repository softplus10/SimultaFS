use super::{
    args::{KeyArgs, S3Args, connection, prepare_private_cache_dir},
    clone::{components, resolve},
    password_input,
};
use clap::{Args as ClapArgs, Subcommand};
use simultafs::{
    crypto::{self, SecretKey, objects},
    format::data_chunk::RecordContext,
    sharing::{
        self, Grant, MAX_MANIFEST, MAX_PACKS, Manifest, PACK_SIZE, Pack, RECORD_SIZE, Registration,
        Ticket,
    },
    storage::s3::{ConnectionError, PutResult},
    volume::{Volume, WriterPolicy},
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
    Create {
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
    },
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
pub(super) fn run(args: Args) -> Result<(), ConnectionError> {
    tokio::runtime::Runtime::new()?.block_on(async {
        match args.command {
            Command::Create {
                source,
                key,
                server,
                admin,
                ticket,
                cache_dir,
                share_prefix,
            } => {
                let server = sharing::server_url(&server)?;
                let admin = admin.token()?;
                let parts = components(&source)?;
                if share_prefix.is_empty()
                    || !share_prefix.ends_with('/')
                    || share_prefix.len() > 800
                    || share_prefix.starts_with(&key.prefix)
                {
                    return Err(
                        "share prefix must end in / and be outside the volume prefix".into(),
                    );
                }
                let cache_dir = prepare_private_cache_dir(&cache_dir)?;
                let password =
                    password_input::read(key.password_file.as_deref(), "Volume password: ", false)?;
                let store = Arc::new(connection(key.s3)?);
                let volume = Volume::open(
                    store.clone() as Arc<dyn simultafs::storage::ObjectStore>,
                    key.prefix,
                    &password,
                    key.slot.map(|s| *s.as_bytes()),
                    WriterPolicy::default(),
                )
                .await?;
                let source = resolve(&volume, &parts).await?;
                let loaded = volume.load(source).await?;
                if loaded.body.kind != simultafs::format::inode::FILE {
                    return Err("only regular files can be shared".into());
                }
                let etag = loaded.etag.clone();
                let mut input = volume.file(loaded, &cache_dir)?;
                if input.size.div_ceil(RECORD_SIZE as u64) > MAX_PACKS as u64 {
                    return Err("file exceeds share record limit".into());
                }
                let id = sharing::new_id()?;
                let raw_key = Zeroizing::new(crypto::random_array::<32>()?);
                let secret = SecretKey::from_bytes(*raw_key);
                let mut ticket_file = new_private(&ticket)?;
                let mut uploaded = Vec::new();
                let mut registered = false;
                let result = async {
                    let suite = sharing::suite()?;
                    let fs = *uuid::Uuid::parse_str(&id)?.as_bytes();
                    let mut manifest = Manifest {
                        version: 1,
                        size: input.size,
                        packs: vec![],
                    };
                    let mut grants = Vec::new();
                    let mut position = 0;
                    while position < manifest.size {
                        let pack = sharing::new_id()?;
                        let name = sharing::record_name(&id, &pack);
                        let mut bytes = Vec::new();
                        let mut plaintext_size = 0;
                        while position < manifest.size && plaintext_size < PACK_SIZE {
                            let count = (manifest.size - position).min(RECORD_SIZE as u64) as usize;
                            let plaintext = Zeroizing::new(input.read(position, count).await?);
                            if plaintext.len() != count {
                                return Err("source changed while sharing".into());
                            }
                            let offset = u32::try_from(bytes.len())?;
                            let context = RecordContext {
                                filesystem_id: &fs,
                                data_id: &fs,
                                object_key: &name,
                                offset,
                            };
                            let record =
                                objects::seal_record(&secret, &context, &suite, &plaintext)?;
                            grants.push(Grant {
                                pack: pack.clone(),
                                offset,
                                len: record.len() as u32,
                            });
                            manifest.packs.push(Pack {
                                id: pack.clone(),
                                offset,
                                len: count as u32,
                            });
                            bytes.extend_from_slice(&record);
                            position += count as u64;
                            plaintext_size += count;
                        }
                        let object = sharing::pack_key(&share_prefix, &id, &pack);
                        match store.put_data(&object, bytes, None).await? {
                            PutResult::Applied(_) => uploaded.push(object),
                            PutResult::Conflict => return Err("share pack UUID collision".into()),
                        }
                    }
                    if volume.inode_etag(source).await? != etag {
                        return Err("source changed while sharing".into());
                    }
                    let registration = Registration {
                        manifest: sharing::seal_manifest(&id, &secret, &manifest)?,
                        packs: grants,
                    };
                    let client = sharing::http_client()?;
                    let response = client
                        .post(format!("{server}/v1/shares/{id}"))
                        .bearer_auth(&*admin)
                        .json(&registration)
                        .send()
                        .await?;
                    if response.status() != reqwest::StatusCode::CREATED {
                        return Err(format!(
                            "share registration failed: HTTP {}",
                            response.status()
                        )
                        .into());
                    }
                    registered = true;
                    let ticket_data = Ticket {
                        version: 1,
                        server: server.clone(),
                        id: id.clone(),
                        key: *raw_key,
                    };
                    let encoded = Zeroizing::new(serde_json::to_vec(&ticket_data)?);
                    ticket_file.write_all(&encoded)?;
                    ticket_file.sync_all()?;
                    Ok::<_, ConnectionError>(())
                }
                .await;
                if result.is_err() {
                    if registered {
                        if let Ok(client) = sharing::http_client() {
                            let _ = client
                                .delete(format!("{server}/v1/shares/{id}"))
                                .bearer_auth(&*admin)
                                .send()
                                .await;
                        }
                    }
                    drop(ticket_file);
                    let _ = std::fs::remove_file(&ticket);
                    for object in uploaded {
                        if let Err(error) = store.delete(&object).await {
                            log::warn!("share cleanup failed: {error}");
                        }
                    }
                }
                result?;
                println!("Created share {id}; recipient ticket: {}", ticket.display());
                Ok(())
            }
            Command::Get { ticket, output } => {
                let encoded = Zeroizing::new(read_local(&ticket, 16 * 1024)?);
                let ticket: Ticket = serde_json::from_slice(&encoded)?;
                if ticket.version != 1 || !sharing::canonical_id(&ticket.id) {
                    return Err("invalid share ticket".into());
                }
                let server = sharing::server_url(&ticket.server)?;
                let secret = SecretKey::from_bytes(ticket.key);
                let client = sharing::http_client()?;
                let url = format!("{server}/v1/shares/{}", ticket.id);
                let encrypted =
                    sharing::read_response(client.get(&url).send().await?, MAX_MANIFEST).await?;
                let manifest = sharing::open_manifest(&ticket.id, &secret, &encrypted)?;
                let mut out = new_private(&output)?;
                let result = async {
                    let fs = *uuid::Uuid::parse_str(&ticket.id)?.as_bytes();
                    let suite = sharing::suite()?;
                    for pack in manifest.packs {
                        let count = pack.len as usize + 40;
                        let response = client
                            .get(format!("{url}/packs/{}", pack.id))
                            .query(&[("offset", pack.offset), ("len", count as u32)])
                            .send()
                            .await?;
                        let bytes = sharing::read_response(response, count).await?;
                        let name = sharing::record_name(&ticket.id, &pack.id);
                        let context = RecordContext {
                            filesystem_id: &fs,
                            data_id: &fs,
                            object_key: &name,
                            offset: pack.offset,
                        };
                        let plaintext =
                            objects::open_record(&secret, &context, &suite, pack.len, &bytes)?;
                        out.write_all(&plaintext)?;
                    }
                    out.sync_all()?;
                    Ok::<_, ConnectionError>(())
                }
                .await;
                if result.is_err() {
                    drop(out);
                    let _ = std::fs::remove_file(&output);
                }
                result?;
                println!("Received share into {}", output.display());
                Ok(())
            }
            Command::Revoke { id, server, admin } => {
                if !sharing::canonical_id(&id) {
                    return Err("invalid share UUID".into());
                }
                let server = sharing::server_url(&server)?;
                let token = admin.token()?;
                let response = sharing::http_client()?
                    .delete(format!("{server}/v1/shares/{id}"))
                    .bearer_auth(&*token)
                    .send()
                    .await?;
                if response.status() != reqwest::StatusCode::NO_CONTENT {
                    return Err(
                        format!("share revocation failed: HTTP {}", response.status()).into(),
                    );
                }
                println!("Revoked share {id}");
                Ok(())
            }
        }
    })
}
