//! Local mount-owner control socket. Only inode IDs cross the request boundary.
//! The mount chooses all export names and never sends file data to the socket.
use simultafs::volume::{Error, writeback::Writeback};
use std::{
    fs,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::Duration,
};
use tokio::{net::UnixListener, runtime::Handle, sync::oneshot};
use uuid::Uuid;

const SOCKET: &str = "writeback.sock";

pub fn request(dir: &Path, inode: Option<Uuid>) -> io::Result<String> {
    let mut socket = UnixStream::connect(dir.join(SOCKET))?;
    match inode {
        Some(id) => write!(socket, "export {id}")?,
        None => socket.write_all(b"list")?,
    }
    socket.shutdown(Shutdown::Write)?;
    let mut response = String::new();
    socket.take(16 << 20).read_to_string(&mut response)?;
    response
        .strip_suffix("OK\n")
        .map(String::from)
        .ok_or_else(|| {
            io::Error::other(if response.is_empty() {
                "writeback control connection closed".into()
            } else {
                response
            })
        })
}

pub struct Control {
    dir: PathBuf,
    stop: oneshot::Sender<()>,
    worker: thread::JoinHandle<()>,
}

impl Control {
    pub fn start(dir: PathBuf, queue: Arc<Writeback>, runtime: Handle) -> io::Result<Self> {
        let listener = {
            let _guard = runtime.enter();
            UnixListener::bind(dir.join(SOCKET))?
        };
        let (stop, mut stopped) = oneshot::channel();
        let output = dir.clone();
        let worker = thread::Builder::new()
            .name("writeback-export".into())
            .spawn(move || {
                loop {
                    let result = runtime.block_on(async {
                        tokio::select! {
                            biased;
                            _ = &mut stopped => None,
                            client = listener.accept() => Some(client),
                        }
                    });
                    let Some(client) = result else { break };
                    match client {
                        Ok((stream, _)) => {
                            if let Err(error) = serve(stream, &queue, &runtime, &output) {
                                log::warn!("writeback control request failed: {error}");
                            }
                        }
                        Err(error) => {
                            log::error!("writeback control socket failed: {error}");
                            break;
                        }
                    }
                }
            })
            .inspect_err(|_| {
                let _ = fs::remove_file(dir.join(SOCKET));
            })?;
        Ok(Self { dir, stop, worker })
    }

    /// Called once after the queue stops, before the runtime and spools go away.
    pub fn finish(self, queue: &Writeback, runtime: &Handle) {
        let _ = self.stop.send(());
        if self.worker.join().is_err() {
            log::error!("writeback control thread panicked");
        }
        if let Err(error) = fs::remove_file(self.dir.join(SOCKET)) {
            log::warn!("could not remove writeback socket: {error}");
        }
        for id in queue.conflicts() {
            match queue.export_conflict(runtime, id, &self.dir) {
                Ok(path) => log::warn!("exported writeback conflict to {}", path.display()),
                Err(error) => log::error!(
                    "could not export writeback conflict {}: {error}",
                    Uuid::from_bytes(id)
                ),
            }
        }
    }
}

fn serve(
    stream: tokio::net::UnixStream,
    queue: &Writeback,
    runtime: &Handle,
    dir: &Path,
) -> io::Result<()> {
    let mut socket = stream.into_std()?;
    socket.set_nonblocking(false)?;
    socket.set_read_timeout(Some(Duration::from_secs(2)))?;
    socket.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut request = String::new();
    (&socket).take(64).read_to_string(&mut request)?;
    if request == "list" {
        writeln!(socket, "INODE\tBASE_GENERATION\tSIZE\tST_INO")?;
        for id in queue.conflicts() {
            match queue.conflict_info(id) {
                Ok(info) => writeln!(
                    socket,
                    "{}\t{}\t{}\t{}",
                    Uuid::from_bytes(id),
                    info.base_generation,
                    info.size,
                    crate::handlers::inode_number(id)
                )?,
                Err(Error::Missing) => continue,
                Err(error) => return writeln!(socket, "cannot inspect conflict: {error}"),
            }
        }
    } else if let Some(id) = request
        .strip_prefix("export ")
        .and_then(|s| Uuid::parse_str(s).ok())
    {
        match queue.export_conflict(runtime, id.into_bytes(), dir) {
            Ok(path) => writeln!(socket, "{}", path.display())?,
            Err(Error::Missing) => return writeln!(socket, "no pending conflict for {id}"),
            Err(error) => return writeln!(socket, "export failed for {id}: {error}"),
        }
    } else {
        return writeln!(socket, "invalid writeback request");
    }
    writeln!(socket, "OK")
}
