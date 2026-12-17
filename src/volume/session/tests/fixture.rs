//! Loopback S3 server, upload gates, failure injection and session factories.

/// Force an external envelope without exceeding any individual extension bound.
pub(super) fn external_extensions() -> Vec<crate::format::header::Extension> {
    let limit = crate::format::namespace::MAX_INLINE;
    (0..limit)
        .step_by(crate::format::MAX_OBJECT_EXTENSION)
        .enumerate()
        .map(|(index, start)| crate::format::header::Extension {
            kind: 0x8ffe + index as u16,
            required: false,
            value: vec![42; (limit - start).min(crate::format::MAX_OBJECT_EXTENSION)],
        })
        .collect()
}
use crate::{
    crypto::{self, SecretKey, encryption, naming},
    format::{
        header::NamingConfig,
        inode::{FILE, InodeBody, InodeContent},
    },
    storage::s3::Connection,
    volume::{
        FileSession, Loaded, Volume, WriterPolicy, packs::PackWriter, pieces, resources::Resources,
    },
};
use std::{
    collections::{BTreeSet, HashMap},
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

pub(super) struct State {
    pub(super) objects: Mutex<HashMap<String, (Vec<u8>, String)>>,
    pub(super) inode: Mutex<String>,
    pub(super) block: Mutex<bool>,
    pub(super) block_inode: Mutex<bool>,
    pub(super) inode_started: AtomicUsize,
    pub(super) inode_puts: AtomicUsize,
    pub(super) root_puts: AtomicUsize,
    pub(super) page_puts: AtomicUsize,
    pub(super) metadata_puts: AtomicUsize,
    pub(super) gate: Condvar,
    pub(super) deny_chunks: AtomicBool,
    pub(super) deny_inode: AtomicBool,
    pub(super) deny_delete: AtomicBool,
    pub(super) block_delete: Mutex<bool>,
    pub(super) block_get: Mutex<Option<String>>,
    pub(super) get_started: AtomicUsize,
    pub(super) delete_started: AtomicUsize,
    pub(super) missing_gets: AtomicUsize,
    // Logical metadata revisions and data GETs; namespace traversal is measured separately by the HTTP benchmark.
    pub(super) payload_gets: AtomicUsize,
    pub(super) root_gets: AtomicUsize,
    pub(super) chunk_gets: Mutex<HashMap<String, usize>>,
    pub(super) chunk_put_bytes: AtomicUsize,
    pub(super) pack_puts: AtomicUsize,
    pub(super) pack_get_bytes: AtomicUsize,
    pub(super) list_requests: AtomicUsize,
    pub(super) list_page_size: AtomicUsize,
    pub(super) change_on_list: Mutex<Option<(usize, String)>>,
    pub(super) list_override: Mutex<Option<String>>,
    pub(super) deny_put_once: Mutex<Option<(String, usize)>>,
    // (target is the file inode, apply the PUT before dropping the connection).
    pub(super) lose_put_once: Mutex<Option<(bool, bool)>>,
    pub(super) deny_get_once: Mutex<Option<String>>,
    pub(super) truncate_get_once: Mutex<Option<String>>,
    pub(super) started: AtomicUsize,
    pub(super) completed: AtomicUsize,
    pub(super) serial: AtomicUsize,
    pub(super) stop: AtomicBool,
}
pub(super) struct Server {
    pub(super) endpoint: String,
    pub(super) state: Arc<State>,
    worker: Option<thread::JoinHandle<()>>,
    pub(super) cache: PathBuf,
}
pub(super) fn without_reader_registration(
    mut objects: HashMap<String, (Vec<u8>, String)>,
) -> HashMap<String, (Vec<u8>, String)> {
    objects.retain(|key, _| !key.ends_with("/namespace/root") && !key.contains("/namespace/pins/"));
    objects
}
impl Server {
    pub(super) fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state = Arc::new(State {
            objects: Mutex::new(HashMap::new()),
            inode: Mutex::new(String::new()),
            block: Mutex::new(false),
            block_inode: Mutex::new(false),
            inode_started: AtomicUsize::new(0),
            inode_puts: AtomicUsize::new(0),
            root_puts: AtomicUsize::new(0),
            page_puts: AtomicUsize::new(0),
            metadata_puts: AtomicUsize::new(0),
            gate: Condvar::new(),
            deny_chunks: AtomicBool::new(false),
            deny_inode: AtomicBool::new(false),
            deny_delete: AtomicBool::new(false),
            block_delete: Mutex::new(false),
            block_get: Mutex::new(None),
            get_started: AtomicUsize::new(0),
            delete_started: AtomicUsize::new(0),
            missing_gets: AtomicUsize::new(0),
            payload_gets: AtomicUsize::new(0),
            root_gets: AtomicUsize::new(0),
            chunk_gets: Mutex::new(HashMap::new()),
            chunk_put_bytes: AtomicUsize::new(0),
            pack_puts: AtomicUsize::new(0),
            pack_get_bytes: AtomicUsize::new(0),
            list_requests: AtomicUsize::new(0),
            list_page_size: AtomicUsize::new(1000),
            change_on_list: Mutex::new(None),
            list_override: Mutex::new(None),
            deny_put_once: Mutex::new(None),
            lose_put_once: Mutex::new(None),
            deny_get_once: Mutex::new(None),
            truncate_get_once: Mutex::new(None),
            started: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            serial: AtomicUsize::new(0),
            stop: AtomicBool::new(false),
        });
        let shared = state.clone();
        let worker = thread::spawn(move || {
            let mut workers = Vec::new();
            while !shared.stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((socket, _)) => {
                        let s = shared.clone();
                        workers.push(thread::spawn(move || {
                            let _ = serve(socket, &s);
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2))
                    }
                    Err(e) => panic!("fixture accept: {e}"),
                }
            }
            for w in workers {
                w.join().unwrap();
            }
        });
        let cache = std::env::temp_dir().join(format!(
            "simultafs-pipeline-{:x}",
            u128::from_le_bytes(crypto::random_array().unwrap())
        ));
        Self {
            endpoint,
            state,
            worker: Some(worker),
            cache,
        }
    }
    pub(super) async fn externalize(&self, v: &Arc<Volume>, id: [u8; 16]) {
        let mut l = v.load(id).await.unwrap();
        l.object_extensions.extend(external_extensions());
        v.publish(&l, &l.body, Some(&l.etag)).await.unwrap();
    }
    pub(super) fn release(&self) {
        *self.state.block.lock().unwrap() = false;
        *self.state.block_inode.lock().unwrap() = false;
        *self.state.block_delete.lock().unwrap() = false;
        *self.state.block_get.lock().unwrap() = None;
        self.state.gate.notify_all();
    }
    /// Keep request-count and upload-window tests at one full record per pack.
    pub(super) async fn file_with_single_record_packs(
        &self,
        chunk_size: usize,
    ) -> (Arc<Volume>, FileSession) {
        self.file_with_policy(WriterPolicy {
            chunk_size,
            pack_size: chunk_size,
            parallelism: 2,
        })
        .await
    }

    pub(super) async fn file_with_policy(
        &self,
        writer: WriterPolicy,
    ) -> (Arc<Volume>, FileSession) {
        self.make_file(writer, false).await
    }
    pub(super) async fn external_file_with_single_record_packs(
        &self,
        chunk_size: usize,
    ) -> (Arc<Volume>, FileSession) {
        self.make_file(
            WriterPolicy {
                chunk_size,
                pack_size: chunk_size,
                parallelism: 2,
            },
            true,
        )
        .await
    }
    async fn make_file(&self, writer: WriterPolicy, external: bool) -> (Arc<Volume>, FileSession) {
        let master = SecretKey::generate().unwrap();
        let namespace = crate::storage::namespace::NamespaceStore::new(
            Arc::new(Connection::test_client(&self.endpoint)),
            "unit/".into(),
            [1; 16],
            crate::crypto::kdf::derive(&master, &[1; 16], crate::crypto::kdf::Purpose::Namespace)
                .unwrap(),
            encryption::algorithm(1).unwrap(),
        );
        namespace.initialize().await.unwrap();
        let volume = Arc::new(Volume {
            fs_id: [1; 16],
            root: [2; 16],
            store: Arc::new(namespace),
            prefix: "unit/".into(),
            data_prefix: "unit/".into(),
            master,
            names: NamingConfig {
                algorithm: naming::algorithm().unwrap(),
                key: [3; 32],
            },
            suite: encryption::algorithm(1).unwrap(),
            writer,
            gc_policy: Default::default(),
            resources: Arc::new(Resources::default()),
            packs: PackWriter::default().into(),
            commits: Arc::default(),
            journal: Arc::default(),
            local: None,
        });
        let mut loaded = Loaded {
            body: InodeBody {
                id: [4; 16],
                kind: FILE,
                generation: 0,
                metadata: Default::default(),
                deleted: false,
                nlink: 1,

                mutations: vec![],
                xattrs: Default::default(),
                access_acl: None,
                default_acl: None,
                writeback_receipt: None,
                content: InodeContent::Inline(vec![]),
                extensions: vec![],
            },
            object_extensions: if external {
                external_extensions()
            } else {
                vec![]
            },
            key: Arc::new(SecretKey::generate().unwrap()),
            suite: encryption::algorithm(1).unwrap(),
            etag: String::new(),
            index: None,
            _memory: Arc::new(volume.resources.memory(4096).unwrap()),
            _reader: None,
        };
        *self.state.inode.lock().unwrap() = volume.inode_name(&loaded.body.id).unwrap();
        loaded.etag = volume.publish(&loaded, &loaded.body, None).await.unwrap();
        let session = volume.file(loaded, &self.cache).unwrap();
        (volume, session)
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.state.stop.store(true, Ordering::SeqCst);
        self.release();
        self.worker.take().unwrap().join().unwrap();
        let _ = std::fs::remove_dir(&self.cache);
    }
}
fn serve(mut stream: TcpStream, s: &State) -> std::io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut first = String::new();
    reader.read_line(&mut first)?;
    let fields: Vec<_> = first.split_whitespace().collect();
    if fields.len() < 2 {
        return Ok(());
    }
    let method = fields[0];
    let key = fields[1]
        .split('?')
        .next()
        .unwrap()
        .strip_prefix("/test/")
        .unwrap()
        .to_owned();
    let mut headers = HashMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        if line == "\r\n" || line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
    }
    let n: usize = headers
        .get("content-length")
        .map_or(0, |v| v.parse().unwrap());
    let mut body = vec![0; n];
    reader.read_exact(&mut body)?;
    if method == "GET" && fields[1].contains("list-type=2") {
        return serve_list(&mut stream, fields[1], s);
    }
    if method == "GET" {
        let mut blocked = s.block_get.lock().unwrap();
        if blocked.as_deref() == Some(&key) {
            s.get_started.fetch_add(1, Ordering::SeqCst);
            while blocked.as_deref() == Some(&key) && !s.stop.load(Ordering::SeqCst) {
                blocked = s.gate.wait(blocked).unwrap();
            }
        }
    }
    let label = crate::storage::namespace::test_key(&key);
    let inode_key = s.inode.lock().unwrap().clone();
    let relative = inode_key.split_once('/').map(|(_, r)| r).unwrap_or("");
    let relative = crate::crypto::naming::route_hmac(relative).unwrap_or(relative);
    let is_inode = key == inode_key
        || (!relative.is_empty() && label.contains(&format!("/namespace/objects/{relative}.")));
    let is_payload = !is_inode && !key.contains("/namespace/");
    if method == "GET" && key.ends_with("/namespace/root") {
        s.root_gets.fetch_add(1, Ordering::SeqCst);
    }
    if method == "GET" && (!key.contains("/namespace/") || label.contains("/namespace/objects/")) {
        s.payload_gets.fetch_add(1, Ordering::SeqCst);
    }
    let take_key = |rule: &Mutex<Option<String>>| {
        let mut rule = rule.lock().unwrap();
        let matches_revision = rule.as_ref().is_some_and(|wanted| {
            label.contains(&format!(
                "/namespace/objects/{}.",
                crate::crypto::naming::route_hmac(
                    wanted.split_once('/').map(|(_, r)| r).unwrap_or(wanted)
                )
                .unwrap_or(wanted.split_once('/').map(|(_, r)| r).unwrap_or(wanted))
            ))
        }) && s.lose_put_once.lock().unwrap().is_none();
        if rule.as_deref() == Some(&key) || matches_revision {
            rule.take();
            true
        } else {
            false
        }
    };
    let denied_get = method == "GET" && take_key(&s.deny_get_once);
    let truncated_get = method == "GET" && take_key(&s.truncate_get_once);
    // Faults aimed at a payload or inode must survive its reservation PUT.
    let reservation = key.contains("/namespace/reservations/");
    let lost_put = if method == "PUT" && !reservation {
        let mut rule = s.lose_put_once.lock().unwrap();
        if rule.is_some_and(|(target_inode, _)| target_inode == is_inode) {
            rule.take().map(|(_, apply)| apply)
        } else {
            None
        }
    } else {
        None
    };
    if lost_put == Some(false) {
        return Ok(());
    }
    let (mut status, mut bytes, etag) = match method {
        "HEAD" => match s.objects.lock().unwrap().get(&key).cloned() {
            Some((_, e)) => (200, Vec::new(), Some(e)),
            None => (404, Vec::new(), None),
        },
        "GET" if denied_get => (
            403,
            b"<Error><Code>AccessDenied</Code></Error>".to_vec(),
            None,
        ),
        "GET" => match s.objects.lock().unwrap().get(&key).cloned() {
            Some((b, e)) => {
                if is_payload {
                    *s.chunk_gets.lock().unwrap().entry(key.clone()).or_default() += 1;
                }
                (200, b, Some(e))
            }
            None => {
                s.missing_gets.fetch_add(1, Ordering::SeqCst);
                (404, b"<Error><Code>NoSuchKey</Code></Error>".to_vec(), None)
            }
        },
        "DELETE" => {
            s.delete_started.fetch_add(1, Ordering::SeqCst);
            let mut gate = s.block_delete.lock().unwrap();
            while *gate && !s.stop.load(Ordering::SeqCst) {
                gate = s.gate.wait(gate).unwrap();
            }
            if s.deny_delete.load(Ordering::SeqCst) {
                (
                    403,
                    b"<Error><Code>AccessDenied</Code></Error>".to_vec(),
                    None,
                )
            } else {
                s.objects.lock().unwrap().remove(&key);
                (204, Vec::new(), None)
            }
        }
        "PUT" => {
            if is_inode {
                s.inode_started.fetch_add(1, Ordering::SeqCst);
                let mut gate = s.block_inode.lock().unwrap();
                while *gate && !s.stop.load(Ordering::SeqCst) {
                    gate = s.gate.wait(gate).unwrap();
                }
            }
            if is_payload || label.contains("/snapshots/") {
                s.started.fetch_add(1, Ordering::SeqCst);
                let mut gate = s.block.lock().unwrap();
                while *gate && !s.stop.load(Ordering::SeqCst) {
                    gate = s.gate.wait(gate).unwrap();
                }
            }
            let forced = {
                let mut rule = s.deny_put_once.lock().unwrap();
                if let Some((wanted, left)) = rule.as_mut() {
                    if wanted == &key
                        || label.contains(&format!(
                            "/namespace/objects/{}.",
                            crate::crypto::naming::route_hmac(
                                wanted.split_once('/').map(|(_, r)| r).unwrap_or(wanted)
                            )
                            .unwrap_or(wanted.split_once('/').map(|(_, r)| r).unwrap_or(wanted))
                        ))
                    {
                        *left -= 1;
                        if *left == 0 {
                            *rule = None;
                            true
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                }
            };
            if forced
                || (!is_inode
                    && !key.contains("/namespace/pins/")
                    && !reservation
                    && s.deny_chunks.load(Ordering::SeqCst))
                || (is_inode && s.deny_inode.load(Ordering::SeqCst))
            {
                (
                    403,
                    b"<Error><Code>AccessDenied</Code></Error>".to_vec(),
                    None,
                )
            } else {
                let mut objects = s.objects.lock().unwrap();
                let stale = headers
                    .get("if-match")
                    .is_some_and(|e| objects.get(&key).is_none_or(|(_, old)| e != old));
                let exists = headers.contains_key("if-none-match") && objects.contains_key(&key);
                if stale || exists {
                    (
                        412,
                        b"<Error><Code>PreconditionFailed</Code></Error>".to_vec(),
                        None,
                    )
                } else {
                    let etag = format!("\"v{}\"", s.serial.fetch_add(1, Ordering::SeqCst));
                    if is_payload {
                        s.chunk_put_bytes.fetch_add(body.len(), Ordering::SeqCst);
                    }
                    if key.contains("/packs/") {
                        s.pack_puts.fetch_add(1, Ordering::SeqCst);
                    }
                    if label.contains("/namespace/objects/") {
                        s.metadata_puts.fetch_add(1, Ordering::SeqCst);
                    }
                    if body.starts_with(b"SMTFSINO") {
                        s.inode_puts.fetch_add(1, Ordering::SeqCst);
                    }
                    if label.contains("/namespace/pages/") {
                        s.page_puts.fetch_add(1, Ordering::SeqCst);
                    }
                    if key.ends_with("/namespace/root") {
                        s.root_puts.fetch_add(1, Ordering::SeqCst);
                    }
                    objects.insert(key.clone(), (body, etag.clone()));
                    if is_payload {
                        s.completed.fetch_add(1, Ordering::SeqCst);
                    }
                    if lost_put == Some(true) {
                        return Ok(());
                    }
                    (200, Vec::new(), Some(etag))
                }
            }
        }
        _ => (400, Vec::new(), None),
    };
    let mut content_range = None;
    if method == "GET"
        && status == 200
        && let Some(range) = headers.get("range")
    {
        let (start, end) = range
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start: usize = start.parse().unwrap();
        let end: usize = end.parse().unwrap();
        if start > end || end >= bytes.len() {
            status = 416;
            bytes.clear();
        } else {
            content_range = Some(format!("bytes {start}-{end}/{}", bytes.len()));
            bytes = bytes[start..=end].to_vec();
            status = 206;
        }
    }
    write!(
        stream,
        "HTTP/1.1 {status} OK\r\nContent-Length: {}\r\nContent-Type: application/xml\r\nConnection: close\r\n",
        bytes.len()
    )?;
    if method == "GET" && status == 206 && key.contains("/packs/") {
        s.pack_get_bytes.fetch_add(bytes.len(), Ordering::SeqCst);
    }
    if let Some(r) = content_range {
        write!(stream, "Content-Range: {r}\r\n")?;
    }
    if let Some(e) = etag {
        write!(stream, "ETag: {e}\r\n")?;
    }
    write!(stream, "\r\n")?;
    if truncated_get {
        stream.write_all(&bytes[..bytes.len() / 2])
    } else {
        stream.write_all(&bytes)
    }
}
fn serve_list(stream: &mut TcpStream, uri: &str, s: &State) -> std::io::Result<()> {
    fn decode(value: &str) -> String {
        let mut decoded = Vec::new();
        let bytes = value.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' {
                decoded.push(u8::from_str_radix(&value[i + 1..i + 3], 16).unwrap());
                i += 3;
            } else {
                decoded.push(bytes[i]);
                i += 1;
            }
        }
        String::from_utf8(decoded).unwrap()
    }
    fn escape(value: &str) -> String {
        value
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
    }
    let query: HashMap<_, _> = uri
        .split_once('?')
        .unwrap()
        .1
        .split('&')
        .map(|part| {
            let (key, value) = part.split_once('=').unwrap();
            (decode(key), decode(value))
        })
        .collect();
    let prefix = query.get("prefix").unwrap();
    let start: usize = query
        .get("continuation-token")
        .map_or(0, |t| t.parse().unwrap());
    let request = s.list_requests.fetch_add(1, Ordering::SeqCst) + 1;
    let mut change = s.change_on_list.lock().unwrap();
    if let Some((at, key)) = change.as_ref()
        && *at == request
    {
        if let Some((_, etag)) = s.objects.lock().unwrap().get_mut(key) {
            *etag = "\"concurrent-change\"".into();
        }
        change.take();
    }
    drop(change);
    let xml = if let Some(xml) = s.list_override.lock().unwrap().take() {
        xml
    } else {
        let objects = s.objects.lock().unwrap();
        let mut entries: Vec<_> = objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .collect();
        entries.sort_by_key(|(key, _)| *key);
        let end = (start + s.list_page_size.load(Ordering::SeqCst)).min(entries.len());
        let mut xml = format!(
            "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>{}</IsTruncated>",
            end < entries.len()
        );
        for (key, (bytes, etag)) in &entries[start..end] {
            xml.push_str(&format!(
                "<Contents><Key>{}</Key><ETag>{}</ETag><Size>{}</Size></Contents>",
                escape(key),
                escape(etag),
                bytes.len()
            ));
        }
        if end < entries.len() {
            xml.push_str(&format!(
                "<NextContinuationToken>{end}</NextContinuationToken>"
            ));
        }
        xml.push_str("</ListBucketResult>");
        xml
    };
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
        xml.len()
    )
}
pub(super) async fn wait_for(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

pub(super) fn chunk_names(volume: &Volume, body: &InodeBody) -> Vec<String> {
    let mut seen = BTreeSet::new();
    pieces(body)
        .iter()
        .map(|p| volume.data_name(&p.object))
        .filter(|name| seen.insert(name.clone()))
        .collect()
}

// Simulate an exclusive offline sweep in stale-reader tests that deliberately
// retain an old client snapshot. Runtime publication never performs this sweep.
pub(super) fn collect_old_packs(
    server: &Server,
    volume: &Volume,
    old: &[String],
    next: &InodeBody,
) {
    let retained = chunk_names(volume, next);
    let mut objects = server.state.objects.lock().unwrap();
    for name in old.iter().filter(|n| !retained.contains(n)) {
        objects.remove(name);
    }
}
