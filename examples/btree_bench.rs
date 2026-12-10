//! Reproducible API-level tree benchmark on a disposable loopback MinIO only.
use simultafs::{
    crypto::{SecretKey, encryption},
    format::inode,
    storage::{
        ObjectStore,
        namespace::NamespaceStore,
        s3::{Connection, ConnectionConfig},
    },
    volume::{Volume, WriterPolicy},
};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const PASSWORD: &[u8] = b"disposable loopback tree comparison";
fn micros() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros()
}
struct Phase {
    name: &'static str,
    start_us: u128,
    started: Instant,
    operations: usize,
}
impl Phase {
    fn new(name: &'static str, operations: usize) -> Self {
        Self {
            name,
            start_us: micros(),
            started: Instant::now(),
            operations,
        }
    }
}
impl Drop for Phase {
    fn drop(&mut self) {
        println!(
            "{{\"phase\":\"{}\",\"start_us\":{},\"end_us\":{},\"seconds\":{},\"operations\":{}}}",
            self.name,
            self.start_us,
            micros(),
            self.started.elapsed().as_secs_f64(),
            self.operations
        );
    }
}
fn connection(endpoint: &str) -> Result<Connection> {
    Connection::new(ConnectionConfig {
        bucket: "btree-benchmark".into(),
        region: "us-east-1".into(),
        endpoint_url: Some(endpoint.into()),
        force_path_style: true,
        timeout: Duration::from_secs(120),
    })?
    .with_request_limit(8)
}
async fn open(endpoint: &str, prefix: &str) -> Result<Arc<Volume>> {
    let volume = Volume::open(
        connection(endpoint)?,
        prefix.into(),
        PASSWORD,
        None,
        WriterPolicy {
            parallelism: 2,
            ..Default::default()
        },
    )
    .await?;
    volume.set_metadata_cache_ttl(Duration::from_secs(20))?;
    Ok(volume)
}
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 4 {
        return Err("prefix cache-dir items".into());
    }
    let endpoint = std::env::var("S3_ENDPOINT_URL")?;
    let address: std::net::SocketAddr = endpoint
        .strip_prefix("http://")
        .ok_or("HTTP loopback required")?
        .parse()?;
    if !address.ip().is_loopback()
        || !args[1].starts_with("btree-benchmark-")
        || std::env::var("S3_BUCKET")? != "btree-benchmark"
    {
        return Err("disposable loopback benchmark targets only".into());
    }
    let items: usize = args[3].parse()?;
    if !(256..=10000).contains(&items) {
        return Err("items must be 256..10000".into());
    }
    let cache = PathBuf::from(&args[2]);
    std::fs::create_dir_all(&cache)?;
    let c = connection(&endpoint)?;
    c.create_bucket().await?;
    let prefix = format!("{}volume/", args[1]);
    let v = Volume::format(
        c,
        prefix.clone(),
        PASSWORD,
        WriterPolicy {
            parallelism: 2,
            ..Default::default()
        },
    )
    .await?;
    v.set_metadata_cache_ttl(Duration::from_secs(20))?;
    let parent = v
        .create(v.root, "directory", inode::DIRECTORY)
        .await?
        .body
        .id;
    {
        let _phase = Phase::new("directory_create", items);
        for start in (0..items).step_by(64) {
            let names: Vec<_> = (start..(start + 64).min(items))
                .map(|i| format!("entry-{i:06}"))
                .collect();
            v.create_files_batch(parent, &names, &[], &cache).await?;
        }
    }
    {
        let _phase = Phase::new("directory_point_insert", 32);
        for i in 0..32 {
            v.create(parent, &format!("entry-{:06}a", i * 17), inode::FILE)
                .await?;
        }
    }
    {
        let _phase = Phase::new("directory_delete", items / 2);
        for i in 0..items / 2 {
            v.unlink(parent, &format!("entry-{:06}", i * 2)).await?;
        }
    }
    assert_eq!(v.list(parent).await?.len(), items - items / 2 + 32);
    let cold = open(&endpoint, &prefix).await?;
    {
        let _phase = Phase::new("directory_cold_list", items - items / 2 + 32);
        assert_eq!(cold.list(parent).await?.len(), items - items / 2 + 32);
    }
    {
        let _phase = Phase::new("directory_warm_list", items - items / 2 + 32);
        assert_eq!(cold.list(parent).await?.len(), items - items / 2 + 32);
    }
    let cold = open(&endpoint, &prefix).await?;
    {
        let _phase = Phase::new("directory_cold_attributes", items - items / 2 + 32);
        for entry in cold.list(parent).await? {
            assert_eq!(cold.load(entry.id).await?.body.kind, inode::FILE);
        }
    }
    let loaded = v.create(v.root, "indexed-file", inode::FILE).await?;
    let file_id = loaded.body.id;
    let mut file = v.file(loaded, &cache)?;
    let records = 2048;
    {
        let _phase = Phase::new("file_index_build", records);
        for i in 0..records {
            file.write((i * 2) as u64, &[(i % 251) as u8]).await?;
        }
        file.commit().await?;
    }
    assert!(matches!(
        v.load(file_id).await?.body.content,
        inode::InodeContent::Indexed(_)
    ));
    let mut expected: Vec<_> = (0..records).map(|i| (i % 251) as u8).collect();
    {
        let _phase = Phase::new("file_index_point_updates", 32);
        for i in 0..32 {
            let at = (i * 257) % records;
            expected[at] = 253;
            file.write((at * 2) as u64, &[253]).await?;
            file.commit().await?;
        }
    }
    let cold = open(&endpoint, &prefix).await?;
    let mut reader = cold.file(cold.load(file_id).await?, &cache)?;
    {
        let _phase = Phase::new("file_index_cold_reads", 64);
        for i in 0..64 {
            let at = (i * 127) % records;
            assert_eq!(reader.read((at * 2) as u64, 1).await?, [expected[at]]);
        }
    }
    {
        let _phase = Phase::new("file_index_truncate", records - records / 8);
        file.resize((records / 8 * 2) as u64)?;
        file.commit().await?;
    }
    let cold = open(&endpoint, &prefix).await?;
    let mut reader = cold.file(cold.load(file_id).await?, &cache)?;
    assert_eq!(reader.read(0, 1).await?, [expected[0]]);
    assert!(reader.read((records / 8 * 2) as u64, 1).await?.is_empty());
    let raw_prefix = format!("{}raw/", args[1]);
    let n = NamespaceStore::new(
        Arc::new(connection(&endpoint)?),
        raw_prefix.clone(),
        [1; 16],
        SecretKey::from_bytes([2; 32]),
        encryption::algorithm(1)?,
    );
    n.initialize().await?;
    n.set_read_cache_ttl(Duration::from_secs(20))?;
    let key = |i: usize| format!("{raw_prefix}key-{i:06}");
    let mut values = BTreeMap::new();
    {
        let _phase = Phase::new("namespace_build", items);
        for start in (0..items).step_by(64) {
            let t = n.begin().await?;
            for i in start..(start + 64).min(items) {
                let bytes = vec![(i % 251) as u8; [24, 512, 2048, 4096][i % 4]];
                assert!(matches!(
                    t.put(&key(i), bytes.clone(), None).await?,
                    simultafs::storage::s3::PutResult::Applied(_)
                ));
                values.insert(i, bytes);
            }
            assert!(n.commit(&t).await?);
        }
    }
    let pinned = n.frozen(n.committed_tree().await?.unwrap());
    {
        let _phase = Phase::new("namespace_point_updates", 32);
        for i in 0..32 {
            let at = (i * 29) % items;
            let t = n.begin().await?;
            let etag = t.head_etag(&key(at)).await?;
            let bytes = vec![254; 1024];
            t.put(&key(at), bytes.clone(), Some(&etag)).await?;
            assert!(n.commit(&t).await?);
            values.insert(at, bytes);
        }
    }
    let cold = n.with_empty_caches();
    cold.set_read_cache_ttl(Duration::from_secs(20))?;
    {
        let _phase = Phase::new("namespace_cold_scan", items);
        for (&i, bytes) in &values {
            assert_eq!(cold.get(&key(i), 8192).await?.unwrap().bytes, *bytes);
        }
    }
    {
        let _phase = Phase::new("namespace_delete", items * 3 / 4);
        for start in (0..items * 3 / 4).step_by(64) {
            let t = n.begin().await?;
            for i in start..(start + 64).min(items * 3 / 4) {
                t.delete(&key(i)).await?;
                values.remove(&i);
            }
            assert!(n.commit(&t).await?);
        }
    }
    assert!(n.get(&key(0), 8192).await?.is_none());
    assert_eq!(pinned.get(&key(0), 8192).await?.unwrap().bytes, vec![0; 24]);
    for (&i, bytes) in &values {
        assert_eq!(n.get(&key(i), 8192).await?.unwrap().bytes, *bytes);
    }
    println!("{{\"verified\":true}}");
    Ok(())
}
