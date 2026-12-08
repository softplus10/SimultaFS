//! Disposable loopback-MinIO benchmark seeder; never accepts a production target.
use simultafs::{
    format::inode,
    storage::s3::{Connection, ConnectionConfig},
    volume::{Volume, WriterPolicy},
};
use std::{path::PathBuf, time::Duration};
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let a: Vec<_> = std::env::args().collect();
    if a.len() != 7 {
        return Err("password-file prefix foreground background file-bytes cache-dir".into());
    }
    let endpoint = std::env::var("S3_ENDPOINT_URL")?;
    let bucket = std::env::var("S3_BUCKET")?;
    let loopback = endpoint
        .strip_prefix("http://")
        .and_then(|a| a.trim_end_matches('/').parse::<std::net::SocketAddr>().ok())
        .is_some_and(|a| a.ip().is_loopback() && a.port() != 0);
    if !loopback || bucket != "namespace-benchmark" || !a[2].starts_with("minio-namespace-") {
        return Err("only disposable loopback benchmark volumes allowed".into());
    }
    let count: usize = a[3].parse()?;
    let background: usize = a[4].parse()?;
    let size: usize = a[5].parse()?;
    if count > 50000 || background > 50000 || size > 65536 {
        return Err("seed bounds".into());
    }
    let cache = PathBuf::from(&a[6]);
    std::fs::create_dir_all(&cache)?;
    let connection = Connection::new(ConnectionConfig {
        bucket,
        region: "us-east-1".into(),
        endpoint_url: Some(endpoint),
        force_path_style: true,
        timeout: Duration::from_secs(120),
    })?;
    let password = std::fs::read(a[1].as_str())?;
    let password = password.strip_suffix(b"\n").unwrap_or(&password);
    let v = Volume::open(
        connection,
        a[2].clone(),
        password,
        None,
        WriterPolicy {
            parallelism: 2,
            ..Default::default()
        },
    )
    .await?;
    for (dir, count, size) in [("target", count, size), ("background", background, 0)] {
        let parent = v.create(v.root, dir, inode::DIRECTORY).await?.body.id;
        let payload = vec![73; size];
        for start in (0..count).step_by(64) {
            let names: Vec<_> = (start..(start + 64).min(count))
                .map(|i| format!("file-{i:05}.png"))
                .collect();
            v.create_files_batch(parent, &names, &payload, &cache)
                .await?;
        }
    }
    println!("Seeded disposable directory workload");
    Ok(())
}
