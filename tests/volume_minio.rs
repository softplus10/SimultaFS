//! Requires a disposable S3 bucket. Run explicitly with --ignored --test-threads=1.
use simultafs::volume::{GcPolicy, WriterPolicy};
use simultafs::{
    crypto,
    format::{
        directory::{Directory, Entry},
        inode,
    },
    storage::s3::{Connection, ConnectionConfig, PutResult},
    volume::{Error, Volume},
};
use std::{sync::Arc, time::Duration};
fn connection() -> Connection {
    Connection::new(ConnectionConfig {
        bucket: std::env::var("S3_BUCKET").unwrap(),
        region: "us-east-1".into(),
        endpoint_url: Some(std::env::var("S3_ENDPOINT_URL").unwrap()),
        force_path_style: true,
        timeout: Duration::from_secs(60),
    })
    .unwrap()
}
fn prefix() -> String {
    format!(
        "test-{:x}/",
        u128::from_le_bytes(crypto::random_array().unwrap())
    )
}

// Move the authenticated clock back on the disposable volume. Let real
// orphan GC issue the next epoch and leave the second tick due for used GC.
// This keeps zero-retention deletion tests independent of wall-clock sleeps.
async fn age_uploads(c: &Connection, v: &Volume, prefix: &str, password: &[u8]) {
    use simultafs::{
        crypto::{kdf, objects},
        format::{header, namespace},
    };
    let header = header::Header::decode(
        &c.get(&format!("{prefix}header"), header::MAX_SIZE)
            .await
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    let unlocked = objects::unlock_header(&header, password, &header.keyslots[0].id).unwrap();
    let fs = header.filesystem_id;
    let key = kdf::derive(&unlocked.master_key, &fs, kdf::Purpose::Namespace).unwrap();
    let name = format!("{prefix}namespace/root");
    for step in 0..2 {
        let obj = c
            .get(&name, namespace::MAX_ROOT + 1024)
            .await
            .unwrap()
            .unwrap();
        let plain = namespace::open(&key, &fs, &name, &obj.bytes, true).unwrap();
        let mut root = namespace::Root::decode(&plain).unwrap();
        // Age allocation and all outstanding grace periods on the disposable volume.
        for (i, t) in root.gc.retired_at.iter_mut().enumerate() {
            *t = i as u64 * 60;
        }
        root.gc.epoch_started = root.gc.retired_at.last().copied().unwrap_or(0);
        root.gc.control += 1;
        let bytes = namespace::seal(
            &key,
            &fs,
            &name,
            &header.protected.algorithm,
            &root.encode().unwrap(),
            true,
        )
        .unwrap();
        assert!(matches!(
            c.put(&name, bytes, Some(&obj.etag)).await.unwrap(),
            PutResult::Applied(_)
        ));
        if step == 0 {
            assert_eq!(v.collect_orphans(true).await.unwrap().expired_logs, 0);
        }
    }
}

async fn format_online_gc_volume(
    store: impl Into<Arc<dyn simultafs::storage::ObjectStore>>,
    prefix: String,
    password: &[u8],
    writer: WriterPolicy,
    interval_seconds: u64,
) -> Arc<Volume> {
    Volume::format_with_metadata_and_gc_policy(
        store,
        prefix,
        password,
        writer,
        simultafs::format::metadata::Metadata::new(0, 0, 0o755),
        GcPolicy {
            interval_seconds,
            retention_seconds: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn online_gc_shared_pack_snapshots_and_open_unlinked_files() {
    use simultafs::volume::SnapshotOptions;
    let c = connection();
    let prefix = prefix();
    let v = format_online_gc_volume(
        c.clone(),
        prefix.clone(),
        b"online gc",
        WriterPolicy::default(),
        0,
    )
    .await;
    let cache = std::env::temp_dir().join(format!(
        "simultafs-online-gc-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap()).simple()
    ));
    std::fs::create_dir(&cache).unwrap();
    let id = v
        .create(v.root, "owner", inode::FILE)
        .await
        .unwrap()
        .body
        .id;
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    f.write(0, &vec![1; 8192]).await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    let shared = c
        .list_page(&format!("{prefix}packs/"), None)
        .await
        .unwrap()
        .objects;
    assert_eq!(shared.len(), 1);
    let clone = v.clone_file(id, v.root, "clone").await.unwrap().body.id;
    let snapshot = v
        .create_snapshot("before", SnapshotOptions::default())
        .await
        .unwrap();
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    f.write(0, &vec![2; 8192]).await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    let mut open = v.file(v.load(clone).await.unwrap(), &cache).unwrap();
    v.unlink(v.root, "clone").await.unwrap();
    age_uploads(&c, &v, &prefix, b"online gc").await;
    v.collect_garbage_online(true).await.unwrap();
    assert_eq!(open.read(0, 8192).await.unwrap(), vec![1; 8192]);
    drop(open);
    v.collect_garbage_online(true).await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(c.get(&shared[0].key, 10000).await.unwrap().is_some());
    let saved = v.open_snapshot(snapshot.id).await.unwrap();
    let mut sf = saved.file(saved.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(sf.read(0, 8192).await.unwrap(), vec![1; 8192]);
    drop(sf);
    drop(saved);
    v.delete_snapshot(snapshot.id, SnapshotOptions::default())
        .await
        .unwrap();
    let report = v.collect_garbage_online(true).await.unwrap();
    assert!(report.deleted_objects > 0);
    assert!(c.get(&shared[0].key, 10000).await.unwrap().is_none());
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(f.read(0, 8192).await.unwrap(), vec![2; 8192]);
    drop(f);
    eprintln!("online GC MinIO shared/snapshot report: {report:?}");
    std::fs::remove_dir_all(cache).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn online_gc_runs_with_an_independent_minio_writer() {
    let c = connection();
    let prefix = prefix();
    let v = format_online_gc_volume(
        c.clone(),
        prefix.clone(),
        b"online concurrency",
        WriterPolicy::default(),
        0,
    )
    .await;
    let id = v
        .create(v.root, "stable", inode::FILE)
        .await
        .unwrap()
        .body
        .id;
    let cache = std::env::temp_dir().join(format!(
        "simultafs-online-race-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap()).simple()
    ));
    std::fs::create_dir(&cache).unwrap();
    for byte in [5, 6] {
        let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
        f.write(0, &vec![byte; 4096]).await.unwrap();
        f.commit().await.unwrap();
    }
    let writer = Volume::open(
        c.clone(),
        prefix.clone(),
        b"online concurrency",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let task = tokio::spawn(async move {
        for i in 0..32 {
            writer
                .create(writer.root, &format!("concurrent-{i:03}"), inode::FILE)
                .await
                .unwrap();
        }
        writer
    });
    // Continuous writers may exhaust one planning budget. Retrying is safe:
    // every actual deletion already has a persistent fenced manifest.
    let first = v.collect_garbage_online(true).await;
    let writer = task.await.unwrap();
    // Either client can take over immediately, even if the first scan stopped.
    // Both must tolerate losing a checkpoint or manifest completion race.
    let (second, peer) = tokio::join!(
        v.collect_garbage_online(true),
        writer.collect_garbage_online(true)
    );
    let second = second.unwrap();
    peer.unwrap();
    assert_eq!(v.list(v.root).await.unwrap().len(), 33);
    assert_eq!(writer.list(writer.root).await.unwrap().len(), 33);
    let mut f = writer.file(writer.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(f.read(0, 4096).await.unwrap(), vec![6; 4096]);
    drop(f);
    eprintln!("online GC concurrent MinIO first={first:?}; final={second:?}");
    std::fs::remove_dir_all(cache).unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn online_gc_reopens_a_durable_manifest_after_delete_failure() {
    use simultafs::storage::{
        BoxFuture, ObjectStore,
        s3::{ConnectionError, ObjectPage, StoredObject},
    };
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Interrupt {
        c: Connection,
        fail: AtomicBool,
    }
    impl ObjectStore for Interrupt {
        fn root_cas_conflicts_are_definitive(&self) -> bool {
            true
        }
        fn get<'a>(
            &'a self,
            k: &'a str,
            n: usize,
        ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
            Box::pin(self.c.get(k, n))
        }
        fn get_data_range<'a>(
            &'a self,
            k: &'a str,
            o: u64,
            n: usize,
        ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
            Box::pin(self.c.get_data_range(k, o, n))
        }
        fn put<'a>(
            &'a self,
            k: &'a str,
            b: Vec<u8>,
            e: Option<&'a str>,
        ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
            Box::pin(self.c.put(k, b, e))
        }
        fn head_etag<'a>(&'a self, k: &'a str) -> BoxFuture<'a, Result<String, ConnectionError>> {
            Box::pin(self.c.head_etag(k))
        }
        fn delete<'a>(&'a self, k: &'a str) -> BoxFuture<'a, Result<(), ConnectionError>> {
            Box::pin(async move {
                if self.fail.load(Ordering::SeqCst) {
                    return Err("injected interrupted GC DELETE".into());
                }
                self.c.delete(k).await
            })
        }
        fn delete_checked<'a>(
            &'a self,
            k: &'a str,
            e: &'a str,
        ) -> BoxFuture<'a, Result<(), ConnectionError>> {
            Box::pin(self.c.delete_checked(k, e))
        }
        fn list_page<'a>(
            &'a self,
            k: &'a str,
            t: Option<&'a str>,
        ) -> BoxFuture<'a, Result<ObjectPage, ConnectionError>> {
            Box::pin(self.c.list_page(k, t))
        }
    }
    let c = connection();
    let prefix = prefix();
    let interrupted = Arc::new(Interrupt {
        c: c.clone(),
        fail: AtomicBool::new(false),
    });
    let store: Arc<dyn ObjectStore> = interrupted.clone();
    let v = format_online_gc_volume(
        store,
        prefix.clone(),
        b"durable GC",
        WriterPolicy::default(),
        0,
    )
    .await;
    let cache = std::env::temp_dir().join(format!(
        "simultafs-gc-reopen-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap()).simple()
    ));
    std::fs::create_dir(&cache).unwrap();
    let id = v.create(v.root, "file", inode::FILE).await.unwrap().body.id;
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    f.write(0, &vec![7; 8192]).await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    let old = c
        .list_page(&format!("{prefix}packs/"), None)
        .await
        .unwrap()
        .objects;
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    f.write(0, &vec![8; 8192]).await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    age_uploads(&c, &v, &prefix, b"durable GC").await;
    interrupted.fail.store(true, Ordering::SeqCst);
    assert!(v.collect_garbage_online(true).await.is_err());
    v.create(v.root, "survivor", inode::FILE).await.unwrap();
    drop(v); // Lose every in-memory collector object; keep only real S3 state.
    let v = Volume::open(
        c.clone(),
        prefix,
        b"durable GC",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let report = v.collect_garbage_online(true).await.unwrap();
    assert!(report.resumed_deletions > 0);
    assert!(c.get(&old[0].key, 10000).await.unwrap().is_none());
    assert!(v.lookup(v.root, "survivor").await.unwrap().is_some());
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(f.read(0, 8192).await.unwrap(), vec![8; 8192]);
    drop(f);
    eprintln!("online GC MinIO reopened manifest: {report:?}");
    std::fs::remove_dir_all(cache).unwrap();
}
#[test]
fn directory_payload_validates_names_order_and_framing() {
    let d = Directory {
        entries: vec![Entry {
            name: "hello".into(),
            id: [1; 16],
            kind: inode::FILE,
        }],
    };
    assert_eq!(Directory::decode(&d.encode().unwrap()).unwrap(), d);
    for name in ["", "..", "x/y", "a\0b"] {
        let invalid = Directory {
            entries: vec![Entry {
                name: name.into(),
                ..d.entries[0].clone()
            }],
        };
        assert!(invalid.encode().is_err());
    }
    for end in 0..d.encode().unwrap().len() {
        assert!(Directory::decode(&d.encode().unwrap()[..end]).is_err());
    }
}
#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn conditional_put_rejects_stale_versions() {
    let c = connection();
    let key = format!("{}object", prefix());
    let PutResult::Applied(first) = c.put(&key, vec![1], None).await.unwrap() else {
        panic!()
    };
    assert!(matches!(
        c.put(&key, vec![2], None).await.unwrap(),
        PutResult::Conflict
    ));
    let PutResult::Applied(_) = c.put(&key, vec![2], Some(&first)).await.unwrap() else {
        panic!()
    };
    assert!(matches!(
        c.put(&key, vec![3], Some(&first)).await.unwrap(),
        PutResult::Conflict
    ));
    assert_eq!(c.get(&key, 1).await.unwrap().unwrap().bytes, vec![2]);
    assert!(c.get(&key, 0).await.is_err());
}

#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn offline_gc_reports_sweeps_and_preserves_live_data() {
    use simultafs::volume::GcOptions;
    let c = connection();
    let prefix = prefix();
    let volume = Volume::format(
        c.clone(),
        prefix.clone(),
        b"gc integration",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 4,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let loaded = volume
        .create(volume.root, "live", inode::FILE)
        .await
        .unwrap();
    let id = loaded.body.id;
    let cache = std::env::temp_dir().join(format!("simultafs-gc-{}", std::process::id()));
    let mut file = volume.file(loaded, &cache).unwrap();
    file.write(0, &vec![7; 150_000]).await.unwrap();
    file.commit().await.unwrap();
    drop(file);
    let unused = format!("{prefix}packs/{}", "c".repeat(32));
    let PutResult::Applied(old) = c.put(&unused, vec![1], None).await.unwrap() else {
        panic!()
    };
    let PutResult::Applied(_) = c.put(&unused, vec![2], Some(&old)).await.unwrap() else {
        panic!()
    };
    assert!(c.delete_checked(&unused, &old).await.is_err());
    assert_eq!(c.get(&unused, 1).await.unwrap().unwrap().bytes, vec![2]);
    let report = volume.collect_garbage(GcOptions::default()).await.unwrap();
    assert_eq!(report.unreferenced_objects, 1);
    assert_eq!(report.deleted_objects, 0);
    assert_eq!(report.logical_file_bytes, 150_000);
    let report = volume
        .collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(report.deleted_objects, 1);
    assert!(c.get(&unused, 1).await.unwrap().is_none());
    assert_eq!(
        volume
            .collect_garbage(GcOptions::default())
            .await
            .unwrap()
            .unreferenced_objects,
        0
    );
    let mut file = volume.file(volume.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(file.read(0, 150_000).await.unwrap(), vec![7; 150_000]);
    drop(file);
    // Ordinary deletion remains idempotent for already missing objects.
    c.delete(&unused).await.unwrap();
    std::fs::remove_dir(cache).unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn persistence_cow_sparse_truncate_conflicts_and_directory_merge() {
    let c = connection();
    let prefix = prefix();
    let password = b"integration password";
    let volume = Volume::format(
        c.clone(),
        prefix.clone(),
        password,
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 4,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    assert!(
        Volume::format(
            c.clone(),
            prefix.clone(),
            password,
            WriterPolicy {
                chunk_size: 128 * 1024,
                parallelism: 4,
                ..WriterPolicy::default()
            }
        )
        .await
        .is_err()
    );
    assert!(
        Volume::open(
            c.clone(),
            prefix.clone(),
            b"wrong",
            None,
            WriterPolicy {
                chunk_size: 128 * 1024,
                parallelism: 4,
                ..WriterPolicy::default()
            }
        )
        .await
        .is_err()
    );
    let cache = std::env::temp_dir().join(format!("simultafs-test-{}", std::process::id()));
    let loaded = volume
        .create(volume.root, "data", inode::FILE)
        .await
        .unwrap();
    let id = loaded.body.id;
    let mut file = volume.file(loaded, &cache).unwrap();
    let plain: Vec<u8> = (0..400_000).map(|i| (i % 251) as u8).collect();
    file.write(0, &plain).await.unwrap();
    file.commit().await.unwrap();
    drop(file);
    // New client uses a different write policy. Stored chunks remain variable-sized.
    let other = Volume::open(
        c.clone(),
        prefix.clone(),
        password,
        None,
        WriterPolicy {
            chunk_size: 256 * 1024,
            parallelism: 4,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let mut reader = other.file(other.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(reader.read(0, plain.len()).await.unwrap(), plain);
    reader.write(140_000, b"changed").await.unwrap();
    reader.commit().await.unwrap();
    let mut expected = plain.clone();
    expected[140_000..140_007].copy_from_slice(b"changed");
    assert_eq!(reader.read(0, expected.len()).await.unwrap(), expected);
    reader.resize(10).unwrap();
    reader.resize(400_000).unwrap();
    reader.commit().await.unwrap();
    let got = reader.read(0, 400_000).await.unwrap();
    assert_eq!(&got[..10], &plain[..10]);
    assert!(got[10..].iter().all(|&b| b == 0));
    reader.write(700_000, b"tail").await.unwrap();
    reader.commit().await.unwrap();
    assert_eq!(
        reader.read(699_990, 14).await.unwrap(),
        [vec![0; 10], b"tail".to_vec()].concat()
    );
    reader.resize(0).unwrap();
    reader.commit().await.unwrap();
    assert_eq!(other.load(id).await.unwrap().body.size().unwrap(), 0);
    let mut a = volume.file(volume.load(id).await.unwrap(), &cache).unwrap();
    let mut b = other.file(other.load(id).await.unwrap(), &cache).unwrap();
    a.write(0, b"winner").await.unwrap();
    b.write(0, b"loser").await.unwrap();
    a.commit().await.unwrap();
    assert!(matches!(b.commit().await, Err(Error::Conflict)));
    let mut latest = volume.file(volume.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(latest.read(0, 6).await.unwrap(), b"winner");
    let mut jobs = tokio::task::JoinSet::new();
    for client in 0..3 {
        let volume = Arc::clone(&volume);
        jobs.spawn(async move {
            for i in 0..10 {
                volume
                    .create(volume.root, &format!("client-{client}-{i}"), inode::FILE)
                    .await?;
            }
            Ok::<_, Error>(())
        });
    }
    while let Some(result) = jobs.join_next().await {
        result.unwrap().unwrap();
    }
    assert_eq!(volume.list(volume.root).await.unwrap().len(), 31);
    volume.unlink(volume.root, "data").await.unwrap();
    assert_eq!(volume.list(volume.root).await.unwrap().len(), 30);
    // Unlinked inode survives for existing readers; reclamation is deferred.
    assert!(volume.load(id).await.is_ok());
    let logical = volume.inode_name(&volume.root).unwrap();
    let route = logical.strip_prefix(&prefix).unwrap();
    let physical_name = crypto::naming::route_hmac(route).unwrap();
    assert!(!physical_name.contains("~inode:"));
    let pages = c
        .list_page(&format!("{prefix}namespace/data/"), None)
        .await
        .unwrap();
    assert!(pages.objects.iter().all(|o| !o.key.contains(physical_name)));
    assert!(!pages.objects.is_empty());
    for revision in pages.objects {
        let root = c
            .get(&revision.key, inode::MAX_INODE_SIZE)
            .await
            .unwrap()
            .unwrap();
        assert!(!root.bytes.windows(8).any(|w| w == b"client-0"));
    }
    std::fs::remove_dir(cache).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn partial_fsync_append_keeps_previously_committed_chunk_references() {
    let volume = Volume::format(
        connection(),
        prefix(),
        b"append test",
        WriterPolicy {
            parallelism: 4,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let cache = std::env::temp_dir().join(format!("simultafs-append-{}", std::process::id()));
    let loaded = volume
        .create(volume.root, "append", inode::FILE)
        .await
        .unwrap();
    let id = loaded.body.id;
    let mut file = volume.file(loaded, &cache).unwrap();
    let first = vec![1; 3 * 1024 * 1024];
    file.write(0, &first).await.unwrap();
    assert_eq!(volume.load(id).await.unwrap().body.size().unwrap(), 0);
    file.commit().await.unwrap();
    let inode::InodeContent::Chunks(before) = volume.load(id).await.unwrap().body.content else {
        panic!()
    };
    assert_eq!(before.extents[0].len, 3 * 1024 * 1024);
    let second = vec![2; 2 * 1024 * 1024];
    file.write(first.len() as u64, &second).await.unwrap();
    assert_eq!(
        volume.load(id).await.unwrap().body.size().unwrap(),
        first.len() as u64
    );
    file.commit().await.unwrap();
    let inode::InodeContent::Chunks(after) = volume.load(id).await.unwrap().body.content else {
        panic!()
    };
    assert_eq!(&after.extents[..before.extents.len()], &before.extents);
    assert_eq!(after.extents[1].len, 2 * 1024 * 1024);
    let mut reader = volume.file(volume.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(
        reader.read(0, first.len() + second.len()).await.unwrap(),
        [first, second].concat()
    );
    std::fs::remove_dir(cache).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn three_clients_merge_disjoint_slices_and_validate_reader_snapshot() {
    let c = connection();
    let prefix = prefix();
    let password = b"merge test";
    let first = Volume::format(
        c.clone(),
        prefix.clone(),
        password,
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 4,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let second = Volume::open(
        c.clone(),
        prefix.clone(),
        password,
        None,
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 4,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let third = Volume::open(
        c,
        prefix,
        password,
        None,
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 4,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let cache = std::env::temp_dir().join(format!("simultafs-merge-{}", std::process::id()));
    let loaded = first
        .create(first.root, "shared", inode::FILE)
        .await
        .unwrap();
    let id = loaded.body.id;
    let mut original = first.file(loaded, &cache).unwrap();
    original.write(0, &vec![0; 400_000]).await.unwrap();
    original.commit().await.unwrap();
    let snapshot = third.load(id).await.unwrap();
    let mut reader = third.file(snapshot.clone(), &cache).unwrap();
    let pins = simultafs::volume::inode_cache::InodeCache::new(third.clone());
    pins.pin(&snapshot);
    let mut a = first.file(first.load(id).await.unwrap(), &cache).unwrap();
    let mut b = second.file(second.load(id).await.unwrap(), &cache).unwrap();
    a.write(100, b"first").await.unwrap();
    b.write(200, b"second").await.unwrap();
    a.commit().await.unwrap();
    b.commit().await.unwrap();
    pins.poll_once().await;
    assert!(pins.latest(id).unwrap().body.generation > snapshot.body.generation);
    // Partial references keep the original object live, so a pinned snapshot
    // remains readable until explicitly validating its inode generation.
    assert_eq!(reader.read(100, 5).await.unwrap(), vec![0; 5]);
    reader.validate_open().await.unwrap();
    assert_eq!(reader.read(100, 5).await.unwrap(), b"first");
    assert_eq!(reader.read(200, 6).await.unwrap(), b"second");
    let mut fresh = third.file(third.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(fresh.read(100, 5).await.unwrap(), b"first");
    assert_eq!(fresh.read(200, 6).await.unwrap(), b"second");
    let mut a = first.file(first.load(id).await.unwrap(), &cache).unwrap();
    let mut b = second.file(second.load(id).await.unwrap(), &cache).unwrap();
    a.write(a.size, b"late").await.unwrap();
    b.write(b.size, b"early").await.unwrap();
    b.commit().await.unwrap();
    assert!(matches!(a.commit().await, Err(Error::Conflict)));
    pins.unpin(id);
    std::fs::remove_dir(cache).unwrap();
}

#[test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
fn key_administration_cli_roundtrip_and_private_header_backups() {
    use std::{
        fs,
        io::Write,
        os::unix::fs::{OpenOptionsExt, PermissionsExt},
        process::{Command, Output},
    };
    let directory = std::env::temp_dir().join(format!(
        "simultafs-key-cli-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap())
    ));
    fs::create_dir(&directory).unwrap();
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    struct Cleanup(std::path::PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let _cleanup = Cleanup(directory.clone());
    for (name, password) in [
        ("one", b"one".as_slice()),
        ("two", b"two"),
        ("three", b"three"),
    ] {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join(name))
            .unwrap();
        file.write_all(password).unwrap();
    }
    let prefix = prefix();
    let call = |command: &str, args: &[&str]| -> Output {
        Command::new(env!("CARGO_BIN_EXE_simultafs"))
            .arg(command)
            .args(["--prefix", &prefix])
            .args(args)
            .current_dir(&directory)
            .env("RUST_LOG", "off")
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap()
    };
    let success = |output: Output| -> String {
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let value = |output: &str, label: &str| -> String {
        output
            .lines()
            .find_map(|line| line.strip_prefix(label))
            .unwrap()
            .to_owned()
    };
    success(call("format", &["--password-file", "one"]));
    let info = success(call("inspect", &[]));
    assert!(info.contains("NOT VERIFIED"));
    let first = value(&info, "Slot UUID: ");
    let id = value(&info, "Volume ID: ");
    assert_eq!(success(call("inspect", &["--id-only"])).trim(), id);
    success(call("inspect", &["--verify", "--password-file", "one"]));
    success(call("header-backup", &["--output", "header.backup"]));
    let backup_path = directory.join("header.backup");
    assert_eq!(
        fs::metadata(&backup_path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let backup = fs::read(&backup_path).unwrap();
    assert!(
        !call("header-backup", &["--output", "header.backup"])
            .status
            .success()
    );
    assert_eq!(fs::read(&backup_path).unwrap(), backup);
    let added = success(call(
        "add-key",
        &["--password-file", "one", "--new-password-file", "two"],
    ));
    let second = value(&added, "Added keyslot: ");
    assert!(
        !call("inspect", &["--verify", "--password-file", "two"])
            .status
            .success()
    );
    success(call(
        "inspect",
        &["--verify", "--slot", &second, "--password-file", "two"],
    ));
    assert!(
        !call(
            "inspect",
            &["--verify", "--slot", "invalid", "--password-file", "two"]
        )
        .status
        .success()
    );
    success(call(
        "change-key",
        &[
            "--slot",
            &second,
            "--password-file",
            "two",
            "--new-password-file",
            "three",
        ],
    ));
    assert!(
        !call(
            "inspect",
            &["--verify", "--slot", &second, "--password-file", "two"]
        )
        .status
        .success()
    );
    assert!(
        !call(
            "remove-key",
            &[
                "--slot",
                &first,
                "--target-slot",
                &first,
                "--password-file",
                "one"
            ]
        )
        .status
        .success()
    );
    success(call(
        "remove-key",
        &[
            "--slot",
            &second,
            "--target-slot",
            &first,
            "--password-file",
            "three",
        ],
    ));
    success(call("inspect", &["--verify", "--password-file", "three"]));
    assert!(
        !call(
            "remove-key",
            &["--target-slot", &second, "--password-file", "three"]
        )
        .status
        .success()
    );
    let info = success(call("inspect", &[]));
    let etag = value(&info, "ETag: ");
    assert!(
        !call(
            "header-restore",
            &[
                "--input",
                "header.backup",
                "--expected-id",
                &id,
                "--expected-etag",
                &etag,
                "--password-file",
                "one"
            ]
        )
        .status
        .success()
    );
    assert!(
        !call(
            "header-restore",
            &[
                "--input",
                "header.backup",
                "--expected-id",
                &id,
                "--offline",
                "--password-file",
                "one"
            ]
        )
        .status
        .success()
    );
    success(call(
        "header-restore",
        &[
            "--input",
            "header.backup",
            "--expected-id",
            &id,
            "--expected-etag",
            &etag,
            "--offline",
            "--password-file",
            "one",
        ],
    ));
    success(call("inspect", &["--verify", "--password-file", "one"]));
    assert!(
        !call("inspect", &["--verify", "--password-file", "three"])
            .status
            .success()
    );
    success(call("header-backup", &["--output", "restored.backup"]));
    assert_eq!(fs::read(directory.join("restored.backup")).unwrap(), backup);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn atomic_namespace_independent_clients_keep_all_creates_and_prevent_move_cycles() {
    check_independent_namespace_clients(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn common_commit_queues_preserve_independent_clients_and_prevent_move_cycles() {
    check_independent_namespace_clients(true).await;
}

async fn check_independent_namespace_clients(common_queue: bool) {
    let prefix = prefix();
    let writer = WriterPolicy::default();
    let a = Volume::format(connection(), prefix.clone(), b"atomic namespace", writer)
        .await
        .unwrap();
    let b = Volume::open(connection(), prefix, b"atomic namespace", None, writer)
        .await
        .unwrap();
    let mut workers = Vec::new();
    if common_queue {
        for volume in [&a, &b] {
            let queue = volume.enable_commit_queue().unwrap();
            workers.push((queue.clone(), tokio::spawn(queue.run())));
        }
    }
    let (left, right) = tokio::join!(
        a.create(a.root, "left", inode::DIRECTORY),
        b.create(b.root, "right", inode::DIRECTORY)
    );
    let left = left.unwrap().body.id;
    let right = right.unwrap().body.id;
    assert_eq!(a.list(a.root).await.unwrap().len(), 2);
    assert_eq!(b.load(b.root).await.unwrap().body.nlink, 4);
    let (x, y) = tokio::join!(
        a.rename(a.root, "left", right, "left", false),
        b.rename(b.root, "right", left, "right", false)
    );
    assert_eq!(usize::from(x.is_ok()) + usize::from(y.is_ok()), 1);
    assert_eq!(a.list(a.root).await.unwrap().len(), 1);
    assert_eq!(b.list(b.root).await.unwrap().len(), 1);
    assert_eq!(a.load(a.root).await.unwrap().body.nlink, 3);
    let (x, y) = tokio::join!(
        a.create(a.root, "same", inode::DIRECTORY),
        b.create(b.root, "same", inode::DIRECTORY)
    );
    assert_eq!(usize::from(x.is_ok()) + usize::from(y.is_ok()), 1);
    assert_eq!(a.list(a.root).await.unwrap(), b.list(b.root).await.unwrap());
    for (queue, worker) in workers {
        queue.shutdown().await;
        worker.await.unwrap();
    }
}

#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn online_snapshots_keep_old_and_shared_versions_through_offline_gc() {
    use simultafs::volume::{GcOptions, SnapshotOptions};
    let c = connection();
    let volume = Volume::format(c, prefix(), b"online snapshots", WriterPolicy::default())
        .await
        .unwrap();
    let loaded = volume
        .create(volume.root, "file", inode::FILE)
        .await
        .unwrap();
    let id = loaded.body.id;
    let cache = std::env::temp_dir().join(format!(
        "simultafs-online-snapshots-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap())
    ));
    std::fs::create_dir_all(&cache).unwrap();
    let mut file = volume.file(loaded, &cache).unwrap();
    file.write(0, &vec![3; 150_000]).await.unwrap();
    file.commit().await.unwrap();
    drop(file);
    let old = volume
        .create_snapshot("old", SnapshotOptions::default())
        .await
        .unwrap();
    let mut file = volume.file(volume.load(id).await.unwrap(), &cache).unwrap();
    file.write(0, &vec![7; 150_000]).await.unwrap();
    file.commit().await.unwrap();
    drop(file);
    let new = volume
        .create_snapshot("new", SnapshotOptions::default())
        .await
        .unwrap();
    volume.unlink(volume.root, "file").await.unwrap();
    let gc = GcOptions {
        delete: true,
        ..Default::default()
    };
    volume.collect_garbage(gc).await.unwrap();
    for (info, byte) in [(&old, 3), (&new, 7)] {
        let view = volume.open_snapshot(info.id).await.unwrap();
        let mut file = view.file(view.load(id).await.unwrap(), &cache).unwrap();
        assert_eq!(file.read(0, 150_000).await.unwrap(), vec![byte; 150_000]);
    }
    volume
        .delete_snapshot(old.id, SnapshotOptions::default())
        .await
        .unwrap();
    volume.collect_garbage(gc).await.unwrap();
    let view = volume.open_snapshot(new.id).await.unwrap();
    let mut file = view.file(view.load(id).await.unwrap(), &cache).unwrap();
    assert_eq!(file.read(0, 4).await.unwrap(), vec![7; 4]);
    drop(file);
    drop(view);
    volume
        .delete_snapshot(new.id, SnapshotOptions::default())
        .await
        .unwrap();
    volume.collect_garbage(gc).await.unwrap();
    assert!(volume.list_snapshots().await.unwrap().is_empty());
    std::fs::remove_dir_all(&cache).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn snapshots_rebase_while_independent_clients_continuously_publish_metadata() {
    use simultafs::volume::{GcOptions, MetadataUpdate, SnapshotOptions};
    let c = connection();
    let prefix = prefix();
    let volume = Volume::format(
        c.clone(),
        prefix.clone(),
        b"snapshot rebase",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let writer = Volume::open(
        c.clone(),
        prefix.clone(),
        b"snapshot rebase",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let observer = Volume::open(
        c.clone(),
        prefix.clone(),
        b"snapshot rebase",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let id = volume
        .create(volume.root, "file", inode::FILE)
        .await
        .unwrap()
        .body
        .id;
    let started = Arc::new(tokio::sync::Barrier::new(2));
    let writing = {
        let started = started.clone();
        tokio::spawn(async move {
            started.wait().await;
            for index in 1..=120 {
                writer
                    .update_metadata(
                        id,
                        &MetadataUpdate {
                            uid: Some(index),
                            gid: Some(index),
                            ..Default::default()
                        },
                        (0, 0),
                    )
                    .await
                    .unwrap();
            }
        })
    };
    started.wait().await;
    let mut saved = Vec::new();
    for index in 0..12 {
        let info = volume
            .create_snapshot(&format!("capture-{index:02}"), SnapshotOptions::default())
            .await
            .unwrap();
        let snapshot = observer.open_snapshot(info.id).await.unwrap();
        let loaded = snapshot.load(id).await.unwrap();
        assert_eq!(loaded.body.metadata.uid, loaded.body.metadata.gid);
        saved.push((info, loaded.body));
    }
    assert!(
        saved.iter().any(|(_, body)| body.metadata.uid < 120),
        "capture must overlap the writer rather than only run after it finishes"
    );
    writing.await.unwrap();
    // Offline maintenance fences every previous registration. Reopen readers.
    drop(observer);
    volume
        .collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let observer = Volume::open(c, prefix, b"snapshot rebase", None, WriterPolicy::default())
        .await
        .unwrap();
    for (info, body) in saved {
        let view = observer.open_snapshot(info.id).await.unwrap();
        assert_eq!(view.load(id).await.unwrap().body, body);
    }
    assert_eq!(volume.load(id).await.unwrap().body.metadata.uid, 120);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn gc_reclaims_over_100k_retired_objects_with_more_than_4096_live_inodes() {
    use simultafs::volume::{GcOptions, SnapshotOptions};
    let c = connection();
    let prefix = prefix();
    let volume = Volume::format(
        c.clone(),
        prefix.clone(),
        b"large gc",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    // Seed a valid large tree in bounded namespace transactions. Individual
    // create/CAS contention is tested separately; this fixture exercises GC scale.
    use simultafs::{
        crypto::{SecretKey, encryption, kdf, naming, objects},
        format::{header::Header, metadata::Metadata},
        storage::{ObjectStore, namespace::NamespaceStore},
    };
    let header = Header::decode(
        &c.get(
            &format!("{prefix}header"),
            simultafs::format::header::MAX_SIZE,
        )
        .await
        .unwrap()
        .unwrap()
        .bytes,
    )
    .unwrap();
    let unlocked = objects::unlock_header(&header, b"large gc", &header.keyslots[0].id).unwrap();
    let fs = header.filesystem_id;
    let suite = encryption::algorithm(encryption::XCHACHA20_POLY1305).unwrap();
    let namespace = NamespaceStore::new(
        c.clone().into(),
        prefix.clone(),
        fs,
        kdf::derive(&unlocked.master_key, &fs, kdf::Purpose::Namespace).unwrap(),
        header.protected.algorithm.clone(),
    );
    let seal = |body: &inode::InodeBody, key: &SecretKey| {
        let name = format!(
            "{prefix}{}",
            naming::inode(&unlocked.config.naming, &fs, &body.id).unwrap()
        );
        let bytes = objects::seal_inode(&unlocked.master_key, key, &fs, &name, &suite, body)
            .unwrap()
            .encode()
            .unwrap();
        (volume.inode_name(&body.id).unwrap(), bytes)
    };
    let mut revisions = Vec::new();
    let mut parents = Vec::new();
    for group in 0..5 {
        let parent = crypto::random_uuid().unwrap();
        let mut entries = Vec::new();
        for index in 0..820 {
            let id = crypto::random_uuid().unwrap();
            entries.push(Entry {
                name: format!("file-{index:04}"),
                id,
                kind: inode::FILE,
            });
            let body = inode::InodeBody {
                id,
                kind: inode::FILE,
                generation: 0,
                content: inode::InodeContent::Inline(vec![]),
                metadata: Metadata::default(),
                deleted: false,
                nlink: 1,
                mutations: vec![],
                xattrs: Default::default(),
                access_acl: None,
                default_acl: None,
                writeback_receipt: None,
                extensions: vec![],
            };
            revisions.push(seal(&body, &SecretKey::generate().unwrap()));
        }
        let body = inode::InodeBody {
            id: parent,
            kind: inode::DIRECTORY,
            generation: 0,
            content: inode::InodeContent::Inline(Directory { entries }.encode().unwrap()),
            metadata: Metadata::new(0, 0, 0o755),
            deleted: false,
            nlink: 2,
            mutations: vec![],
            xattrs: Default::default(),
            access_acl: None,
            default_acl: None,
            writeback_receipt: None,
            extensions: vec![],
        };
        revisions.push(seal(&body, &SecretKey::generate().unwrap()));
        parents.push(Entry {
            name: format!("dir-{group}"),
            id: parent,
            kind: inode::DIRECTORY,
        });
    }
    for batch in revisions.chunks(500) {
        let transaction = namespace.begin().await.unwrap();
        for (name, bytes) in batch {
            transaction.put(name, bytes.clone(), None).await.unwrap();
        }
        assert!(namespace.commit(&transaction).await.unwrap());
    }
    let mut root = volume.load(volume.root).await.unwrap();
    root.body.content =
        inode::InodeContent::Inline(Directory { entries: parents }.encode().unwrap());
    root.body.nlink = 7;
    root.body.generation += 1;
    let (name, bytes) = seal(&root.body, &root.key);
    assert!(matches!(
        namespace.put(&name, bytes, Some(&root.etag)).await.unwrap(),
        PutResult::Applied(_)
    ));
    drop(root); // offline sweep requires every previous reader handle closed
    let snapshot = volume
        .create_snapshot("large", SnapshotOptions::default())
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let mut uploads = tokio::task::JoinSet::new();
    for index in 0..100_005 {
        let c = c.clone();
        let name = format!("{prefix}namespace/unpublished/{index:06}");
        uploads.spawn(async move {
            assert!(matches!(
                c.put_data(&name, vec![0], None).await.unwrap(),
                PutResult::Applied(_)
            ));
        });
        if uploads.len() >= 48 {
            uploads.join_next().await.unwrap().unwrap();
        }
    }
    while let Some(result) = uploads.join_next().await {
        result.unwrap();
    }
    let report = volume
        .collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(report.live_inodes, 4106);
    assert_eq!(report.snapshot_inodes, 4106);
    assert!(report.namespace_versions_deleted >= 100_005);
    assert!(
        c.list_page(&format!("{prefix}namespace/unpublished/"), None)
            .await
            .unwrap()
            .objects
            .is_empty()
    );
    let view = volume.open_snapshot(snapshot.id).await.unwrap();
    let directory = view.lookup(view.root(), "dir-4").await.unwrap().unwrap();
    assert_eq!(view.list(directory.id).await.unwrap().len(), 820);
    eprintln!(
        "large GC verified: live={}, snapshot={}, retired_deleted={}, elapsed={:?}",
        report.live_inodes,
        report.snapshot_inodes,
        report.namespace_versions_deleted,
        started.elapsed()
    );
}

#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn gc_prunes_more_than_1024_unreachable_logical_revisions_atomically() {
    use simultafs::{
        crypto::{kdf, objects},
        format::header::Header,
        storage::{ObjectStore, namespace::NamespaceStore},
        volume::{GcOptions, SnapshotOptions},
    };
    let c = connection();
    let prefix = prefix();
    let volume = Volume::format(
        c.clone(),
        prefix.clone(),
        b"logical prune",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let live = volume
        .create(volume.root, "live", inode::FILE)
        .await
        .unwrap()
        .body
        .id;
    let saved = volume
        .create_snapshot("live", SnapshotOptions::default())
        .await
        .unwrap();
    let header = Header::decode(
        &c.get(
            &format!("{prefix}header"),
            simultafs::format::header::MAX_SIZE,
        )
        .await
        .unwrap()
        .unwrap()
        .bytes,
    )
    .unwrap();
    let unlocked =
        objects::unlock_header(&header, b"logical prune", &header.keyslots[0].id).unwrap();
    let namespace = NamespaceStore::new(
        c.into(),
        prefix.clone(),
        header.filesystem_id,
        kdf::derive(
            &unlocked.master_key,
            &header.filesystem_id,
            kdf::Purpose::Namespace,
        )
        .unwrap(),
        header.protected.algorithm.clone(),
    );
    for batch in 0..3 {
        let transaction = namespace.begin().await.unwrap();
        for index in batch * 450..(batch + 1) * 450 {
            transaction
                .put(&format!("{prefix}{index:064x}"), vec![0], None)
                .await
                .unwrap();
        }
        assert!(namespace.commit(&transaction).await.unwrap());
    }
    let report = volume
        .collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(report.deleted_objects, 1350);
    assert_eq!(report.live_inodes, 2);
    let namespace = namespace.with_empty_caches(); // new registration after exclusive maintenance
    let scan = namespace.begin().await.unwrap();
    for index in 0..1350 {
        assert!(
            scan.get(&format!("{prefix}{index:064x}"), 1)
                .await
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(volume.load(live).await.unwrap().body.kind, inode::FILE);
    assert_eq!(
        volume
            .open_snapshot(saved.id)
            .await
            .unwrap()
            .load(live)
            .await
            .unwrap()
            .body
            .kind,
        inode::FILE
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn cached_metadata_keeps_concurrent_namespace_and_file_writes_atomic() {
    let c = connection();
    let prefix = prefix();
    let policy = WriterPolicy::default();
    let a = Volume::format(c.clone(), prefix.clone(), b"cached metadata", policy)
        .await
        .unwrap();
    let left = a
        .create(a.root, "left", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let right = a
        .create(a.root, "right", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let b = Volume::open(c.clone(), prefix.clone(), b"cached metadata", None, policy)
        .await
        .unwrap();
    let observer = Volume::open(c, prefix, b"cached metadata", None, policy)
        .await
        .unwrap();
    a.set_metadata_cache_ttl(Duration::from_secs(20)).unwrap();
    b.set_metadata_cache_ttl(Duration::from_secs(20)).unwrap();
    let qa = a.enable_commit_queue().unwrap();
    let qb = b.enable_commit_queue().unwrap();
    let wa = tokio::spawn(qa.clone().run());
    let wb = tokio::spawn(qb.clone().run());
    let mut jobs = tokio::task::JoinSet::new();
    for i in 0..16 {
        for (label, volume) in [('a', a.clone()), ('b', b.clone())] {
            jobs.spawn(async move {
                volume
                    .create(volume.root, &format!("{label}-{i}"), inode::FILE)
                    .await
            });
        }
    }
    while let Some(result) = jobs.join_next().await {
        result.unwrap().unwrap();
    }
    assert_eq!(observer.list(observer.root).await.unwrap().len(), 34);
    let (x, y) = tokio::join!(
        a.create(a.root, "same", inode::FILE),
        b.create(b.root, "same", inode::FILE)
    );
    assert_eq!(usize::from(x.is_ok()) + usize::from(y.is_ok()), 1);
    assert_eq!(observer.list(observer.root).await.unwrap().len(), 35);
    let (x, y) = tokio::join!(
        a.rename(a.root, "left", right, "left", false),
        b.rename(b.root, "right", left, "right", false)
    );
    assert_eq!(usize::from(x.is_ok()) + usize::from(y.is_ok()), 1);
    assert_eq!(observer.load(observer.root).await.unwrap().body.nlink, 3);
    let cache = std::env::temp_dir().join(format!(
        "simultafs-cached-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap())
    ));
    std::fs::create_dir_all(&cache).unwrap();
    let loaded = a.create(a.root, "data", inode::FILE).await.unwrap();
    let id = loaded.body.id;
    let mut seed = a.file(loaded, &cache).unwrap();
    seed.write(0, b"abcdefgh").await.unwrap();
    seed.commit().await.unwrap();
    let mut first = a.file(seed.base.clone(), &cache).unwrap();
    let mut second = b.file(seed.base.clone(), &cache).unwrap();
    first.write(0, b"AA").await.unwrap();
    second.write(6, b"ZZ").await.unwrap();
    let (x, y) = tokio::join!(first.commit(), second.commit());
    x.unwrap();
    y.unwrap();
    let mut reader = observer
        .file(observer.load(id).await.unwrap(), &cache)
        .unwrap();
    assert_eq!(reader.read(0, 8).await.unwrap(), b"AAcdefZZ");
    qa.shutdown().await;
    qb.shutdown().await;
    wa.await.unwrap();
    wb.await.unwrap();
    drop(reader);
    drop(first);
    drop(second);
    drop(seed);
    std::fs::remove_dir_all(cache).unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn canonical_revisions_rebase_across_root_collapse_without_reupload_and_survive_sweep() {
    use simultafs::{
        crypto::{SecretKey, encryption},
        storage::{ObjectStore, namespace::NamespaceStore},
    };
    let c = connection();
    let prefix = prefix();
    let n = NamespaceStore::new(
        c.clone().into(),
        prefix.clone(),
        [42; 16],
        SecretKey::from_bytes([7; 32]),
        encryption::algorithm(1).unwrap(),
    );
    n.initialize().await.unwrap();
    let seed = n.begin().await.unwrap();
    for i in 0..256 {
        seed.put(&format!("{prefix}k{i:04}"), vec![42; 8], None)
            .await
            .unwrap();
    }
    assert!(n.commit(&seed).await.unwrap());
    let snapshot_tree = n.begin().await.unwrap().capture_tree().unwrap();
    let frozen = n.frozen(snapshot_tree.clone());
    let writer = n.begin().await.unwrap();
    let key = format!("{prefix}k0255");
    let etag = writer.head_etag(&key).await.unwrap();
    writer.put(&key, vec![99; 8], Some(&etag)).await.unwrap();
    let winner = n.begin().await.unwrap();
    for i in 0..128 {
        winner.delete(&format!("{prefix}k{i:04}")).await.unwrap();
    }
    assert!(n.commit(&winner).await.unwrap());
    // History and pages share opaque routing. Inspect framing in this
    // disposable bucket to count each class independently.
    async fn count(c: &Connection, prefix: &str) -> (usize, usize) {
        let inventory = c
            .list_page(&format!("{prefix}namespace/data/"), None)
            .await
            .unwrap();
        assert!(inventory.next.is_none());
        let (mut pages, mut controls) = (0, 0);
        for o in inventory.objects {
            let bytes = c.get(&o.key, 1024 * 1024).await.unwrap().unwrap().bytes;
            match &bytes[..8] {
                b"SMTFSNPE" => pages += 1,
                b"SMTFSGCE" => controls += 1,
                _ => panic!("embedded ciphertext unexpectedly uploaded"),
            }
        }
        (pages, controls)
    }
    let (before, _) = count(&c, &prefix).await;
    assert!(n.commit(&writer).await.unwrap());
    let (after, history) = count(&c, &prefix).await;
    assert_eq!(
        after - before,
        2,
        "prepared leaf is reused when it becomes the root"
    );
    assert_eq!(n.metrics().rebases, 1);
    assert_eq!(n.metrics().cas_conflicts, 1);
    // Ready PUTs can coalesce differently on each run. The sweep also
    // reserves the live and snapshot-only leaves before inventory.
    let logs = format!("{prefix}namespace/reservations/");

    let batches = c.list_page(&logs, None).await.unwrap().objects.len();
    assert!(batches > 0);
    assert_eq!(history, 4);
    let swept = n
        .sweep_versions(&[snapshot_tree], None, 10000)
        .await
        .unwrap();
    let (remaining, rc) = count(&c, &prefix).await;
    assert_eq!(rc, 2);
    assert_eq!(swept, 1 + history + batches + rc);
    assert_eq!(remaining, after - 1);
    assert!(c.list_page(&logs, None).await.unwrap().objects.is_empty());
    assert_eq!(
        frozen.get(&key, 8).await.unwrap().unwrap().bytes,
        vec![42; 8]
    );
    assert_eq!(n.get(&key, 8).await.unwrap().unwrap().bytes, vec![99; 8]);
    assert!(n.get(&format!("{prefix}k0000"), 8).await.unwrap().is_none());
    assert_eq!(
        frozen
            .get(&format!("{prefix}k0000"), 8)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        vec![42; 8]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn online_gc_background_makes_progress_while_an_independent_writer_keeps_committing() {
    let _ = env_logger::builder().is_test(true).try_init();
    use simultafs::storage::s3::{ConnectionError, ObjectPage, StoredObject};
    use simultafs::storage::{BoxFuture, ObjectStore};
    use simultafs::volume::MetadataUpdate;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    struct SlowScan(Connection);
    impl ObjectStore for SlowScan {
        fn root_cas_conflicts_are_definitive(&self) -> bool {
            true
        }
        fn get<'a>(
            &'a self,
            k: &'a str,
            n: usize,
        ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
            Box::pin(async move {
                // Slow the retained-history scan while an independent writer
                // continues. Delaying every namespace page also delays OCC
                // read-set validation and measures asymmetric writer starvation
                // instead of whether new commits invalidate a GC mark pass.
                let result = self.0.get(k, n).await?;
                if k.contains("/namespace/data/")
                    && result
                        .as_ref()
                        .is_some_and(|o| o.bytes.starts_with(b"SMTFSGCE"))
                {
                    tokio::time::sleep(Duration::from_millis(8)).await;
                }
                Ok(result)
            })
        }
        fn get_data_range<'a>(
            &'a self,
            k: &'a str,
            o: u64,
            n: usize,
        ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
            Box::pin(self.0.get_data_range(k, o, n))
        }
        fn put<'a>(
            &'a self,
            k: &'a str,
            b: Vec<u8>,
            e: Option<&'a str>,
        ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
            Box::pin(self.0.put(k, b, e))
        }
        fn head_etag<'a>(&'a self, k: &'a str) -> BoxFuture<'a, Result<String, ConnectionError>> {
            Box::pin(self.0.head_etag(k))
        }
        fn delete<'a>(&'a self, k: &'a str) -> BoxFuture<'a, Result<(), ConnectionError>> {
            Box::pin(self.0.delete(k))
        }
        fn delete_checked<'a>(
            &'a self,
            k: &'a str,
            e: &'a str,
        ) -> BoxFuture<'a, Result<(), ConnectionError>> {
            Box::pin(self.0.delete_checked(k, e))
        }
        fn list_page<'a>(
            &'a self,
            k: &'a str,
            t: Option<&'a str>,
        ) -> BoxFuture<'a, Result<ObjectPage, ConnectionError>> {
            Box::pin(self.0.list_page(k, t))
        }
    }
    let c = connection();
    let prefix = prefix();
    let v = format_online_gc_volume(
        c.clone(),
        prefix.clone(),
        b"continuous gc",
        WriterPolicy::default(),
        1,
    )
    .await;
    let id = v.create(v.root, "data", inode::FILE).await.unwrap().body.id;
    let cache = std::env::temp_dir().join(format!(
        "simultafs-gc-continuous-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap())
    ));
    std::fs::create_dir(&cache).unwrap();
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    f.write(0, &vec![5; 8192]).await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    let old = c
        .list_page(&format!("{prefix}packs/"), None)
        .await
        .unwrap()
        .objects[0]
        .key
        .clone();
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    f.write(0, &vec![6; 8192]).await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    for i in 0..24 {
        v.create(v.root, &format!("seed-{i}"), inode::FILE)
            .await
            .unwrap();
    }
    let writer = Volume::open(
        c.clone(),
        prefix.clone(),
        b"continuous gc",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    age_uploads(&c, &v, &prefix, b"continuous gc").await;
    let store: Arc<dyn ObjectStore> = Arc::new(SlowScan(c.clone()));
    let collector = Volume::open(
        store,
        prefix.clone(),
        b"continuous gc",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicUsize::new(0));
    let task = {
        let stop = stop.clone();
        let count = count.clone();
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                let n = count.load(Ordering::SeqCst) as u32 + 1;
                writer
                    .update_metadata(
                        id,
                        &MetadataUpdate {
                            uid: Some(n),
                            gid: Some(n),
                            ..Default::default()
                        },
                        (0, 0),
                    )
                    .await
                    .unwrap();
                count.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
    };
    let gc = collector.start_background_gc().unwrap().unwrap();
    let completed = tokio::time::timeout(Duration::from_secs(90), async {
        while gc.completed_rounds() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    stop.store(true, Ordering::SeqCst);
    task.await.unwrap();
    drop(gc);
    completed.unwrap();
    let commits = count.load(Ordering::SeqCst);
    assert!(commits > 3, "writer must stay active throughout GC");
    assert!(
        c.get_data_range(&old, 0, 1).await.unwrap().is_none(),
        "GC reclaimed the old pack without waiting for the writer to stop"
    );
    let current = v.load(id).await.unwrap();
    assert_eq!(current.body.metadata.uid, current.body.metadata.gid);
    let mut f = v.file(current, &cache).unwrap();
    assert_eq!(f.read(0, 8192).await.unwrap(), vec![6; 8192]);
    drop(f);
    eprintln!(
        "background GC finished with {commits} foreground commits; old pack removed; live data intact"
    );
    std::fs::remove_dir(cache).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn online_gc_releases_more_than_a_transaction_of_real_packs() {
    let c = connection();
    let prefix = prefix();
    let v = format_online_gc_volume(
        c.clone(),
        prefix.clone(),
        b"large release",
        WriterPolicy {
            chunk_size: 65536,
            pack_size: 65536,
            parallelism: 8,
        },
        0,
    )
    .await;
    let id = v
        .create(v.root, "large", inode::FILE)
        .await
        .unwrap()
        .body
        .id;
    let cache = std::env::temp_dir().join(format!(
        "simultafs-gc-large-release-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap())
    ));
    std::fs::create_dir(&cache).unwrap();
    let mut f = v.file(v.load(id).await.unwrap(), &cache).unwrap();
    for i in 0..1100 {
        f.write(i * 65536, &vec![(i % 251) as u8; 65536])
            .await
            .unwrap();
    }
    f.commit().await.unwrap();
    let mut total = 0;
    let mut token = None;
    loop {
        let page = c
            .list_page(&format!("{prefix}packs/"), token.as_deref())
            .await
            .unwrap();
        total += page.objects.len();
        token = page.next;
        if token.is_none() {
            break;
        }
    }
    assert_eq!(total, 1100);
    assert_eq!(f.read(0, 65536).await.unwrap(), vec![0; 65536]);
    assert_eq!(
        f.read(1099 * 65536, 65536).await.unwrap(),
        vec![(1099 % 251) as u8; 65536]
    );
    f.resize(0).unwrap();
    f.commit().await.unwrap();
    drop(f);
    age_uploads(&c, &v, &prefix, b"large release").await;
    let report = v.collect_garbage_online(true).await.unwrap();
    assert!(
        c.list_page(&format!("{prefix}packs/"), None)
            .await
            .unwrap()
            .objects
            .is_empty()
    );
    assert_eq!(v.load(id).await.unwrap().body.size().unwrap(), 0);
    eprintln!("1100 real encrypted packs truncated and reclaimed: {report:?}");
    std::fs::remove_dir(cache).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn multipart_pack_survives_cold_open_and_scrub() {
    use simultafs::volume::resources::Limits;
    let c = connection();
    let prefix = prefix();
    let full = std::env::var_os("SIMULTAFS_TEST_8GIB_PACK").is_some();
    let count: usize = if full { 1024 } else { 10 };
    let chunk = 8 << 20;
    let size = count * chunk;
    let volume = Volume::format(
        c.clone(),
        prefix.clone(),
        b"multipart",
        WriterPolicy {
            pack_size: size,
            chunk_size: chunk,
            parallelism: 2,
        },
    )
    .await
    .unwrap();
    volume
        .resources
        .configure(Limits {
            memory_bytes: 192 << 20,
            spool_bytes: 2 * size as u64 + (1 << 20),
        })
        .unwrap();
    let inode = volume
        .create(volume.root, "packed", inode::FILE)
        .await
        .unwrap();
    let id = inode.body.id;
    let cache = std::env::temp_dir().join(format!("simultafs-multipart-{}", std::process::id()));
    let mut file = volume.file(inode, &cache).unwrap();
    let mut block = vec![0u8; chunk];
    for i in 0..count {
        block.fill((i % 251) as u8);
        file.write((i * chunk) as u64, &block).await.unwrap();
        if (i + 1) % 128 == 0 {
            eprintln!("sealed {} MiB", (i + 1) * 8);
        }
    }
    file.commit().await.unwrap();
    drop(file);
    drop(volume);
    let listing = c.list_page(&format!("{prefix}packs/"), None).await.unwrap();
    assert_eq!(listing.objects.len(), 1);
    let payload = &listing.objects[0];
    assert!(payload.size > size as u64 && payload.size <= size as u64 + count as u64 * 40);
    eprintln!("one physical pack, {} ciphertext bytes", payload.size);
    let reopened = Volume::open(c, prefix, b"multipart", None, WriterPolicy::default())
        .await
        .unwrap();
    let mut file = reopened
        .file(reopened.load(id).await.unwrap(), &cache)
        .unwrap();
    for i in [0, count / 2 - 1, count / 2, count - 1] {
        assert_eq!(
            file.read((i * chunk + 1) as u64, 64).await.unwrap(),
            [(i % 251) as u8; 64]
        );
    }
    drop(file);
    let scrub = reopened.scrub(Default::default()).await.unwrap();
    assert_eq!(
        (
            scrub.checked_packs,
            scrub.checked_records,
            scrub.checked_bytes
        ),
        (1, count, size as u128)
    );
    assert_eq!(
        reopened
            .fsck(Default::default())
            .await
            .unwrap()
            .issues_found(),
        0
    );
    assert_eq!(
        reopened
            .collect_garbage(Default::default())
            .await
            .unwrap()
            .unreferenced_objects,
        0
    );
    std::fs::remove_dir(cache).unwrap();
}

#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket with conditional multipart completion"]
async fn multipart_pack_rejects_collisions_and_invalid_scratch_data() {
    use sha2::{Digest, Sha256};
    use simultafs::storage::ObjectStore;
    use std::io::Write;
    let c = connection();
    let key = format!("{}fixture", prefix());
    let scratch = || {
        let path = std::env::temp_dir().join(format!(
            "simultafs-part-{}",
            uuid::Uuid::from_bytes(crypto::random_uuid().unwrap())
        ));
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        std::fs::remove_file(path).unwrap();
        f.write_all(b"pack").unwrap();
        f
    };
    let digest: [u8; 32] = Sha256::digest(b"pack").into();
    assert!(c.put_data_file(&key, scratch(), 4, [0; 32]).await.is_err());
    assert!(c.get(&key, 4).await.unwrap().is_none());
    assert!(matches!(
        c.put_data(&key, b"old".to_vec(), None).await.unwrap(),
        PutResult::Applied(_)
    ));
    assert!(matches!(
        c.put_data_file(&key, scratch(), 4, digest).await.unwrap(),
        PutResult::Conflict
    ));
    assert_eq!(c.get(&key, 4).await.unwrap().unwrap().bytes, b"old");
    let expected: [u8; 32] = Sha256::digest(b"old").into();
    assert_eq!(c.data_digest(&key, 3).await.unwrap(), Some(expected));
    assert!(c.data_digest(&key, 4).await.is_err());
}

#[tokio::test]
#[ignore = "requires a disposable real S3/MinIO bucket"]
async fn online_gc_cli_drains_one_generation_and_one_key_at_a_time() {
    use std::{io::Write, os::unix::fs::OpenOptionsExt, process::Command};
    let c = connection();
    let prefix = prefix();
    let v = format_online_gc_volume(
        c.clone(),
        prefix.clone(),
        b"batch",
        WriterPolicy::default(),
        0,
    )
    .await;
    for i in 0..4 {
        v.create(v.root, &format!("file{i}"), inode::FILE)
            .await
            .unwrap();
    }
    age_uploads(&c, &v, &prefix, b"batch").await;
    let path = std::env::temp_dir().join(format!("simultafs-{}", prefix.trim_end_matches('/')));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .unwrap();
    file.write_all(b"batch").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_simultafs"))
        .args([
            "gc",
            "--prefix",
            &prefix,
            "--online",
            "--delete",
            "--until-complete",
            "--batch-generations",
            "1",
            "--batch-deletes",
            "1",
            "--password-file",
        ])
        .arg(&path)
        .output();
    std::fs::remove_file(path).unwrap();
    let output = output.unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    let statuses: Vec<_> = text
        .lines()
        .filter_map(|line| line.strip_prefix("Batch status: "))
        .collect();
    assert!(statuses.contains(&"MoreWork"), "{text}");
    assert_eq!(statuses.last(), Some(&"Complete"));
    assert_eq!(
        v.collect_garbage_online(false).await.unwrap().expired_roots,
        0
    );
}
