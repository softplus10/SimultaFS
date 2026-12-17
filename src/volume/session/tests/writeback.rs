use super::*;
use crate::volume::{
    inode_cache::InodeCache,
    resources::Limits,
    writeback::{Session, Writeback},
};

#[tokio::test]
async fn completed_session_bookkeeping_is_released_after_last_external_reference() {
    let server = Server::new();
    let (volume, session) = server.file_with_single_record_packs(128 * 1024).await;
    let session = Arc::new(Mutex::new(session));
    let id = session.lock().unwrap().base.body.id;
    let (queue, worker) = start(&volume, 1);
    queue.track(id, &session).unwrap();
    queue.sync(id).await.unwrap();
    drop(session);
    let before = volume.resources.usage().0;
    queue.forget_closed(id);
    assert_eq!(volume.resources.usage().0, before - 1024);
    queue.shutdown().await.unwrap();
    worker.await.unwrap();
}

async fn write(session: &Session, bytes: &[u8]) -> Result<usize> {
    let session = session.clone();
    let bytes = bytes.to_vec();
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || runtime.block_on(session.lock().unwrap().write(0, &bytes)))
        .await?
}

fn start(
    volume: &Arc<Volume>,
    parallelism: usize,
) -> (Arc<Writeback>, tokio::task::JoinHandle<()>) {
    let queue = Writeback::new(
        volume.resources.clone(),
        Arc::new(InodeCache::new(volume.clone())),
    );
    queue.set_batch_policy(Duration::ZERO, 32).unwrap();
    let worker = tokio::spawn(
        queue
            .clone()
            .run(tokio::runtime::Handle::current(), parallelism),
    );
    (queue, worker)
}
async fn second(volume: &Arc<Volume>, server: &Server) -> Session {
    let loaded = volume
        .create_inode([17; 16], FILE, Default::default())
        .await
        .unwrap();
    Arc::new(Mutex::new(volume.file(loaded, &server.cache).unwrap()))
}
async fn inode_blocked(server: &Server, before: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while server.state.inode_started.load(Ordering::SeqCst) == before {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn close_is_nonblocking_retains_state_and_other_inode_can_fsync() {
    let server = Server::new();
    let (volume, a) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    let a = Arc::new(Mutex::new(a));
    let b = second(&volume, &server).await;
    let (queue, worker) = start(&volume, 2);
    let aid = a.lock().unwrap().base.body.id;
    let bid = b.lock().unwrap().base.body.id;
    queue.track(aid, &a).unwrap();
    queue.track(bid, &b).unwrap();
    write(&a, b"first").await.unwrap();
    write(&b, b"second").await.unwrap();
    *server.state.block_inode.lock().unwrap() = true;
    let before = server.state.inode_started.load(Ordering::SeqCst);
    queue.submit(aid, &a).unwrap();
    let weak = Arc::downgrade(&a);
    drop(a); // the final application handle has gone
    inode_blocked(&server, before).await;
    let retained = weak.upgrade().expect("closed writeback lost its spool");
    assert!(Arc::ptr_eq(
        &queue.track(aid, &retained).unwrap(),
        &retained
    ));
    // Scheduling another close for the same blocked inode must not lock it.
    queue.submit(aid, &retained).unwrap();
    tokio::time::timeout(Duration::from_secs(5), queue.sync(bid))
        .await
        .unwrap()
        .unwrap();
    let mut remote = volume
        .file(volume.load(bid).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(remote.read(0, 6).await.unwrap(), b"second");
    let barrier = queue.sync(aid);
    tokio::pin!(barrier);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut barrier)
            .await
            .is_err()
    );
    server.release();
    tokio::time::timeout(Duration::from_secs(5), barrier)
        .await
        .unwrap()
        .unwrap();
    drop(retained);
    queue.shutdown().await.unwrap();
    worker.await.unwrap();
    assert!(weak.upgrade().is_none());
    assert!(queue.shutdown_result().is_ok());
}

#[tokio::test]
async fn failed_closed_inode_survives_and_requires_observation_before_explicit_retry() {
    let server = Server::new();
    let (volume, a) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    let a = Arc::new(Mutex::new(a));
    let id = a.lock().unwrap().base.body.id;
    let (queue, worker) = start(&volume, 2);
    queue.track(id, &a).unwrap();
    write(&a, b"retained").await.unwrap();
    server.state.deny_inode.store(true, Ordering::SeqCst);
    queue.submit(id, &a).unwrap();
    let weak = Arc::downgrade(&a);
    drop(a);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let session = weak.upgrade().expect("failed writeback was discarded");
            if queue.submit(id, &session).is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    let attempts = server.state.inode_started.load(Ordering::SeqCst);
    server.state.deny_inode.store(false, Ordering::SeqCst);
    // A now-healthy backend must not hide the previous unobserved error.
    assert!(queue.sync(id).await.is_err());
    assert_eq!(server.state.inode_started.load(Ordering::SeqCst), attempts);
    assert!(queue.submit(id, &weak.upgrade().unwrap()).is_err());
    queue.sync(id).await.unwrap();
    assert!(weak.upgrade().is_none());
    let mut remote = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(remote.read(0, 8).await.unwrap(), b"retained");
    queue.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn unmount_drains_successes_and_reports_failed_closed_files_without_retry() {
    let server = Server::new();
    let (volume, a) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    let a = Arc::new(Mutex::new(a));
    let id = a.lock().unwrap().base.body.id;
    let (queue, worker) = start(&volume, 1);
    queue.track(id, &a).unwrap();
    write(&a, b"not durable").await.unwrap();
    server.state.deny_inode.store(true, Ordering::SeqCst);
    queue.submit(id, &a).unwrap();
    let weak = Arc::downgrade(&a);
    drop(a);
    assert!(queue.shutdown().await.is_err());
    worker.await.unwrap();
    assert!(queue.shutdown_result().is_err());
    assert!(queue.conflicts().is_empty());
    assert!(weak.upgrade().is_some());
    assert_eq!(server.state.inode_started.load(Ordering::SeqCst), 2); // create + one attempt
    assert!(queue.sync(id).await.is_err()); // a stopped mount cannot accept retries
}

#[tokio::test]
async fn queue_bound_and_spool_backpressure_release_closed_resources() {
    let server = Server::new();
    let (volume, a) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    let a = Arc::new(Mutex::new(a));
    let b = second(&volume, &server).await;
    let aid = a.lock().unwrap().base.body.id;
    let bid = b.lock().unwrap().base.body.id;
    volume
        .resources
        .configure(Limits {
            memory_bytes: 16 * 1024 * 1024,
            spool_bytes: 4096,
        })
        .unwrap();
    let (queue, worker) = start(&volume, 1);
    queue.set_limit(2).unwrap();
    queue.track(aid, &a).unwrap();
    queue.track(bid, &b).unwrap();
    assert!(matches!(queue.track([99; 16], &b), Err(Error::NoMemory)));
    write(&a, &[3; 4096]).await.unwrap();
    *server.state.block_inode.lock().unwrap() = true;
    let before = server.state.inode_started.load(Ordering::SeqCst);
    queue.submit(aid, &a).unwrap();
    drop(a);
    inode_blocked(&server, before).await;
    assert!(matches!(write(&b, b"b").await, Err(Error::NoSpace)));
    let progress = queue.wait_for_progress();
    tokio::pin!(progress);
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut progress)
            .await
            .is_err()
    );
    server.release();
    assert!(progress.await);
    write(&b, b"b").await.unwrap();
    queue.submit(bid, &b).unwrap();
    drop(b);
    queue.shutdown().await.unwrap();
    worker.await.unwrap();
    assert!(!queue.wait_for_progress().await);
}

#[tokio::test]
async fn explicit_fsync_publishes_two_queued_small_files_with_one_root_cas() {
    let server = Server::new();
    let (volume, a) = server.file_with_single_record_packs(128 * 1024).await;
    let a = Arc::new(Mutex::new(a));
    let b = second(&volume, &server).await;
    let (queue, worker) = start(&volume, 2);
    queue.set_batch_policy(Duration::from_secs(5), 32).unwrap();
    let aid = a.lock().unwrap().base.body.id;
    let bid = b.lock().unwrap().base.body.id;
    queue.track(aid, &a).unwrap();
    queue.track(bid, &b).unwrap();
    write(&a, b"alpha").await.unwrap();
    write(&b, b"beta").await.unwrap();
    let namespace = volume.store.namespace_store().unwrap();
    let before = namespace.metrics().commits;
    queue.submit(aid, &a).unwrap();
    queue.submit(bid, &b).unwrap();
    a.lock()
        .unwrap()
        .update_metadata(
            &MetadataUpdate {
                mode: Some(0o640),
                mtime: Some(Timestamp {
                    seconds: 1700000000,
                    nanos: 42,
                }),
                ..Default::default()
            },
            (0, 0),
        )
        .unwrap();
    queue.submit(aid, &a).unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(namespace.metrics().commits, before);
    tokio::time::timeout(Duration::from_secs(2), queue.sync(aid))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(namespace.metrics().commits - before, 1);
    let attrs = volume.load(aid).await.unwrap().body.metadata;
    assert_eq!(attrs.mode, 0o640);
    assert_eq!(
        attrs.mtime,
        Timestamp {
            seconds: 1700000000,
            nanos: 42
        }
    );
    for (id, expected) in [(aid, b"alpha".as_slice()), (bid, b"beta".as_slice())] {
        let mut read = volume
            .file(volume.load(id).await.unwrap(), &server.cache)
            .unwrap();
        assert_eq!(read.read(0, expected.len()).await.unwrap(), expected);
    }
    queue.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn failed_batch_root_retains_every_dirty_session_until_explicit_retry() {
    let server = Server::new();
    let (volume, mut a) = server.file_with_single_record_packs(128 * 1024).await;
    let loaded = volume
        .create_inode([17; 16], FILE, Default::default())
        .await
        .unwrap();
    let mut b = volume.file(loaded, &server.cache).unwrap();
    let old_a = a.base.etag.clone();
    let old_b = b.base.etag.clone();
    a.write(0, b"alpha").await.unwrap();
    b.write(0, b"beta").await.unwrap();
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 1));
    let result = FileSession::commit_small_batch(&mut [&mut a, &mut b], &[true, true]).await;
    assert!(result.iter().all(Result::is_err));
    assert!(a.is_dirty() && b.is_dirty());
    assert_eq!(a.base.etag, old_a);
    assert_eq!(b.base.etag, old_b);
    assert_eq!(volume.load(a.base.body.id).await.unwrap().etag, old_a);
    assert_eq!(volume.load(b.base.body.id).await.unwrap().etag, old_b);
    assert!(a.commit_background().await.is_err());
    a.commit().await.unwrap();
    b.commit().await.unwrap();
    assert!(!a.is_dirty() && !b.is_dirty());
}

#[tokio::test]
async fn rejected_batch_member_is_not_retried_or_allowed_to_fail_healthy_files() {
    let server = Server::new();
    let (volume, mut a) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    let loaded = volume
        .create_inode([17; 16], FILE, Default::default())
        .await
        .unwrap();
    let mut b = volume.file(loaded, &server.cache).unwrap();
    a.write(0, b"alpha").await.unwrap();
    b.write(0, b"beta").await.unwrap();
    server.state.deny_inode.store(true, Ordering::SeqCst);
    let before = server.state.inode_started.load(Ordering::SeqCst);
    let result = FileSession::commit_small_batch(&mut [&mut a, &mut b], &[false, false]).await;
    assert!(result[0].is_err());
    assert!(result[1].is_ok());
    assert_eq!(
        server.state.inode_started.load(Ordering::SeqCst) - before,
        1
    );
    assert!(a.is_dirty());
    assert!(!b.is_dirty());
    let mut read = volume
        .file(volume.load(b.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(read.read(0, 4).await.unwrap(), b"beta");
    assert!(a.commit_background().await.is_err());
    server.state.deny_inode.store(false, Ordering::SeqCst);
    a.commit().await.unwrap();
}

#[tokio::test]
async fn batch_conflict_falls_back_to_existing_disjoint_merge_rules() {
    let server = Server::new();
    let (volume, mut a) = server.file_with_single_record_packs(128 * 1024).await;
    a.write(0, b"0123456789abcdef").await.unwrap();
    a.commit().await.unwrap();
    let loaded = volume
        .create_inode([17; 16], FILE, Default::default())
        .await
        .unwrap();
    let mut b = volume.file(loaded, &server.cache).unwrap();
    let mut other = volume
        .file(volume.load(a.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    a.write(0, b"LOCAL").await.unwrap();
    b.write(0, b"beta").await.unwrap();
    other.write(10, b"REMOTE").await.unwrap();
    other.commit().await.unwrap();
    let result = FileSession::commit_small_batch(&mut [&mut a, &mut b], &[true, true]).await;
    assert!(result.iter().all(Result::is_ok));
    assert_eq!(a.read(0, 16).await.unwrap(), b"LOCAL56789REMOTE");
    assert_eq!(b.read(0, 4).await.unwrap(), b"beta");
}

#[tokio::test]
async fn resource_pressure_bypasses_the_background_batch_delay() {
    let server = Server::new();
    let (volume, a) = server.file_with_single_record_packs(128 * 1024).await;
    let a = Arc::new(Mutex::new(a));
    let (queue, worker) = start(&volume, 1);
    queue.set_batch_policy(Duration::from_secs(5), 32).unwrap();
    let id = a.lock().unwrap().base.body.id;
    queue.track(id, &a).unwrap();
    write(&a, b"pressure").await.unwrap();
    queue.submit(id, &a).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), queue.wait_for_progress())
            .await
            .unwrap()
    );
    assert!(!a.lock().unwrap().is_dirty());
    queue.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn closed_batch_jobs_release_their_queue_bookkeeping_without_another_open() {
    let server = Server::new();
    let (volume, a) = server.file_with_single_record_packs(128 * 1024).await;
    let a = Arc::new(Mutex::new(a));
    let (queue, worker) = start(&volume, 1);
    let id = a.lock().unwrap().base.body.id;
    queue.track(id, &a).unwrap();
    write(&a, b"closed").await.unwrap();
    queue.submit(id, &a).unwrap();
    let weak = Arc::downgrade(&a);
    drop(a);
    tokio::time::timeout(Duration::from_secs(2), async {
        while weak.upgrade().is_some() || volume.resources.usage().0 != 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    queue.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn busy_batch_candidates_do_not_reserve_another_inodes_fsync_slot() {
    let server = Server::new();
    let (volume, a) = server.file_with_single_record_packs(128 * 1024).await;
    let a = Arc::new(Mutex::new(a));
    let b = second(&volume, &server).await;
    let aid = a.lock().unwrap().base.body.id;
    let bid = b.lock().unwrap().base.body.id;
    write(&a, b"alpha").await.unwrap();
    write(&b, b"beta").await.unwrap();
    fn hold(session: Session) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (ready_tx, ready_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let thread = std::thread::spawn(move || {
            let _locked = session.lock().unwrap();
            ready_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        });
        ready_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        (release_tx, thread)
    }
    let (release_a, hold_a) = hold(a.clone());
    let (release_b, hold_b) = hold(b.clone());
    let (queue, worker) = start(&volume, 2);
    queue.track(aid, &a).unwrap();
    queue.track(bid, &b).unwrap();
    queue.submit(aid, &a).unwrap();
    queue.submit(bid, &b).unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    release_b.send(()).unwrap();
    hold_b.join().unwrap();
    tokio::time::timeout(Duration::from_secs(2), queue.sync(bid))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(volume.load(aid).await.unwrap().body.size().unwrap(), 0);
    release_a.send(()).unwrap();
    hold_a.join().unwrap();
    queue.shutdown().await.unwrap();
    worker.await.unwrap();
}

#[tokio::test]
async fn expired_pack_in_small_batch_keeps_open_sibling_and_fsync_succeeds() {
    for queued in [false, true] {
        let server = Server::new();
        let (volume, mut a) = server.file_with_single_record_packs(65536).await;
        let ns = volume.store.namespace_store().unwrap();
        let loaded = volume
            .create_inode([17; 16], FILE, Default::default())
            .await
            .unwrap();
        let mut b = volume.file(loaded, &server.cache).unwrap();
        a.write(0, &vec![1; 65536]).await.unwrap();
        a.uploads.drain(&volume).await;
        ns.tick_epoch().await;
        b.write(0, &vec![2; 65536]).await.unwrap();
        b.uploads.drain(&volume).await;
        let open = b.uploads.staged_pieces().next().unwrap().object;
        ns.tick_epoch().await;
        assert!(a.batchable() && b.batchable());
        let lane = queued.then(|| {
            let q = volume.enable_commit_queue().unwrap();
            let worker = tokio::spawn(q.clone().run());
            (q, worker)
        });
        let a = Arc::new(Mutex::new(a));
        let b = Arc::new(Mutex::new(b));
        let (queue, worker) = start(&volume, 1);
        queue.set_batch_policy(Duration::from_secs(5), 32).unwrap();
        let aid = a.lock().unwrap().base.body.id;
        let bid = b.lock().unwrap().base.body.id;
        for (id, session) in [(aid, &a), (bid, &b)] {
            queue.track(id, session).unwrap();
            queue.submit(id, session).unwrap();
        }
        queue.sync(aid).await.unwrap();
        queue.sync(bid).await.unwrap();
        queue.shutdown().await.unwrap();
        worker.await.unwrap();
        assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 3);
        assert_eq!(pieces(&b.lock().unwrap().base.body)[0].object, open);
        assert_eq!(
            crate::storage::namespace::pack_epoch(&pieces(&a.lock().unwrap().base.body)[0].object),
            3
        );
        if let Some((q, worker)) = lane {
            q.shutdown().await;
            worker.await.unwrap();
        }
    }
}

#[tokio::test]
async fn conflict_export_preserves_sparse_losing_view_and_latched_error() {
    use std::{
        fs,
        os::unix::fs::{FileExt, MetadataExt},
    };
    let server = Server::new();
    let chunk = 128 * 1024;
    let (volume, mut remote) = server.file_with_single_record_packs(chunk).await;
    let mut expected: Vec<_> = (0..3 * chunk).map(|n| (n % 251) as u8).collect();
    remote.write(0, &expected).await.unwrap();
    remote.commit().await.unwrap();
    let id = remote.base.body.id;
    let mut losing = volume.file(remote.base.clone(), &server.cache).unwrap();
    let generation = losing.base.body.generation;
    let old_record = chunk_names(&volume, &losing.base.body)[1].clone();
    losing.resize((2 * chunk + 17) as u64).unwrap();
    expected.truncate(2 * chunk + 17);
    let tail = 1_u64 << 34;
    losing.resize(tail + 5).unwrap();
    for (at, bytes) in [(123, b"local".as_slice()), (chunk - 3, b"overlap")] {
        losing.write(at as u64, bytes).await.unwrap();
        expected[at..at + bytes.len()].copy_from_slice(bytes);
    }
    losing.write(tail, b"tail!").await.unwrap();
    remote.write(123, b"wins!").await.unwrap();
    remote.write(4000, b"other").await.unwrap();
    remote.commit().await.unwrap();
    let (queue, worker) = start(&volume, 1);
    let local = Arc::new(Mutex::new(losing));
    queue.track(id, &local).unwrap();
    assert!(queue.conflicts().is_empty());
    assert!(matches!(queue.sync(id).await, Err(Error::Conflict)));
    drop(local);
    assert_eq!(queue.conflicts(), [id]);
    assert_eq!(queue.conflict_info(id).unwrap().base_generation, generation);
    let before = volume.resources.usage();
    // Failure after some frames have been written must leave no partial archive.
    *server.state.deny_get_once.lock().unwrap() = Some(old_record);
    let dir = server.cache.clone();
    let export = queue.clone();
    let runtime = tokio::runtime::Handle::current();
    assert!(
        tokio::task::spawn_blocking(move || export.export_conflict(&runtime, id, &dir))
            .await
            .unwrap()
            .is_err()
    );
    assert_eq!(fs::read_dir(&server.cache).unwrap().count(), 0);
    assert_eq!(queue.conflicts(), [id]);
    let dir = server.cache.clone();
    let export = queue.clone();
    let runtime = tokio::runtime::Handle::current();
    let path = tokio::task::spawn_blocking(move || export.export_conflict(&runtime, id, &dir))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(before, volume.resources.usage());
    assert!(fs::metadata(&path).unwrap().len() < (4 * chunk) as u64);
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
    assert_eq!(queue.conflicts(), [id]);
    assert!(matches!(queue.shutdown().await, Err(Error::Conflict)));
    worker.await.unwrap();
    assert_eq!(volume.load(id).await.unwrap().etag, remote.base.etag);
    let output = server.cache.join("new");
    let info = export::recover(&volume.master, &volume.fs_id, &path, &output).unwrap();
    assert_eq!(info.inode, id);
    assert_eq!(info.size, tail + 5);
    let file = File::open(&output).unwrap();
    assert_eq!(file.metadata().unwrap().mode() & 0o777, 0o600);
    assert_eq!(file.metadata().unwrap().len(), tail + 5);
    let mut actual = vec![0; expected.len()];
    file.read_exact_at(&mut actual, 0).unwrap();
    assert_eq!(actual, expected);
    let mut gap = [1; 12];
    file.read_exact_at(&mut gap, expected.len() as u64).unwrap();
    assert_eq!(gap, [0; 12]);
    let mut last = [0; 5];
    file.read_exact_at(&mut last, tail).unwrap();
    assert_eq!(&last, b"tail!");
    fs::remove_file(output).unwrap();
    fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn shutdown_conflict_can_be_recovered_offline_without_clobbering_files() {
    use crate::volume::{HeaderSession, recover_writeback};
    use std::fs;
    let server = Server::new();
    let connection = Connection::test_client(&server.endpoint);
    let volume = Volume::format(
        connection.clone(),
        "export/".into(),
        b"pw",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let header = HeaderSession::open(connection, "export/").await.unwrap();
    let mut remote = volume
        .file(
            volume.create(volume.root, "file", FILE).await.unwrap(),
            &server.cache,
        )
        .unwrap();
    let id = remote.base.body.id;
    let mut losing = volume.file(remote.base.clone(), &server.cache).unwrap();
    losing.write(0, b"private losing bytes").await.unwrap();
    remote.write(0, b"winner").await.unwrap();
    remote.commit().await.unwrap();
    let (queue, worker) = start(&volume, 1);
    let local = Arc::new(Mutex::new(losing));
    queue.track(id, &local).unwrap();
    queue.submit(id, &local).unwrap();
    drop(local);
    assert!(matches!(queue.shutdown().await, Err(Error::Conflict)));
    worker.await.unwrap();
    let dir = server.cache.clone();
    let runtime = tokio::runtime::Handle::current();
    let path = tokio::task::spawn_blocking(move || queue.export_conflict(&runtime, id, &dir))
        .await
        .unwrap()
        .unwrap();
    let bytes = fs::read(&path).unwrap();
    assert!(!bytes.windows(7).any(|w| w == b"private"));
    let output = server.cache.join("recovered");
    assert!(recover_writeback(header.header(), None, b"bad", &path, &output).is_err());
    assert!(!output.exists());
    recover_writeback(header.header(), None, b"pw", &path, &output).unwrap();
    assert!(export::recover(&volume.master, &volume.fs_id, &path, &output).is_err());
    assert_eq!(fs::read(&output).unwrap(), b"private losing bytes");
    fs::remove_file(&output).unwrap();
    assert!(export::recover(&volume.master, &[9; 16], &path, &output).is_err());
    let mut corrupt = bytes.clone();
    corrupt[bytes.len() - 21] ^= 1;
    for damaged in [
        corrupt,
        bytes[..bytes.len() - 20].to_vec(),
        [bytes, vec![1]].concat(),
    ] {
        fs::write(&path, damaged).unwrap();
        assert!(export::recover(&volume.master, &volume.fs_id, &path, &output).is_err());
        assert!(!output.exists());
        assert_eq!(fs::read_dir(&server.cache).unwrap().count(), 1);
    }
    fs::remove_file(path).unwrap();
}
