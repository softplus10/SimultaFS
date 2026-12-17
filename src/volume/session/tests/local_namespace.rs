use super::*;
use crate::volume::{commit_queue::CommitQueue, persistent_writeback::Options};

fn options(server: &Server) -> Options {
    Options {
        directory: server.cache.join("local-journal"),
        destination: server.endpoint.clone(),
        max_bytes: 16 * 1024 * 1024,
    }
}
async fn remote(server: &Server) -> Arc<Volume> {
    Volume::open(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"local WAL",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap()
}
async fn configured(server: &Server) -> Arc<Volume> {
    let base = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"local WAL",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    attach(server, base).await
}
async fn attach(server: &Server, base: Arc<Volume>) -> Arc<Volume> {
    base.set_metadata_cache_ttl(Duration::from_secs(300))
        .unwrap();
    base.enable_persistent_writeback(options(server)).unwrap();
    let local = base.with_local_namespace().await.unwrap();
    drop(base);
    local
}
async fn finish(queue: &Arc<CommitQueue>, worker: tokio::task::JoinHandle<()>) {
    queue.shutdown().await;
    worker.await.unwrap();
}

#[tokio::test]
async fn user_xattrs_survive_local_journal_publication_and_file_commit() {
    use crate::volume::XattrSetMode::{Create, Replace, Set};

    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let directory = v
        .create(v.root, "directory", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let file = v.create(directory, "file", FILE).await.unwrap().body.id;
    v.set_xattr(directory, b"user.info", b"dir", Set)
        .await
        .unwrap();
    v.set_xattr(file, b"user.\xff", &[0, 255], Create)
        .await
        .unwrap();
    assert!(matches!(
        v.set_xattr(file, b"user.\xff", b"other", Create).await,
        Err(Error::Exists)
    ));
    assert!(
        matches!(v.set_xattr(file, b"user.missing", b"", Replace).await,
        Err(Error::Other(error)) if error.downcast_ref::<std::io::Error>().and_then(std::io::Error::raw_os_error) == Some(libc::ENODATA))
    );
    assert_eq!(v.list_xattrs(file).await.unwrap(), [b"user.\xff".to_vec()]);
    assert_eq!(v.get_xattr(file, b"user.\xff").await.unwrap(), [0, 255]);
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();

    let observer = remote(&server).await;
    assert_eq!(
        observer.get_xattr(directory, b"user.info").await.unwrap(),
        b"dir"
    );
    assert_eq!(
        observer.get_xattr(file, b"user.\xff").await.unwrap(),
        [0, 255]
    );
    let mut writer = observer
        .file(observer.load(file).await.unwrap(), &server.cache)
        .unwrap();
    v.set_xattr(file, b"user.\xff", b"new", Replace)
        .await
        .unwrap();
    q.barrier().await.unwrap();
    writer.write(4096, &[3; 64]).await.unwrap();
    writer.commit().await.unwrap();
    assert_eq!(
        observer.get_xattr(file, b"user.\xff").await.unwrap(),
        b"new"
    );

    observer.remove_xattr(file, b"user.\xff").await.unwrap();
    assert!(observer.list_xattrs(file).await.unwrap().is_empty());
    finish(&q, worker).await;
}

fn named_user_acl() -> Vec<u8> {
    let mut default = 2_u32.to_le_bytes().to_vec();
    for (tag, permissions, id) in [
        (1_u16, 7_u16, u32::MAX),
        (2, 6, 12345),
        (4, 0, u32::MAX),
        (16, 7, u32::MAX),
        (32, 0, u32::MAX),
    ] {
        default.extend(tag.to_le_bytes());
        default.extend(permissions.to_le_bytes());
        default.extend(id.to_le_bytes());
    }
    default
}

#[tokio::test]
async fn only_access_acl_changes_clear_sgid_for_an_owner_outside_the_group() {
    use crate::{
        format::{acl, metadata::Metadata},
        volume::XattrSetMode::Set,
    };
    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let dir = v
        .create_with_metadata(
            v.root,
            "shared",
            inode::DIRECTORY,
            Metadata::new(1000, 2000, 0o2770),
        )
        .await
        .unwrap()
        .body
        .id;
    let owner = (1000, 1001);
    let bytes = named_user_acl();
    v.set_acl(dir, acl::DEFAULT, &bytes, Set, owner)
        .await
        .unwrap();
    assert_eq!(v.load(dir).await.unwrap().body.metadata.mode, 0o2770);
    v.set_acl(dir, acl::ACCESS, &bytes, Set, owner)
        .await
        .unwrap();
    assert_eq!(v.load(dir).await.unwrap().body.metadata.mode, 0o770);
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    assert_eq!(
        remote(&server)
            .await
            .load(dir)
            .await
            .unwrap()
            .body
            .metadata
            .mode,
        0o770
    );
    finish(&q, worker).await;
}

#[tokio::test]
async fn posix_acl_create_and_chmod_survive_local_journal_publication() {
    use crate::{
        format::{acl, header::FormatError},
        volume::XattrSetMode,
    };

    let default = named_user_acl();
    assert!(matches!(
        acl::Acl::decode(&default[..default.len() - 1]),
        Err(FormatError::Invalid(_))
    ));

    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let parent = v
        .create(v.root, "secured", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    v.set_acl(parent, acl::DEFAULT, &default, XattrSetMode::Set, (0, 0))
        .await
        .unwrap();
    let file = v
        .create_with_umask(
            parent,
            "child",
            FILE,
            crate::format::metadata::Metadata::new(0, 0, 0o664),
            0o077,
        )
        .await
        .unwrap();
    assert_eq!(file.body.metadata.mode, 0o660);
    assert!(file.body.access_acl.is_some());
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();

    let observer = remote(&server).await;
    let before = observer.load(file.body.id).await.unwrap();
    assert_eq!(before.body.metadata.mode, 0o660);
    let mode = MetadataUpdate {
        mode: Some(0o640),
        ..Default::default()
    };
    observer
        .update_metadata(file.body.id, &mode, (0, 0))
        .await
        .unwrap();
    let bytes = observer.get_xattr(file.body.id, acl::ACCESS).await.unwrap();
    assert_eq!(acl::Acl::decode(&bytes).unwrap().changes_mode(0), 0o640);
    assert!(matches!(
        observer.remove_acl(file.body.id, acl::ACCESS, 12345).await,
        Err(Error::Permission)
    ));
    finish(&q, worker).await;
}

#[tokio::test]
async fn local_create_does_not_publish_under_a_changed_parent_acl() {
    use crate::{format::acl, volume::XattrSetMode};

    let server = Server::new();
    let base = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"local WAL",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let parent = base
        .create(base.root, "secured", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let local = attach(&server, base).await;
    let q = local.enable_commit_queue().unwrap();
    let child = local
        .create_with_umask(
            parent,
            "pending",
            FILE,
            crate::format::metadata::Metadata::new(0, 0, 0o666),
            0,
        )
        .await
        .unwrap();
    let mut default = 2_u32.to_le_bytes().to_vec();
    for tag in [1_u16, 4, 32] {
        default.extend(tag.to_le_bytes());
        default.extend(0_u16.to_le_bytes());
        default.extend(u32::MAX.to_le_bytes());
    }
    let observer = remote(&server).await;
    observer
        .set_acl(parent, acl::DEFAULT, &default, XattrSetMode::Set, (0, 0))
        .await
        .unwrap();
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    assert!(observer.lookup(parent, "pending").await.unwrap().is_none());
    assert!(local.check_file_usable(child.body.id).is_err());
    finish(&q, worker).await;
}
#[tokio::test]
async fn encrypted_cache_read_yields_while_sqlite_is_busy() {
    let server = Server::new();
    let v = configured(&server).await;
    let journal = v.journal().unwrap();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let held = tokio::task::spawn_blocking(move || {
        journal.with_db(move |_, _| {
            let _ = started.send(());
            gate.recv().unwrap();
            Ok(())
        })
    });
    ready.await.unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(350));
        release.send(()).unwrap();
    });
    let read =
        tokio::spawn(async move { v.store.get_data_range(&v.data_name(&[9; 16]), 0, 1).await });
    let before = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        before.elapsed() < Duration::from_millis(250),
        "cache read blocked the runtime timer"
    );
    assert!(!read.is_finished());
    release.join().unwrap();
    held.await.unwrap().unwrap();
    assert!(read.await.unwrap().unwrap().is_none());
}
#[tokio::test]
async fn local_namespace_ack_precedes_remote_cas_and_barrier_publishes_all_operations() {
    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let puts = server.state.root_puts.load(Ordering::SeqCst);
    let dir = v
        .create(v.root, "directory", inode::DIRECTORY)
        .await
        .unwrap();
    let file = v.create(dir.body.id, "original", FILE).await.unwrap();
    v.link(file.body.id, v.root, "alias").await.unwrap();
    v.rename(dir.body.id, "original", dir.body.id, "renamed", false)
        .await
        .unwrap();
    v.unlink(v.root, "alias").await.unwrap();
    assert_eq!(v.load(file.body.id).await.unwrap().body.nlink, 1);
    assert!(v.lookup(dir.body.id, "renamed").await.unwrap().is_some());
    assert_eq!(server.state.root_puts.load(Ordering::SeqCst), puts);
    let observer = remote(&server).await;
    assert!(
        observer
            .lookup(observer.root, "directory")
            .await
            .unwrap()
            .is_none()
    );
    let puts = server.state.root_puts.load(Ordering::SeqCst);
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    assert!(
        observer
            .lookup(dir.body.id, "renamed")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(observer.load(file.body.id).await.unwrap().body.nlink, 1);
    assert_eq!(server.state.root_puts.load(Ordering::SeqCst) - puts, 1);
    let gets = server.state.root_gets.load(Ordering::SeqCst);
    q.barrier().await.unwrap();
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst), gets);
    finish(&q, worker).await;
}
#[tokio::test]
async fn local_namespace_and_dirty_file_survive_restart_before_any_remote_upload() {
    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let dir = v
        .create(v.root, "private-directory", inode::DIRECTORY)
        .await
        .unwrap();
    let file = v.create(dir.body.id, "secret-name", FILE).await.unwrap();
    let id = file.body.id;
    let mut file = v.file(file, &server.cache).unwrap();
    file.write(0, &vec![71; 4096]).await.unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 0);
    drop(file);
    drop(q);
    drop(v);
    let v = attach(&server, remote(&server).await).await;
    assert_eq!(
        v.lookup(dir.body.id, "secret-name")
            .await
            .unwrap()
            .unwrap()
            .id,
        id
    );
    let q = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    assert_eq!(
        v.recover_persistent_writeback(&server.cache).await.unwrap(),
        1
    );
    q.barrier().await.unwrap();
    let observer = remote(&server).await;
    let mut file = observer
        .file(observer.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(file.read(0, 4096).await.unwrap(), vec![71; 4096]);
    assert_eq!(v.journal().unwrap().pending(), 0);
    finish(&q, worker).await;
}
#[tokio::test]
async fn local_name_conflict_isolated_and_unrelated_local_create_merges_with_remote() {
    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let bad = v.create(v.root, "same", FILE).await.unwrap();
    let good = v.create(v.root, "healthy", FILE).await.unwrap();
    let observer = remote(&server).await;
    let winner = observer.create(observer.root, "same", FILE).await.unwrap();
    observer
        .create(observer.root, "remote-only", FILE)
        .await
        .unwrap();
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    assert!(v.check_file_usable(bad.body.id).is_err());
    assert!(v.check_file_usable(winner.body.id).is_err());
    assert!(v.check_file_usable(good.body.id).is_ok());
    assert_eq!(
        observer
            .lookup(observer.root, "same")
            .await
            .unwrap()
            .unwrap()
            .id,
        winner.body.id
    );
    assert_eq!(
        observer
            .lookup(observer.root, "healthy")
            .await
            .unwrap()
            .unwrap()
            .id,
        good.body.id
    );
    assert!(v.lookup(v.root, "remote-only").await.unwrap().is_some());
    finish(&q, worker).await;
    assert!(
        !v.retire_writeback_ledger().await.unwrap(),
        "conflicted records lost their replay receipt"
    );
    drop(q);
    drop(v);
    let v = attach(&server, remote(&server).await).await;
    assert!(v.check_file_usable(bad.body.id).is_err());
    assert!(v.check_file_usable(good.body.id).is_ok());
}
#[tokio::test]
async fn failed_remote_publication_does_not_block_independent_local_admission() {
    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    v.create(v.root, "first", FILE).await.unwrap();
    server.state.deny_chunks.store(true, Ordering::SeqCst);
    let worker = tokio::spawn(q.clone().run());
    assert!(q.barrier().await.is_err());
    tokio::time::timeout(Duration::from_secs(2), v.create(v.root, "second", FILE))
        .await
        .unwrap()
        .unwrap();
    server.state.deny_chunks.store(false, Ordering::SeqCst);
    q.barrier().await.unwrap();
    let observer = remote(&server).await;
    assert!(
        observer
            .lookup(observer.root, "first")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        observer
            .lookup(observer.root, "second")
            .await
            .unwrap()
            .is_some()
    );
    finish(&q, worker).await;
}

#[tokio::test]
async fn deferred_cached_page_write_avoids_root_get_and_cannot_overwrite_a_foreign_edit() {
    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let loaded = v.create(v.root, "cached", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, &vec![1; 4096]).await.unwrap();
    file.commit().await.unwrap();
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    finish(&q, worker).await;
    drop(q);
    let origin = file.base.body.generation;
    let observer = remote(&server).await;
    let mut other = observer
        .file(observer.load(id).await.unwrap(), &server.cache)
        .unwrap();
    other.write(0, &vec![2; 4096]).await.unwrap();
    other.commit().await.unwrap();
    let q = v.enable_commit_queue().unwrap();
    let gets = server.state.root_gets.load(Ordering::SeqCst);
    file.write_cached(0, &vec![3; 4096], origin).await.unwrap();
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst), gets);
    file.commit().await.unwrap();
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    assert!(v.check_file_usable(id).is_err());
    let mut reader = observer
        .file(observer.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, 4096).await.unwrap(), vec![2; 4096]);
    assert!(
        v.journal()
            .unwrap()
            .namespace_records()
            .unwrap()
            .0
            .is_empty()
    );
    finish(&q, worker).await;
}

#[tokio::test]
async fn cold_metadata_get_does_not_hold_admission_and_stale_preparation_retries() {
    let server = Server::new();
    let base = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"local WAL",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let cold = base
        .create(base.root, "cold", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let warm = base
        .create(base.root, "warm", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    server.externalize(&base, cold).await;
    let key = base.physical_name(&base.inode_name(&cold).unwrap()).await;
    let v = attach(&server, remote(&server).await).await;
    v.load(warm).await.unwrap();
    let q = v.enable_commit_queue().unwrap();
    *server.state.block_get.lock().unwrap() = Some(key);
    let slow = tokio::spawn({
        let v = v.clone();
        async move { v.create(cold, "slow", FILE).await }
    });
    wait_for(|| server.state.get_started.load(Ordering::SeqCst) > 0).await;
    tokio::time::timeout(Duration::from_secs(1), v.create(warm, "fast", FILE))
        .await
        .unwrap()
        .unwrap();
    server.release();
    slow.await.unwrap().unwrap();
    let (a, b) = tokio::join!(v.create(warm, "same", FILE), v.create(warm, "same", FILE));
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    let observer = remote(&server).await;
    assert_eq!(observer.list(cold).await.unwrap().len(), 1);
    assert_eq!(observer.list(warm).await.unwrap().len(), 2);
    finish(&q, worker).await;
}

#[tokio::test]
async fn clean_shutdown_retires_the_ledger_and_the_same_cache_can_publish_again() {
    let server = Server::new();
    let v = configured(&server).await;
    let observer = remote(&server).await;
    let key = v.local_namespace().unwrap().ledger_key(&v.prefix);
    for i in 0..3 {
        let q = v.enable_commit_queue().unwrap();
        let worker = tokio::spawn(q.clone().run());
        v.create(v.root, &format!("entry-{i}"), FILE).await.unwrap();
        q.barrier().await.unwrap();
        assert!(
            v.retire_writeback_ledger().await.is_err(),
            "active publication lane retired its receipt"
        );
        assert!(observer.store.get(&key, 4096).await.unwrap().is_some());
        finish(&q, worker).await;
        assert!(v.retire_writeback_ledger().await.unwrap());
        assert!(observer.store.get(&key, 4096).await.unwrap().is_none());
        assert!(!v.retire_writeback_ledger().await.unwrap());
    }
    assert_eq!(observer.list(observer.root).await.unwrap().len(), 3);
}
#[tokio::test]
async fn lost_local_ack_preserves_the_ledger_until_recovery_retires_the_pending_record() {
    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    v.create(v.root, "applied", FILE).await.unwrap();
    let local = v.local_namespace().unwrap();
    let record = local.pending().pop().unwrap();
    let ns = v.store.namespace_store().unwrap();
    let tx = ns.begin().await.unwrap();
    let view = v.view(tx.clone());
    local.replay_remote(&view, &tx, &record).await.unwrap();
    local.write_ledger(&view, record.sequence).await.unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    assert!(
        !local.retire_ledger(&v).await.unwrap(),
        "deleted replay proof while a local record remained"
    );
    let puts = server.state.root_puts.load(Ordering::SeqCst);
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    assert_eq!(
        server.state.root_puts.load(Ordering::SeqCst),
        puts,
        "replayed an already published operation"
    );
    finish(&q, worker).await;
    assert!(v.retire_writeback_ledger().await.unwrap());
}

#[tokio::test]
async fn flock_namespace_wal_replay_rejects_the_recaptured_inode() {
    use crate::volume::flock::{LockMode, LockSession};
    let server = Server::new();
    let local = configured(&server).await;
    let remote = remote(&server).await;
    let inode = remote.create(remote.root, "locked", FILE).await.unwrap();
    let id = inode.body.id;
    let owner = LockSession::new(local.clone()).unwrap();
    let held = owner
        .try_acquire(id, LockMode::Exclusive)
        .await
        .unwrap()
        .unwrap();
    local
        .local_namespace()
        .unwrap()
        .refresh_if_needed(&local, true)
        .await
        .unwrap();
    let q = local.enable_commit_queue().unwrap();
    let loaded = local.load(id).await.unwrap();
    let mut f = local.file(loaded, &server.cache).unwrap();
    f.write_guarded(0, b"old deferred bytes", Some(held.fence))
        .await
        .unwrap();
    f.commit().await.unwrap();
    assert_eq!(remote.load(id).await.unwrap().body.size().unwrap(), 0);

    owner.expire_for_test().await.unwrap();
    let other = LockSession::new(remote.clone()).unwrap();
    other
        .try_acquire(id, LockMode::Exclusive)
        .await
        .unwrap()
        .unwrap();
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    assert!(local.journal().unwrap().conflict(id).unwrap().is_some());
    assert_eq!(remote.load(id).await.unwrap().body.size().unwrap(), 0);
    finish(&q, worker).await;
}

#[tokio::test]
async fn replay_recovers_a_matching_pack_uploaded_before_the_root_commit() {
    let server = Server::new();
    let v = configured(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let loaded = v.create(v.root, "prepared", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut file = v.file(loaded, &server.cache).unwrap();
    let data = vec![74; 4096];
    file.write(0, &data).await.unwrap();
    file.commit().await.unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 1);
    let observer = remote(&server).await;
    assert!(
        observer
            .lookup(observer.root, "prepared")
            .await
            .unwrap()
            .is_none()
    );
    drop(file);
    drop(q);
    drop(v);

    let resumed = attach(&server, remote(&server).await).await;
    let q = resumed.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    let mut reader = observer
        .file(observer.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, data.len()).await.unwrap(), data);
    finish(&q, worker).await;
}

#[tokio::test]
async fn wal_pack_survives_epoch_closure_and_restart_before_publication() {
    let server = Server::new();
    let observer;
    let id;
    let data = vec![79; 8192];
    let extra = crate::crypto::random_uuid().unwrap();
    let hold;
    {
        let v = configured(&server).await;
        let _queue = v.enable_commit_queue().unwrap();
        let loaded = v.create(v.root, "delayed", FILE).await.unwrap();
        id = loaded.body.id;
        let mut file = v.file(loaded, &server.cache).unwrap();
        file.write(0, &data).await.unwrap();
        file.commit().await.unwrap();
        observer = remote(&server).await;
        let pack = pieces(&file.base.body)[0].object;
        hold = format!(
            "unit/namespace/reservations/{}",
            uuid::Uuid::from_bytes(pack).simple()
        );
        let ns = observer.store.namespace_store().unwrap();
        let log = ns.get_reservation(&hold).await.unwrap();
        assert_eq!(log.epoch, u64::MAX);
        assert_eq!(log.members[0].key, observer.data_name(&pack));

        // Simulate a previous preparation that uploaded a different pack
        // for this receipt. Rebase must not release an admitted owner's holds.
        let journal = v.journal().unwrap();
        let (records, _) = journal.namespace_records().unwrap();
        let owner = records.iter().find_map(|r| r.owner).unwrap();
        journal.cache_object(extra, owner, vec![9; 32]).unwrap();
        ns.put_wal_pack(extra, vec![9; 32], false).await.unwrap();
        v.local_namespace()
            .unwrap()
            .abandon_uploads(owner)
            .await
            .unwrap();
        assert_eq!(ns.get_reservation(&hold).await.unwrap().epoch, u64::MAX);
        assert!(journal.cached_object(extra).unwrap().is_some());
    }
    // Simulate time passing by expiring every timed batch. A different
    // mount closes the epoch while this cache is offline.
    let ns = observer.store.namespace_store().unwrap();
    let logs: Vec<_> = server
        .state
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| k.starts_with("unit/namespace/reservations/"))
        .cloned()
        .collect();
    for key in logs {
        let mut batch = ns.get_reservation(&key).await.unwrap();
        if batch.epoch == u64::MAX {
            continue;
        }
        batch.epoch = 1;
        server
            .state
            .objects
            .lock()
            .unwrap()
            .get_mut(&key)
            .unwrap()
            .0 = ns.seal_gc(&key, &batch.encode().unwrap()).unwrap();
    }
    assert!(observer.collect_orphans(true).await.unwrap().expired_logs > 0);
    assert!(ns.gc_root().await.unwrap().0.gc.closed_epoch > 0);
    assert_eq!(ns.get_reservation(&hold).await.unwrap().epoch, u64::MAX);
    let v = attach(&server, remote(&server).await).await;
    let q = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    q.barrier().await.unwrap();
    assert!(v.journal().unwrap().conflict(id).unwrap().is_none());
    assert_ne!(ns.get_reservation(&hold).await.unwrap().epoch, u64::MAX);
    observer.collect_orphans(true).await.unwrap();
    assert!(!server.state.objects.lock().unwrap().contains_key(&hold));
    assert!(
        !server
            .state
            .objects
            .lock()
            .unwrap()
            .contains_key(&observer.data_name(&extra))
    );
    let mut reader = observer
        .file(observer.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, data.len()).await.unwrap(), data);
    finish(&q, worker).await;
}

#[tokio::test]
async fn abandoned_wal_upload_before_admission_is_released_on_restart() {
    use crate::volume::persistent_writeback::Receipt;
    let server = Server::new();
    let id = crate::crypto::random_uuid().unwrap();
    {
        let volume = configured(&server).await;
        let owner = Receipt {
            inode: volume.root,
            intent: crate::crypto::random_uuid().unwrap(),
            sequence: 1,
        };
        let journal = volume.journal().unwrap();
        journal.cache_object(id, owner, vec![12; 32]).unwrap();
        volume
            .store
            .namespace_store()
            .unwrap()
            .put_wal_pack(id, vec![12; 32], false)
            .await
            .unwrap();
    }
    let observer = remote(&server).await;
    let key = observer.data_name(&id);
    assert!(server.state.objects.lock().unwrap().contains_key(&key));
    let resumed = attach(&server, remote(&server).await).await;
    assert!(
        resumed
            .journal()
            .unwrap()
            .cached_object(id)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        observer
            .collect_orphans(true)
            .await
            .unwrap()
            .deleted_objects,
        1
    );
    assert!(!server.state.objects.lock().unwrap().contains_key(&key));
}
