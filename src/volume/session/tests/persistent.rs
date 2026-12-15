use super::*;
use crate::volume::persistent_writeback::{Options, SMALL_FILE_LIMIT};
fn options(server: &Server) -> Options {
    Options {
        directory: server.cache.join("encrypted-queue"),
        destination: server.endpoint.clone(),
        max_bytes: 16 * 1024 * 1024,
    }
}
fn fresh(volume: &Arc<Volume>) -> Arc<Volume> {
    let mut v = volume.cold_view();
    v.journal = Arc::default();
    v.packs = Arc::default();
    v.commits = Arc::default();
    v.resources = Arc::new(crate::volume::resources::Resources::default());
    Arc::new(v)
}
fn restart(volume: &Arc<Volume>, options: Options) -> Arc<Volume> {
    volume.journal.lock().unwrap().take();
    let v = fresh(volume);
    v.enable_persistent_writeback(options).unwrap();
    v
}
async fn configured(server: &Server) -> (Arc<Volume>, FileSession) {
    let (v, f) = server
        .file_with_policy(WriterPolicy {
            chunk_size: 128 * 1024,
            pack_size: 4 * 1024 * 1024,
            parallelism: 2,
        })
        .await;
    let id = f.base.body.id;
    drop(f);
    v.enable_persistent_writeback(options(server)).unwrap();
    let f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    (v, f)
}
#[tokio::test]
async fn acknowledged_small_writes_are_encrypted_on_disk_and_recovered_after_restart() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    let id = file.base.body.id;
    let bytes = b"secret plaintext sentinel for encrypted persistent cache";
    file.write(12, bytes).await.unwrap();
    file.update_metadata(
        &crate::volume::MetadataUpdate {
            mode: Some(0o640),
            ..Default::default()
        },
        (0, 0),
    )
    .unwrap();
    assert_eq!(file.spool.file_len(), 0);
    assert_eq!(v.journal().unwrap().pending(), 1);
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 0);
    for entry in std::fs::read_dir(options(&server).directory).unwrap() {
        let path = entry.unwrap().path();
        let cipher = std::fs::read(&path).unwrap();
        assert!(!cipher.windows(bytes.len()).any(|w| w == bytes));
    }
    drop(file);
    let recovered = restart(&v, options(&server));
    assert_eq!(
        recovered
            .recover_persistent_writeback(&server.cache)
            .await
            .unwrap(),
        1
    );
    assert_eq!(recovered.journal().unwrap().pending(), 0);
    let loaded = recovered.load(id).await.unwrap();
    assert_eq!(loaded.body.metadata.mode, 0o640);
    let mut file = recovered.file(loaded, &server.cache).unwrap();
    assert_eq!(
        file.read(0, 100).await.unwrap(),
        [vec![0; 12], bytes.to_vec()].concat()
    );
}
#[tokio::test]
async fn thirty_two_durable_files_use_independent_objects_and_one_root_commit() {
    let server = Server::new();
    let (v, first) = configured(&server).await;
    let mut files = vec![first];
    for i in 0..31 {
        let loaded = v
            .create_inode([i + 10; 16], FILE, Default::default())
            .await
            .unwrap();
        files.push(v.file(loaded, &server.cache).unwrap());
    }
    for (i, file) in files.iter_mut().enumerate() {
        file.write(0, &vec![i as u8; 4096]).await.unwrap();
    }
    let packs = server.state.pack_puts.load(Ordering::SeqCst);
    let namespace = v.store.namespace_store().unwrap();
    let commits = namespace.metrics().commits;
    let mut refs = files.iter_mut().collect::<Vec<_>>();
    for result in FileSession::commit_small_batch(&mut refs, &[false; 32]).await {
        result.unwrap();
    }
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst) - packs, 32);
    // Heartbeats may publish control-only roots during a slow CI run. The batch
    // must still linearize all 32 files through exactly one content commit.
    assert_eq!(namespace.metrics().commits - commits, 1);
    assert_eq!(v.journal().unwrap().pending(), 0);
    let mut objects = BTreeSet::new();
    for (i, f) in files.iter().enumerate() {
        assert!(objects.insert(pieces(&f.base.body)[0].object));
        let mut reader = v
            .file(v.load(f.base.body.id).await.unwrap(), &server.cache)
            .unwrap();
        assert_eq!(reader.read(0, 4096).await.unwrap(), vec![i as u8; 4096]);
    }
}
#[tokio::test]
async fn restart_batches_pending_files_and_preserves_sparse_resize_history() {
    let server = Server::new();
    let (v, mut first) = configured(&server).await;
    first.write(0, &vec![3; 4096]).await.unwrap();
    let id = first.base.body.id;
    first.commit().await.unwrap();
    first.resize(100).unwrap();
    first.resize(4096).unwrap();
    first.write(2000, b"patch").await.unwrap();
    let mut files = vec![first];
    for i in 0..7 {
        let l = v
            .create_inode([i + 20; 16], FILE, Default::default())
            .await
            .unwrap();
        let mut f = v.file(l, &server.cache).unwrap();
        f.write(0, &vec![7; 4096]).await.unwrap();
        files.push(f);
    }
    drop(files);
    let v = restart(&v, options(&server));
    let puts = server.state.pack_puts.load(Ordering::SeqCst);
    assert_eq!(
        v.recover_persistent_writeback(&server.cache).await.unwrap(),
        8
    );
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst) - puts, 8);
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    let mut wanted = vec![0; 4096];
    wanted[..100].fill(3);
    wanted[2000..2005].copy_from_slice(b"patch");
    assert_eq!(f.read(0, 4096).await.unwrap(), wanted);
}
#[tokio::test]
async fn recovery_refuses_a_same_inode_remote_edit_and_keeps_the_local_intent() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    let id = file.base.body.id;
    file.write(0, b"pending local").await.unwrap();
    let remote = fresh(&v);
    let mut other = remote
        .file(remote.load(id).await.unwrap(), &server.cache)
        .unwrap();
    other.write(0, b"remote writer").await.unwrap();
    other.commit().await.unwrap();
    drop(other);
    drop(file);
    let v = restart(&v, options(&server));
    let before = server.state.root_puts.load(Ordering::SeqCst);
    let generation = v
        .store
        .namespace_store()
        .unwrap()
        .gc_root()
        .await
        .unwrap()
        .0
        .generation;
    assert_eq!(
        v.recover_persistent_writeback(&server.cache).await.unwrap(),
        0
    );
    assert_eq!(server.state.root_puts.load(Ordering::SeqCst), before);
    assert_eq!(
        v.store
            .namespace_store()
            .unwrap()
            .gc_root()
            .await
            .unwrap()
            .0
            .generation,
        generation
    );
    assert_eq!(v.journal().unwrap().pending(), 1);
    assert!(v.file(v.load(id).await.unwrap(), &server.cache).is_err());
    let remote = fresh(&v);
    let mut reader = remote
        .file(remote.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, 100).await.unwrap(), b"remote writer");
}
#[tokio::test]
async fn lost_local_ack_does_not_replay_over_a_later_remote_commit() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    let id = file.base.body.id;
    file.write(0, b"original intent").await.unwrap();
    v.journal().unwrap().fail_ack.store(true, Ordering::SeqCst);
    assert!(file.commit().await.is_err());
    assert_eq!(v.journal().unwrap().pending(), 1);
    drop(file);
    let remote = fresh(&v);
    let mut later = remote
        .file(remote.load(id).await.unwrap(), &server.cache)
        .unwrap();
    later.resize(0).unwrap();
    later.write(0, b"newer remote version").await.unwrap();
    later.commit().await.unwrap();
    drop(later);
    let v = restart(&v, options(&server));
    let before = server.state.root_puts.load(Ordering::SeqCst);
    let generation = v
        .store
        .namespace_store()
        .unwrap()
        .gc_root()
        .await
        .unwrap()
        .0
        .generation;
    assert_eq!(
        v.recover_persistent_writeback(&server.cache).await.unwrap(),
        1
    );
    assert_eq!(server.state.root_puts.load(Ordering::SeqCst), before);
    assert_eq!(
        v.store
            .namespace_store()
            .unwrap()
            .gc_root()
            .await
            .unwrap()
            .0
            .generation,
        generation
    );
    assert_eq!(v.journal().unwrap().pending(), 0);
    let mut reader = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(reader.read(0, 100).await.unwrap(), b"newer remote version");
}
#[tokio::test]
async fn wrong_destination_corruption_and_second_owner_fail_before_remote_writes() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    file.write(0, b"preserve me").await.unwrap();
    assert!(
        fresh(&v)
            .enable_persistent_writeback(options(&server))
            .is_err()
    );
    drop(file);
    v.journal.lock().unwrap().take();
    let mut wrong = options(&server);
    wrong.destination = "different-bucket".into();
    assert!(fresh(&v).enable_persistent_writeback(wrong).is_err());
    let path = options(&server).directory.join("pending.sqlite");
    let db = rusqlite::Connection::open(&path).unwrap();
    let (key, mut bytes): (String, Vec<u8>) = db
        .query_row(
            "SELECT key,cipher FROM blobs WHERE kind=1 LIMIT 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let n = bytes.len();
    bytes[n - 1] ^= 1;
    db.execute(
        "UPDATE blobs SET cipher=? WHERE kind=1 AND key=?",
        rusqlite::params![bytes, key],
    )
    .unwrap();
    drop(db);
    let before = server.state.root_puts.load(Ordering::SeqCst);
    assert!(
        fresh(&v)
            .enable_persistent_writeback(options(&server))
            .is_err()
    );
    assert_eq!(server.state.root_puts.load(Ordering::SeqCst), before);
    assert!(path.exists());
}
#[tokio::test]
async fn upload_failure_retains_all_durable_members_for_restart() {
    let server = Server::new();
    let (v, first) = configured(&server).await;
    let mut files = vec![first];
    for i in 0..3 {
        let l = v
            .create_inode([i + 30; 16], FILE, Default::default())
            .await
            .unwrap();
        files.push(v.file(l, &server.cache).unwrap());
    }
    for f in &mut files {
        f.write(0, &vec![42; 4096]).await.unwrap();
    }
    server.state.deny_chunks.store(true, Ordering::SeqCst);
    let mut refs = files.iter_mut().collect::<Vec<_>>();
    assert!(
        FileSession::commit_small_batch(&mut refs, &[false; 4])
            .await
            .into_iter()
            .all(|r| r.is_err())
    );
    assert_eq!(v.journal().unwrap().pending(), 4);
    drop(files);
    server.state.deny_chunks.store(false, Ordering::SeqCst);
    let v = restart(&v, options(&server));
    assert_eq!(
        v.recover_persistent_writeback(&server.cache).await.unwrap(),
        4
    );
    assert_eq!(v.journal().unwrap().pending(), 0);
}
#[tokio::test]
async fn quota_does_not_evict_accepted_pending_data() {
    let server = Server::new();
    let (v, file) = server
        .file_with_policy(WriterPolicy {
            chunk_size: 128 * 1024,
            pack_size: 4 * 1024 * 1024,
            parallelism: 2,
        })
        .await;
    drop(file);
    let mut opts = options(&server);
    opts.max_bytes = 512 * 1024;
    v.enable_persistent_writeback(opts.clone()).unwrap();
    let mut accepted = 0;
    for i in 0..20 {
        let l = v
            .create_inode([i + 40; 16], FILE, Default::default())
            .await
            .unwrap();
        let mut f = v.file(l, &server.cache).unwrap();
        match f.write(0, &vec![i; SMALL_FILE_LIMIT]).await {
            Ok(_) => accepted += 1,
            Err(Error::Other(e)) => {
                assert_eq!(
                    e.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
                    Some(libc::ENOSPC)
                );
                break;
            }
            Err(e) => panic!("{e}"),
        }
    }
    assert!(accepted > 0 && accepted < 20);
    assert_eq!(v.journal().unwrap().pending(), accepted);
    let v = restart(&v, opts);
    assert_eq!(
        v.recover_persistent_writeback(&server.cache).await.unwrap(),
        accepted
    );
}

#[tokio::test]
async fn full_size_small_files_use_independent_objects_at_the_commit_barrier() {
    let server = Server::new();
    let (v, first) = server
        .file_with_policy(WriterPolicy {
            chunk_size: SMALL_FILE_LIMIT,
            pack_size: 4 * 1024 * 1024,
            parallelism: 2,
        })
        .await;
    let id = first.base.body.id;
    drop(first);
    v.enable_persistent_writeback(options(&server)).unwrap();
    let mut files = vec![v.file(v.load(id).await.unwrap(), &server.cache).unwrap()];
    for i in 0..3 {
        let loaded = v
            .create_inode([i + 90; 16], FILE, Default::default())
            .await
            .unwrap();
        files.push(v.file(loaded, &server.cache).unwrap());
    }
    for (i, f) in files.iter_mut().enumerate() {
        f.write(0, &vec![i as u8; SMALL_FILE_LIMIT]).await.unwrap();
        assert!(f.batchable());
        assert_eq!(f.spool.file_len(), 0);
    }
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 0);
    let mut refs = files.iter_mut().collect::<Vec<_>>();
    for result in FileSession::commit_small_batch(&mut refs, &[true; 4]).await {
        result.unwrap();
    }
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 4);
    assert_eq!(v.journal().unwrap().pending(), 0);
}

#[tokio::test]
async fn another_session_cannot_replace_an_acknowledged_local_intent() {
    let server = Server::new();
    let (v, mut first) = configured(&server).await;
    let id = first.base.body.id;
    let mut other = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    first.write(0, b"accepted durable bytes").await.unwrap();
    let receipt = first.persistent.unwrap();
    assert!(other.write(0, b"competing producer").await.is_err());
    assert_eq!(v.journal().unwrap().receipts().unwrap(), vec![receipt]);
    drop(first);
    drop(other);
    let v = restart(&v, options(&server));
    v.recover_persistent_writeback(&server.cache).await.unwrap();
    let mut reader = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(
        reader.read(0, 100).await.unwrap(),
        b"accepted durable bytes"
    );
}

#[tokio::test]
async fn a_live_disjoint_rebase_checkpoints_the_complete_rebased_intent() {
    let server = Server::new();
    let (v, mut local) = configured(&server).await;
    local.write(0, &vec![0; 4096]).await.unwrap();
    local.commit().await.unwrap();
    let id = local.base.body.id;
    let remote = fresh(&v);
    let mut other = remote
        .file(remote.load(id).await.unwrap(), &server.cache)
        .unwrap();
    local.write(10, b"local").await.unwrap();
    other.write(100, b"remote").await.unwrap();
    other.commit().await.unwrap();
    local.refresh(false).await.unwrap();
    // The replacement checkpoint records the new baseline and still belongs to
    // the same producer. A crash here must retain both disjoint edits.
    drop(local);
    drop(other);
    let v = restart(&v, options(&server));
    v.recover_persistent_writeback(&server.cache).await.unwrap();
    let mut reader = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    let mut wanted = vec![0; 4096];
    wanted[10..15].copy_from_slice(b"local");
    wanted[100..106].copy_from_slice(b"remote");
    assert_eq!(reader.read(0, 4096).await.unwrap(), wanted);
}

#[tokio::test]
async fn pending_startup_recovery_blocks_new_checkpoints() {
    let server = Server::new();
    let (v, mut first) = configured(&server).await;
    first.write(0, b"survives restart").await.unwrap();
    drop(first);
    let v = restart(&v, options(&server));
    let loaded = v
        .create_inode([110; 16], FILE, Default::default())
        .await
        .unwrap();
    let mut other = v.file(loaded, &server.cache).unwrap();
    assert!(
        other
            .write(0, b"cannot hide unrecovered work")
            .await
            .is_err()
    );
    assert_eq!(v.journal().unwrap().pending(), 1);
    v.recover_persistent_writeback(&server.cache).await.unwrap();
    other.checkpoint_local().unwrap();
    other.commit().await.unwrap();
    assert_eq!(v.journal().unwrap().pending(), 0);
}

#[tokio::test]
async fn unpublished_share_construction_does_not_create_recovery_records() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    v.create_inode(v.root, crate::format::inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let id = file.base.body.id;
    file.write(0, &vec![17; 4096]).await.unwrap();
    file.commit().await.unwrap();
    let cloned = v
        .clone_file_for_share(id, v.root, "share-copy", &server.cache)
        .await
        .unwrap();
    assert_eq!(v.journal().unwrap().pending(), 0);
    let mut reader = v.file(cloned, &server.cache).unwrap();
    assert_eq!(reader.read(0, 4096).await.unwrap(), vec![17; 4096]);
}

#[tokio::test]
async fn ambiguous_publication_adopts_foreign_size_and_bytes_without_relabelling_its_generation() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    let id = file.base.body.id;
    let origin = file.base.body.generation;
    file.write(0, &vec![9; 4096]).await.unwrap();
    let body = file.prepare_commit().await.unwrap().unwrap();
    // The server applied this publication, but the session never got its ACK.
    v.publish_file(&file.base, body).await.unwrap();
    let remote = fresh(&v);
    let mut other = remote
        .file(remote.load(id).await.unwrap(), &server.cache)
        .unwrap();
    other.resize(0).unwrap();
    other.write(0, b"new remote bytes").await.unwrap();
    other.commit().await.unwrap();
    file.refresh(false).await.unwrap();
    assert_eq!(v.journal().unwrap().pending(), 0);
    assert_eq!(file.size, 16);
    assert_eq!(file.read(0, 4096).await.unwrap(), b"new remote bytes");
    assert!(matches!(
        file.write_cached(0, b"stale", origin).await,
        Err(Error::Conflict)
    ));
}

#[tokio::test]
async fn a_lost_ack_can_be_finished_before_refreshing_to_a_different_remote_receipt() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    let id = file.base.body.id;
    file.write(0, b"local").await.unwrap();
    v.journal().unwrap().fail_ack.store(true, Ordering::SeqCst);
    assert!(file.commit().await.is_err());
    let remote = fresh(&v);
    let mut opts = options(&server);
    opts.directory = server.cache.join("other-encrypted-queue");
    remote.enable_persistent_writeback(opts).unwrap();
    let mut other = remote
        .file(remote.load(id).await.unwrap(), &server.cache)
        .unwrap();
    other.resize(0).unwrap();
    other.write(0, b"remote").await.unwrap();
    other.commit().await.unwrap();
    file.refresh(false).await.unwrap();
    assert_eq!(v.journal().unwrap().pending(), 0);
    assert_eq!(file.read(0, 100).await.unwrap(), b"remote");
    file.write(0, b"next").await.unwrap();
    file.commit().await.unwrap();
    assert_eq!(v.journal().unwrap().pending(), 0);
}

#[tokio::test]
async fn failed_checkpoint_syncs_never_retire_the_previous_acknowledged_record() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    file.write(0, b"acknowledged").await.unwrap();
    let receipt = file.persistent.unwrap();
    for bytes in [
        b"first failed checkpoint".as_slice(),
        b"second failed checkpoint",
    ] {
        v.journal()
            .unwrap()
            .fail_checkpoint_sync
            .store(true, Ordering::SeqCst);
        assert!(file.write(0, bytes).await.is_err());
        assert!(
            v.journal().unwrap().intent(receipt).is_ok(),
            "an unsynced replacement retired acknowledged data"
        );
    }
    file.checkpoint_local().unwrap();
    assert!(
        v.journal().unwrap().intent(receipt).is_err(),
        "the synced complete replacement may retire its predecessor"
    );
    file.commit().await.unwrap();
    assert_eq!(v.journal().unwrap().pending(), 0);
}

#[tokio::test]
async fn encrypted_write_yields_the_single_runtime_thread_while_sqlite_is_busy() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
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
    let write = tokio::spawn(async move {
        file.write(0, b"durable").await.unwrap();
        file
    });
    let before = std::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        before.elapsed() < Duration::from_millis(250),
        "journal wait blocked the runtime timer"
    );
    assert!(
        !write.is_finished(),
        "write acknowledged before the WAL job could commit"
    );
    release.join().unwrap();
    held.await.unwrap().unwrap();
    let mut file = write.await.unwrap();
    file.commit().await.unwrap();
}

#[tokio::test]
async fn existing_private_queue_needs_no_read_permission_on_its_ancestors() {
    use std::os::unix::fs::PermissionsExt;
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    let parent = server.cache.join("search-only");
    let path = parent.join("private");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o111)).unwrap();
    let result = v.enable_persistent_writeback(Options {
        directory: path,
        destination: server.endpoint.clone(),
        max_bytes: 1024 * 1024,
    });
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    result.unwrap();
}
#[test]
fn nested_queue_creation_is_private_and_does_not_chmod_existing_directories() {
    use std::os::unix::fs::PermissionsExt;
    let root = std::env::temp_dir().join(format!(
        "simultafs-durable-dir-{}",
        uuid::Uuid::from_bytes(crypto::random_uuid().unwrap())
    ));
    let path = root.join("a/b");
    crate::volume::persistent_writeback::prepare_directory(&path).unwrap();
    for p in [&root, &root.join("a"), &path] {
        assert_eq!(
            std::fs::metadata(p).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(crate::volume::persistent_writeback::prepare_directory(&path).is_err());
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o755
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn small_spools_allocate_written_bytes_and_release_clean_buffers() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    assert_eq!(file.spool.memory_len(), 0);
    file.write(13, b"secret").await.unwrap();
    assert_eq!(file.spool.memory_len(), 19);
    file.resize(64 * 1024).unwrap();
    assert_eq!(file.spool.memory_len(), 19);
    file.resize(3).unwrap();
    assert_eq!(file.spool.memory_len(), 3);
    file.resize(64 * 1024).unwrap();
    assert_eq!(file.read(13, 6).await.unwrap(), vec![0; 6]);
    file.write(5, b"kept").await.unwrap();
    file.commit().await.unwrap();
    file.evict_clean_spool().unwrap();
    assert_eq!(file.spool.memory_len(), 0);
    assert_eq!(file.read(5, 4).await.unwrap(), b"kept");
    let mut empty = v
        .file(
            v.create_inode([97; 16], FILE, Default::default())
                .await
                .unwrap(),
            &server.cache,
        )
        .unwrap();
    empty.commit().await.unwrap();
    v.resources
        .configure(crate::volume::resources::Limits {
            memory_bytes: 256 * 1024,
            spool_bytes: 1024 * 1024,
        })
        .unwrap();
    let before = v.resources.usage().0;
    let readers = (0..96)
        .map(|_| v.file(empty.base.clone(), &server.cache).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(v.resources.usage().0, before);
    assert!(readers.iter().all(|f| f.spool.memory_len() == 0));
}

#[tokio::test]
async fn a_dead_producer_is_adopted_without_losing_durable_patches_or_resize_history() {
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    let id = file.base.body.id;
    file.write(0, &vec![3; 4096]).await.unwrap();
    file.commit().await.unwrap();
    file.resize(100).unwrap();
    file.resize(4096).unwrap();
    file.write(2000, b"queued").await.unwrap();
    assert!(
        v.file(v.load(id).await.unwrap(), &server.cache).is_err(),
        "live producer was stolen"
    );
    drop(file);
    let mut resumed = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    let mut expected = vec![0; 4096];
    expected[..100].fill(3);
    expected[2000..2006].copy_from_slice(b"queued");
    assert_eq!(resumed.read(0, 4096).await.unwrap(), expected);
    resumed.write(0, b"later").await.unwrap();
    expected[..5].copy_from_slice(b"later");
    resumed.commit().await.unwrap();
    assert_eq!(v.journal().unwrap().pending(), 0);
    drop(resumed);
    let mut reader = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(reader.read(0, 4096).await.unwrap(), expected);
}
#[tokio::test]
async fn adopting_pending_bytes_in_an_indexed_base_preserves_writes_into_sparse_holes() {
    let server = Server::new();
    let (v, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    for n in 0..40 {
        file.write(n * 100, b"x").await.unwrap();
    }
    file.commit().await.unwrap();
    let id = file.base.body.id;
    drop(file);
    v.enable_persistent_writeback(options(&server)).unwrap();
    let loaded = v.load(id).await.unwrap();
    assert!(matches!(loaded.body.content, InodeContent::Indexed(_)));
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(50, b"durable").await.unwrap();
    drop(file);
    let mut resumed = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(resumed.read(50, 7).await.unwrap(), b"durable");
    resumed.commit().await.unwrap();
    drop(resumed);
    let mut reader = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(reader.read(50, 7).await.unwrap(), b"durable");
}

#[tokio::test]
async fn flock_data_wal_cannot_relabel_a_revoked_grant_during_recovery() {
    use crate::volume::flock::{LockMode, LockSession};
    let server = Server::new();
    let (v, mut file) = configured(&server).await;
    let id = file.base.body.id;
    let owner = LockSession::new(v.clone()).unwrap();
    let held = owner
        .try_acquire(id, LockMode::Exclusive)
        .await
        .unwrap()
        .unwrap();
    file.write_guarded(0, b"pending", Some(held.fence))
        .await
        .unwrap();
    let journal = v.journal().unwrap();
    assert_eq!(
        journal.intent(file.persistent.unwrap()).unwrap().fence,
        Some(held.fence)
    );
    drop(journal);
    drop(file);
    owner.expire_for_test().await.unwrap();
    let other = LockSession::new(fresh(&v)).unwrap();
    other
        .try_acquire(id, LockMode::Exclusive)
        .await
        .unwrap()
        .unwrap();

    let recovered = restart(&v, options(&server));
    assert_eq!(
        recovered
            .recover_persistent_writeback(&server.cache)
            .await
            .unwrap(),
        0
    );
    assert_eq!(recovered.journal().unwrap().pending(), 1);
    assert!(recovered.journal().unwrap().conflict(id).unwrap().is_some());
    assert_eq!(recovered.load(id).await.unwrap().body.size().unwrap(), 0);
}
