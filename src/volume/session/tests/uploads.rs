use super::*;

#[tokio::test]
async fn lost_chunk_put_reply_leaves_an_orphan_and_retry_uses_a_fresh_name() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    *server.state.lose_put_once.lock().unwrap() = Some((false, true));
    let data = vec![7; 128 * 1024];
    file.write(0, &data).await.unwrap();
    assert!(file.commit().await.is_err());
    assert!(file.is_dirty());
    assert_eq!(server.state.completed.load(Ordering::SeqCst), 1);
    file.commit().await.unwrap();
    assert_eq!(server.state.completed.load(Ordering::SeqCst), 2);
    let mut reader = volume.file(file.base.clone(), &server.cache).unwrap();
    assert_eq!(reader.read(0, data.len()).await.unwrap(), data);
}

#[tokio::test]
async fn unapplied_chunk_put_connection_loss_fails_fsync_and_retry_keeps_bytes() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    *server.state.lose_put_once.lock().unwrap() = Some((false, false));
    let data = vec![9; 128 * 1024];
    file.write(0, &data).await.unwrap();
    assert!(file.commit().await.is_err());
    assert!(file.is_dirty());
    assert_eq!(
        volume
            .load(file.base.body.id)
            .await
            .unwrap()
            .body
            .size()
            .unwrap(),
        0
    );
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), 0);
    file.commit().await.unwrap();
    let mut reader = volume.file(file.base.clone(), &server.cache).unwrap();
    assert_eq!(reader.read(0, data.len()).await.unwrap(), data);
}

#[tokio::test]
async fn lost_inode_put_reply_requires_fresh_revision_without_deleting_packs() {
    let server = Server::new();
    let (volume, mut file) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    file.write(0, &vec![1; 128 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let retired = chunk_names(&volume, &file.base.body);
    *server.state.lose_put_once.lock().unwrap() = Some((true, true));
    let mut replacement = vec![2; 128 * 1024];
    replacement[..3].copy_from_slice(b"new");
    file.write(0, &replacement).await.unwrap();
    assert!(file.commit().await.is_err());
    assert!(file.is_dirty());
    file.commit().await.unwrap();
    assert!(!file.is_dirty());
    assert!(
        server
            .state
            .objects
            .lock()
            .unwrap()
            .contains_key(&retired[0])
    );
    let latest = volume.load(file.base.body.id).await.unwrap();
    assert_eq!(latest.etag, file.base.etag);
    let mut reader = volume.file(latest, &server.cache).unwrap();
    assert_eq!(reader.read(0, 3).await.unwrap(), b"new");
}

#[tokio::test]
async fn ambiguous_inode_put_preserves_previous_revision_without_readback() {
    let server = Server::new();
    let (volume, mut file) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    file.write(0, &vec![1; 128 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let retired = chunk_names(&volume, &file.base.body);
    let baseline = file.base.etag.clone();
    *server.state.lose_put_once.lock().unwrap() = Some((true, true));
    *server.state.deny_get_once.lock().unwrap() =
        Some(volume.inode_name(&file.base.body.id).unwrap());
    file.write(0, b"applied").await.unwrap();
    assert!(file.commit().await.is_err());
    assert!(file.is_dirty());
    assert_eq!(file.base.etag, baseline);
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), 0);
    assert!(
        server
            .state
            .objects
            .lock()
            .unwrap()
            .contains_key(&retired[0])
    );
    assert!(server.state.deny_get_once.lock().unwrap().take().is_some());
    // The ambiguous immutable revision upload did not publish the namespace root.
    // Its old committed inode and data remain visible.
    let latest = volume.load(file.base.body.id).await.unwrap();
    assert_eq!(latest.etag, baseline);
    let mut reader = volume.file(latest, &server.cache).unwrap();
    assert_eq!(reader.read(0, 7).await.unwrap(), vec![1; 7]);
}

#[tokio::test]
async fn truncated_chunk_download_does_not_cache_partial_plaintext_or_refresh_inode() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let data = vec![3; 128 * 1024];
    file.write(0, &data).await.unwrap();
    file.commit().await.unwrap();
    let mut reader = volume.file(file.base.clone(), &server.cache).unwrap();
    *server.state.truncate_get_once.lock().unwrap() =
        Some(chunk_names(&volume, &file.base.body)[0].clone());
    assert!(matches!(
        reader.read(0, data.len()).await,
        Err(Error::Other(_))
    ));
    assert!(reader.spool.is_cache_empty());
    assert_eq!(reader.base.etag, file.base.etag);
    assert_eq!(server.state.missing_gets.load(Ordering::SeqCst), 0);
    assert_eq!(reader.read(0, data.len()).await.unwrap(), data);
}

#[tokio::test]
async fn successful_cas_changes_references_and_retains_packs_until_volume_gc() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    file.write(0, &vec![1; 3 * 128 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let before = chunk_names(&volume, &file.base.body);
    file.write(128 * 1024, &vec![2; 128 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let after = chunk_names(&volume, &file.base.body);
    assert_eq!(before[0], after[0]);
    assert_ne!(before[1], after[1]);
    assert_eq!(before[2], after[2]);
    {
        let objects = server.state.objects.lock().unwrap();
        assert!(objects.contains_key(&before[1]));
        assert!(after.iter().all(|name| objects.contains_key(name)));
    }
    file.resize(3).unwrap();
    file.commit().await.unwrap();
    assert_eq!(file.read(0, 10).await.unwrap(), vec![1; 3]);
    let objects = server.state.objects.lock().unwrap();
    assert!(after.iter().all(|name| objects.contains_key(name)));
}

#[tokio::test]
async fn failed_publication_preserves_packs_and_success_does_not_depend_on_delete() {
    let server = Server::new();
    let (volume, mut file) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    file.write(0, &vec![1; 128 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let before = chunk_names(&volume, &file.base.body);
    let baseline = file.base.etag.clone();
    let mut replacement = vec![2; 128 * 1024];
    replacement[..3].copy_from_slice(b"new");
    file.write(0, &replacement).await.unwrap();
    server.state.deny_inode.store(true, Ordering::SeqCst);
    assert!(file.commit().await.is_err());
    assert_eq!(file.base.etag, baseline);
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), 0);
    assert!(
        server
            .state
            .objects
            .lock()
            .unwrap()
            .contains_key(&before[0])
    );
    server.state.deny_inode.store(false, Ordering::SeqCst);
    server.state.deny_delete.store(true, Ordering::SeqCst);
    file.commit().await.unwrap();
    assert_ne!(file.base.etag, baseline);
    assert!(!file.is_dirty());
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), 0);
    assert!(
        server
            .state
            .objects
            .lock()
            .unwrap()
            .contains_key(&before[0])
    );
    let mut reopened = volume
        .file(volume.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reopened.read(0, 3).await.unwrap(), b"new");
    // Cleanup is idempotent, including when the object is already absent.
    server.state.deny_delete.store(false, Ordering::SeqCst);
    volume.store.delete(&before[0]).await.unwrap();
    volume.store.delete(&before[0]).await.unwrap();
}

#[tokio::test]
async fn refresh_does_not_hide_a_background_upload_failure() {
    let server = Server::new();
    let (volume, mut remote) = server.file_with_single_record_packs(128 * 1024).await;
    let len = 5 * 128 * 1024;
    remote.write(0, &vec![0; len]).await.unwrap();
    remote.commit().await.unwrap();
    let mut local = volume.file(remote.base.clone(), &server.cache).unwrap();
    server.state.deny_chunks.store(true, Ordering::SeqCst);
    local.write(len as u64, &vec![8; 128 * 1024]).await.unwrap();
    local.uploads.drain(&volume).await;
    assert!(local.uploads.has_error());
    server.state.deny_chunks.store(false, Ordering::SeqCst);
    remote.write((len - 6) as u64, b"remote").await.unwrap();
    remote.commit().await.unwrap();
    local.refresh(false).await.unwrap();
    assert_eq!(local.read((len - 6) as u64, 6).await.unwrap(), b"remote");
    assert!(local.uploads.has_error());
    assert!(local.commit().await.is_err());
    assert_eq!(
        volume
            .load(local.base.body.id)
            .await
            .unwrap()
            .body
            .size()
            .unwrap(),
        len as u64
    );
    assert_eq!(
        local.read(len as u64, 128 * 1024).await.unwrap(),
        vec![8; 128 * 1024]
    );
    local.commit().await.unwrap();
    assert_eq!(local.size, (len + 128 * 1024) as u64);
}

#[tokio::test]
async fn repeated_commits_never_require_data_pack_deletion() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    file.write(0, &vec![1; 128 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let old = chunk_names(&volume, &file.base.body);
    *server.state.block_delete.lock().unwrap() = true;
    file.write(0, &vec![2; 128 * 1024]).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), file.commit())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), 0);
    assert!(server.state.objects.lock().unwrap().contains_key(&old[0]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uploads_precede_fsync_and_partial_append_preserves_committed_chunks() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let id = file.base.body.id;
    let bytes = vec![7; 128 * 1024 + 37];
    assert_eq!(file.write(0, &bytes).await.unwrap(), bytes.len());
    wait_for(|| server.state.completed.load(Ordering::SeqCst) >= 1).await;
    assert_eq!(volume.load(id).await.unwrap().body.size().unwrap(), 0);
    file.commit().await.unwrap();
    let before = pieces(&file.base.body);
    assert_eq!(
        before.iter().map(|p| p.len).collect::<Vec<_>>(),
        vec![128 * 1024, 37]
    );
    file.write(bytes.len() as u64, b"appended").await.unwrap();
    file.commit().await.unwrap();
    let after = pieces(&file.base.body);
    assert_eq!(&after[..2], before);
    assert_eq!(after[2].len, 8);
    let mut reader = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(
        reader.read(0, bytes.len() + 8).await.unwrap(),
        [bytes, b"appended".to_vec()].concat()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fsync_waits_for_its_uploads_and_later_writes_form_another_generation() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let id = file.base.body.id;
    *server.state.block.lock().unwrap() = true;
    file.write(0, &vec![1; 128 * 1024]).await.unwrap();
    wait_for(|| server.state.started.load(Ordering::SeqCst) > 0).await;
    let commit = tokio::spawn(async move {
        let result = file.commit().await;
        (file, result)
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!commit.is_finished());
    assert_eq!(volume.load(id).await.unwrap().body.size().unwrap(), 0);
    server.release();
    let (mut file, result) = commit.await.unwrap();
    result.unwrap();
    assert_eq!(file.base.body.generation, 1);
    file.write(file.size, b"next").await.unwrap();
    assert_eq!(
        volume.load(id).await.unwrap().body.size().unwrap(),
        128 * 1024
    );
    file.commit().await.unwrap();
    assert_eq!(file.base.body.generation, 2);
    assert_eq!(pieces(&file.base.body)[1].len, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_flight_snapshots_cannot_be_mutated_or_resurrected_after_truncate() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let id = file.base.body.id;
    *server.state.block.lock().unwrap() = true;
    file.write(0, &vec![1; 128 * 1024]).await.unwrap();
    file.write(0, &[9]).await.unwrap();
    server.release();
    file.commit().await.unwrap();
    let mut reader = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let bytes = reader.read(0, 128 * 1024).await.unwrap();
    assert_eq!(bytes[0], 9);
    assert!(bytes[1..].iter().all(|&b| b == 1));
    *server.state.block.lock().unwrap() = true;
    file.write(file.size, &vec![3; 128 * 1024]).await.unwrap();
    file.resize(10).unwrap();
    file.resize(300_000).unwrap();
    server.release();
    file.commit().await.unwrap();
    let mut reader = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let bytes = reader.read(0, 300_000).await.unwrap();
    assert_eq!(bytes[0], 9);
    assert!(bytes[1..10].iter().all(|&b| b == 1));
    assert!(bytes[10..].iter().all(|&b| b == 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_failure_is_reported_at_fsync_and_retry_keeps_local_data() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let id = file.base.body.id;
    server.state.deny_chunks.store(true, Ordering::SeqCst);
    let bytes = vec![5; 128 * 1024];
    assert_eq!(file.write(0, &bytes).await.unwrap(), bytes.len());
    wait_for(|| server.state.started.load(Ordering::SeqCst) > 0).await;
    assert!(file.commit().await.is_err());
    assert_eq!(volume.load(id).await.unwrap().body.size().unwrap(), 0);
    server.state.deny_chunks.store(false, Ordering::SeqCst);
    file.commit().await.unwrap();
    let mut reader = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, bytes.len()).await.unwrap(), bytes);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_inode_commit_never_reports_success_and_retry_reuses_uploaded_chunks() {
    let server = Server::new();
    let (volume, mut file) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    let id = file.base.body.id;
    file.write(0, &vec![6; 128 * 1024]).await.unwrap();
    wait_for(|| server.state.completed.load(Ordering::SeqCst) > 0).await;
    server.state.deny_inode.store(true, Ordering::SeqCst);
    assert!(file.commit().await.is_err());
    assert_eq!(volume.load(id).await.unwrap().body.size().unwrap(), 0);
    let uploads = server.state.started.load(Ordering::SeqCst);
    server.state.deny_inode.store(false, Ordering::SeqCst);
    file.commit().await.unwrap();
    assert_eq!(server.state.started.load(Ordering::SeqCst), uploads);
    assert_eq!(
        volume.load(id).await.unwrap().body.size().unwrap(),
        128 * 1024
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_upload_window_backpressures_writes_without_publishing_the_inode() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let id = file.base.body.id;
    *server.state.block.lock().unwrap() = true;
    file.write(0, &vec![1; 256 * 1024]).await.unwrap();
    wait_for(|| server.state.started.load(Ordering::SeqCst) == 2).await;
    let writer = tokio::spawn(async move {
        let result = file.write(file.size, &vec![2; 128 * 1024]).await;
        (file, result)
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!writer.is_finished());
    assert_eq!(server.state.started.load(Ordering::SeqCst), 2);
    assert_eq!(volume.load(id).await.unwrap().body.size().unwrap(), 0);
    server.release();
    let (mut file, result) = writer.await.unwrap();
    assert_eq!(result.unwrap(), 128 * 1024);
    file.commit().await.unwrap();
    assert_eq!(
        volume.load(id).await.unwrap().body.size().unwrap(),
        384 * 1024
    );
}

#[tokio::test]
async fn pack_collision_keeps_existing_bytes_and_retry_reseals_under_fresh_id() {
    let server = Server::new();
    let chunk = 128 * 1024;
    let (volume, mut file) = server
        .file_with_policy(WriterPolicy {
            chunk_size: chunk,
            pack_size: 4 * chunk,
            parallelism: 2,
        })
        .await;
    let data = vec![71; chunk];
    file.write(0, &data).await.unwrap();
    let first = file.uploads.staged_pieces().next().unwrap().object;
    let key = volume.data_name(&first);
    server
        .state
        .objects
        .lock()
        .unwrap()
        .insert(key.clone(), (vec![1, 2], "other".into()));
    assert!(file.commit().await.is_err());
    assert!(file.is_dirty());
    file.commit().await.unwrap();
    assert_eq!(server.state.objects.lock().unwrap()[&key].0, [1, 2]);
    assert_ne!(pieces(&file.base.body)[0].object, first);
    let mut reader = volume
        .file(volume.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, data.len()).await.unwrap(), data);
}
