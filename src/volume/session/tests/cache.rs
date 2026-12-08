use super::*;

#[tokio::test]
async fn joining_open_refreshes_clean_working_state_but_preserves_pending_writes() {
    let server = Server::new();
    let (volume, mut remote) = server.file_with_single_record_packs(128 * 1024).await;
    remote.write(0, b"old").await.unwrap();
    remote.commit().await.unwrap();
    let mut local = volume.file(remote.base.clone(), &server.cache).unwrap();
    assert_eq!(local.read(0, 3).await.unwrap(), b"old");
    remote.write(0, b"remote").await.unwrap();
    remote.commit().await.unwrap();
    local.validate_open().await.unwrap();
    assert_eq!(local.size, 6);
    assert_eq!(local.read(0, 6).await.unwrap(), b"remote");
    local.write(0, b"local!").await.unwrap();
    let baseline = local.base.etag.clone();
    remote.write(0, b"winner").await.unwrap();
    remote.commit().await.unwrap();
    // Joining a dirty inode does not silently replace or commit accepted data.
    local.validate_open().await.unwrap();
    assert_eq!(local.base.etag, baseline);
    assert!(local.is_dirty());
    assert_eq!(local.read(0, 6).await.unwrap(), b"local!");
    assert!(matches!(local.commit().await, Err(Error::Conflict)));
}

#[tokio::test]
async fn delayed_cached_pages_detect_remote_changes_after_clean_open_refresh() {
    let server = Server::new();
    let (volume, mut remote) = server.file_with_single_record_packs(128 * 1024).await;
    remote.write(0, &vec![1; 128 * 1024]).await.unwrap();
    remote.commit().await.unwrap();
    let mut local = volume.file(remote.base.clone(), &server.cache).unwrap();
    let origin = local.base.body.generation;
    local.read(0, 4096).await.unwrap();
    remote.write(0, b"remote").await.unwrap();
    remote.commit().await.unwrap();
    local.validate_open().await.unwrap();
    assert!(matches!(
        local.write_cached(0, &vec![8; 4096], origin).await,
        Err(Error::Conflict)
    ));
    assert!(!local.is_dirty());
    assert_eq!(local.read(0, 6).await.unwrap(), b"remote");
    // A different page remains mergeable; repeated local msync generations do
    // not conflict with this client's own earlier page writes.
    local
        .write_cached(4096, &vec![8; 4096], origin)
        .await
        .unwrap();
    local.commit().await.unwrap();
    local
        .write_cached(4096, &vec![9; 4096], origin)
        .await
        .unwrap();
    local.commit().await.unwrap();
    assert_eq!(local.read(4096, 4096).await.unwrap(), vec![9; 4096]);
    assert_eq!(local.read(0, 6).await.unwrap(), b"remote");
    assert!(matches!(
        local.write_cached(0, &[0], origin).await,
        Err(Error::Conflict)
    ));
    // Normal writes retain their existing current-baseline behavior.
    local.write(0, b"normal").await.unwrap();
    local.commit().await.unwrap();
}

#[tokio::test]
async fn cached_page_origin_checks_latest_inode_when_partial_references_keep_old_chunks_live() {
    let server = Server::new();
    let (volume, mut remote) = server.file_with_single_record_packs(128 * 1024).await;
    remote.write(0, &vec![1; 128 * 1024]).await.unwrap();
    remote.commit().await.unwrap();
    let mut local = volume.file(remote.base.clone(), &server.cache).unwrap();
    let origin = local.base.body.generation;
    remote.write(0, b"remote").await.unwrap();
    remote.commit().await.unwrap();
    assert!(matches!(
        local.write_cached(0, &vec![8; 4096], origin).await,
        Err(Error::Conflict)
    ));
    assert!(!local.is_dirty());
    assert_eq!(local.base.etag, remote.base.etag);
    assert_eq!(local.read(0, 6).await.unwrap(), b"remote");
}

#[tokio::test]
async fn final_mapped_release_can_commit_new_data_but_never_retry_a_failed_barrier() {
    let server = Server::new();
    let (_, mut local) = server
        .external_file_with_single_record_packs(128 * 1024)
        .await;
    local.write(0, &vec![1; 128 * 1024]).await.unwrap();
    local.commit().await.unwrap();
    let origin = local.base.body.generation;
    local.write_cached(0, &vec![2; 4096], origin).await.unwrap();
    assert!(local.needs_release_commit());
    server.state.deny_inode.store(true, Ordering::SeqCst);
    assert!(local.commit().await.is_err());
    assert!(!local.needs_release_commit());
    local
        .write_cached(4096, &vec![3; 4096], origin)
        .await
        .unwrap();
    assert!(!local.needs_release_commit());
    server.state.deny_inode.store(false, Ordering::SeqCst);
    local.commit().await.unwrap();
    assert!(!local.needs_release_commit());
    local.write_cached(0, &vec![4; 4096], origin).await.unwrap();
    assert!(local.needs_release_commit());
}

#[tokio::test]
async fn missing_old_chunk_refreshes_reader_and_invalidates_all_cached_indices() {
    let server = Server::new();
    let (volume, mut writer) = server.file_with_single_record_packs(128 * 1024).await;
    let len = 5 * 128 * 1024;
    writer.write(0, &vec![1; len]).await.unwrap();
    writer.commit().await.unwrap();
    let old_packs = chunk_names(&volume, &writer.base.body);
    let mut reader = volume.file(writer.base.clone(), &server.cache).unwrap();
    assert_eq!(reader.read(0, 1).await.unwrap(), [1]); // prefetch first four
    let mut prefix = vec![1; 128 * 1024];
    prefix[..5].copy_from_slice(b"first");
    let mut suffix = vec![1; 128 * 1024];
    suffix[128 * 1024 - 4..].copy_from_slice(b"last");
    writer.write(0, &prefix).await.unwrap();
    writer
        .write((len - 128 * 1024) as u64, &suffix)
        .await
        .unwrap();
    writer.commit().await.unwrap();
    collect_old_packs(&server, &volume, &old_packs, &writer.base.body);
    let bytes = reader.read(0, len).await.unwrap();
    assert_eq!(&bytes[..5], b"first");
    assert_eq!(&bytes[len - 4..], b"last");
    assert!(bytes[5..len - 4].iter().all(|b| *b == 1));
    assert_eq!(reader.base.etag, writer.base.etag);
    assert!(server.state.missing_gets.load(Ordering::SeqCst) > 0);
}

#[tokio::test]
async fn missing_old_chunk_refreshes_to_inline_or_sparse_eof_without_old_bytes() {
    let server = Server::new();
    let (volume, mut writer) = server.file_with_single_record_packs(128 * 1024).await;
    writer.write(0, &vec![7; 256 * 1024]).await.unwrap();
    writer.commit().await.unwrap();
    let old_packs = chunk_names(&volume, &writer.base.body);
    let mut reader = volume.file(writer.base.clone(), &server.cache).unwrap();
    writer.resize(3).unwrap();
    writer.write(0, b"new").await.unwrap();
    writer.commit().await.unwrap();
    collect_old_packs(&server, &volume, &old_packs, &writer.base.body);
    assert!(reader.read(128 * 1024, 10).await.unwrap().is_empty());
    assert_eq!(reader.size, 3);
    assert_eq!(reader.read(0, 10).await.unwrap(), b"new");

    writer.write(0, &vec![9; 256 * 1024]).await.unwrap();
    writer.commit().await.unwrap();
    let old_packs = chunk_names(&volume, &writer.base.body);
    let mut reader = volume.file(writer.base.clone(), &server.cache).unwrap();
    writer.resize(0).unwrap();
    writer.resize(512 * 1024).unwrap();
    writer.commit().await.unwrap();
    collect_old_packs(&server, &volume, &old_packs, &writer.base.body);
    assert_eq!(reader.read(100, 200).await.unwrap(), vec![0; 200]);
    assert_eq!(reader.size, 512 * 1024);
    assert_eq!(reader.base.etag, writer.base.etag);
}

#[tokio::test]
async fn explicit_refresh_preserves_dirty_bytes_and_explicit_metadata() {
    let server = Server::new();
    let (volume, mut remote) = server.file_with_single_record_packs(128 * 1024).await;
    let len = 5 * 128 * 1024;
    remote.write(0, &vec![0; len]).await.unwrap();
    remote.commit().await.unwrap();
    let mut local = volume.file(remote.base.clone(), &server.cache).unwrap();
    local.write(100, b"local").await.unwrap();
    local
        .update_metadata(
            &MetadataUpdate {
                mode: Some(0o600),
                ..Default::default()
            },
            (0, 0),
        )
        .unwrap();
    remote.write((len - 6) as u64, b"remote").await.unwrap();
    remote.commit().await.unwrap();
    local.refresh(false).await.unwrap();
    assert_eq!(local.read((len - 6) as u64, 6).await.unwrap(), b"remote");
    assert_eq!(local.read(100, 5).await.unwrap(), b"local");
    assert_eq!(local.metadata.mode, 0o600);
    local.commit().await.unwrap();
    let mut reader = volume.file(local.base.clone(), &server.cache).unwrap();
    assert_eq!(reader.read(100, 5).await.unwrap(), b"local");
    assert_eq!(reader.read((len - 6) as u64, 6).await.unwrap(), b"remote");
    assert_eq!(reader.metadata.mode, 0o600);
}

#[tokio::test]
async fn missing_current_chunk_is_an_io_error_without_repeated_refresh() {
    let server = Server::new();
    let (volume, mut writer) = server.file_with_single_record_packs(128 * 1024).await;
    writer.write(0, &vec![1; 128 * 1024]).await.unwrap();
    writer.commit().await.unwrap();
    let mut reader = volume.file(writer.base.clone(), &server.cache).unwrap();
    let names = chunk_names(&volume, &writer.base.body);
    server.state.objects.lock().unwrap().remove(&names[0]);
    assert!(matches!(reader.read(0, 1).await, Err(Error::ChunkMissing)));
    assert_eq!(server.state.missing_gets.load(Ordering::SeqCst), 1);
    assert_eq!(reader.base.etag, writer.base.etag);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn polling_advances_latest_cache_without_changing_open_snapshot() {
    use crate::volume::inode_cache::InodeCache;
    let server = Server::new();
    let (volume, mut writer) = server.file_with_single_record_packs(128 * 1024).await;
    let id = writer.base.body.id;
    writer.write(0, b"old").await.unwrap();
    writer.commit().await.unwrap();
    let loaded = volume.load(id).await.unwrap();
    let registry = InodeCache::new(volume.clone());
    registry.pin(&loaded);
    let old = registry.latest(id).unwrap();
    let mut reader = volume.file(loaded, &server.cache).unwrap();
    writer.write(0, b"new").await.unwrap();
    writer.commit().await.unwrap();
    let reopened_before_poll = registry.open(id).await.unwrap();
    assert!(reopened_before_poll.body.generation > old.body.generation);
    registry.poll_once().await;
    assert!(registry.latest(id).unwrap().body.generation > old.body.generation);
    assert_eq!(reader.read(0, 3).await.unwrap(), b"old");
    let mut reopened = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reopened.read(0, 3).await.unwrap(), b"new");
    registry.unpin(id);
    assert!(registry.latest(id).is_none());
}

#[tokio::test]
async fn changed_open_and_clean_session_validation_each_use_one_fresh_root() {
    use crate::volume::inode_cache::InodeCache;
    let server = Server::new();
    let (volume, mut writer) = server.file_with_single_record_packs(128 * 1024).await;
    writer.write(0, b"old").await.unwrap();
    writer.commit().await.unwrap();
    let loaded = volume.load(writer.base.body.id).await.unwrap();
    let registry = InodeCache::new(volume.clone());
    registry.pin(&loaded);
    let mut reader = volume.file(loaded, &server.cache).unwrap();
    writer.write(0, b"new").await.unwrap();
    writer.commit().await.unwrap();
    let before = server.state.root_gets.load(Ordering::SeqCst);
    let fresh = registry.open(writer.base.body.id).await.unwrap();
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 1);
    assert_eq!(fresh.etag, writer.base.etag);
    let before = server.state.root_gets.load(Ordering::SeqCst);
    reader.validate_open().await.unwrap();
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 1);
    assert_eq!(reader.read(0, 3).await.unwrap(), b"new");
}

#[tokio::test]
async fn polling_many_open_inodes_pins_one_root_and_keeps_old_readers() {
    use crate::volume::inode_cache::InodeCache;
    let server = Server::new();
    let (volume, mut writer) = server.file_with_single_record_packs(128 * 1024).await;
    let registry = InodeCache::new(volume.clone());
    registry.pin(&writer.base);
    for i in 20..28 {
        let loaded = volume
            .create_inode([i; 16], FILE, Default::default())
            .await
            .unwrap();
        registry.pin(&loaded);
    }
    let old = registry.latest(writer.base.body.id).unwrap();
    writer.write(0, b"fresh").await.unwrap();
    writer.commit().await.unwrap();
    let before = server.state.root_gets.load(Ordering::SeqCst);
    registry.poll_once().await;
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 1);
    assert_eq!(
        registry.latest(writer.base.body.id).unwrap().etag,
        writer.base.etag
    );
    assert_ne!(old.etag, writer.base.etag);
    let empty = InodeCache::new(volume);
    let before = server.state.root_gets.load(Ordering::SeqCst);
    empty.poll_once().await;
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst), before);
}
