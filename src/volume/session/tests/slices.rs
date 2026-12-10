use super::*;

#[tokio::test]
async fn copy_segments_follow_indexed_data_pending_writes_and_truncate() {
    use crate::volume::CopySegment;

    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(64 * 1024).await;
    for i in 0..32 {
        file.write(i * 8192, &[i as u8; 4096]).await.unwrap();
    }
    file.commit().await.unwrap();
    let mut file = volume
        .file(volume.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert!(matches!(file.base.body.content, InodeContent::Indexed(_)));
    assert!(matches!(
        file.read_copy_segment(3000, 6000).await.unwrap(),
        CopySegment::Data(bytes) if bytes == vec![0; 1096]
    ));
    assert!(matches!(
        file.read_copy_segment(4096, 6000).await.unwrap(),
        CopySegment::Hole(4096)
    ));

    file.write(5120, &[9; 1024]).await.unwrap();
    assert!(matches!(
        file.read_copy_segment(4096, 6000).await.unwrap(),
        CopySegment::Hole(1024)
    ));
    assert!(matches!(
        file.read_copy_segment(5120, 6000).await.unwrap(),
        CopySegment::Data(bytes) if bytes == vec![9; 1024]
    ));
    file.resize(6144).unwrap();
    file.resize(16384).unwrap();
    assert!(matches!(
        file.read_copy_segment(6144, 16384).await.unwrap(),
        CopySegment::Hole(10240)
    ));
    assert!(matches!(
        file.read_copy_segment(16384, 4096).await.unwrap(),
        CopySegment::Data(bytes) if bytes.is_empty()
    ));
}

#[tokio::test]
async fn repeated_small_fsync_uploads_only_patches_and_cold_reads_fetch_objects_once() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(8 * 1024 * 1024).await;
    let mut expected: Vec<u8> = (0..16 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    file.write(0, &expected).await.unwrap();
    file.commit().await.unwrap();
    let originals = chunk_names(&volume, &file.base.body);
    assert_eq!(originals.len(), 2);
    let uploaded = server.state.chunk_put_bytes.load(Ordering::SeqCst);
    // Reopen cold: the write path must not rely on a warm plaintext spool.
    file = volume
        .file(volume.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    for i in 0..128 {
        let offset = 1024 * 1024 + i * 8192;
        let patch = vec![i as u8; 4096];
        file.write(offset as u64, &patch).await.unwrap();
        file.commit().await.unwrap();
        expected[offset..offset + 4096].copy_from_slice(&patch);
    }
    assert!(
        server.state.chunk_gets.lock().unwrap().is_empty(),
        "overwriting slices must not download old data"
    );
    let actual = server.state.chunk_put_bytes.load(Ordering::SeqCst) - uploaded;
    assert_eq!(actual, 128 * (4096 + 24 + 16));
    eprintln!(
        "slice fsync regression: user=524288 bytes, data PUT={actual} bytes, data GET=0 bytes"
    );
    assert!(
        originals
            .iter()
            .all(|name| server.state.objects.lock().unwrap().contains_key(name))
    );
    let mut reader = volume
        .file(volume.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, expected.len()).await.unwrap(), expected);
    assert_eq!(reader.read(0, expected.len()).await.unwrap(), expected);
    {
        let gets = server.state.chunk_gets.lock().unwrap();
        assert_eq!(gets.len(), 130);
        assert!(gets.values().all(|&count| count == 1));
    }
    // Replace its final reference. Runtime keeps the object for volume-wide GC.
    file.write(0, &vec![9; 8 * 1024 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let objects = server.state.objects.lock().unwrap();
    assert!(objects.contains_key(&originals[0]));
    assert!(!chunk_names(&volume, &file.base.body).contains(&originals[0]));
    assert!(objects.contains_key(&originals[1]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overwrite_and_truncate_preserve_slices_of_in_flight_uploads() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    *server.state.block.lock().unwrap() = true;
    let mut expected = vec![7; 256 * 1024];
    file.write(0, &expected).await.unwrap();
    wait_for(|| server.state.started.load(Ordering::SeqCst) == 2).await;
    file.write(65536, &vec![3; 4096]).await.unwrap();
    expected[65536..65536 + 4096].fill(3);
    file.resize(200_000).unwrap();
    expected.truncate(200_000);
    server.release();
    file.commit().await.unwrap();
    let extents = pieces(&file.base.body);
    assert!(extents.iter().any(|p| p.chunk_offset > 0));
    assert!(extents.iter().any(|p| p.chunk_len > p.len));
    assert_eq!(server.state.completed.load(Ordering::SeqCst), 3);
    let mut reader = volume
        .file(volume.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, expected.len()).await.unwrap(), expected);
    reader.resize(256 * 1024).unwrap();
    reader.commit().await.unwrap();
    assert_eq!(
        reader.read(200_000, 256 * 1024 - 200_000).await.unwrap(),
        vec![0; 256 * 1024 - 200_000]
    );
}

#[tokio::test]
async fn dirty_patch_survives_fetching_surrounding_slices() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let mut expected = vec![8; 128 * 1024];
    file.write(0, &expected).await.unwrap();
    file.commit().await.unwrap();
    let mut writer = volume
        .file(volume.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    writer.write(70000, b"local").await.unwrap();
    expected[70000..70005].copy_from_slice(b"local");
    assert_eq!(writer.read(0, expected.len()).await.unwrap(), expected);
    writer.commit().await.unwrap();
    assert_eq!(writer.read(0, expected.len()).await.unwrap(), expected);
}
