use super::*;

#[tokio::test]
async fn hole_punch_merges_disjoint_writes_and_rejects_overlap() {
    let server = Server::new();
    let (volume, mut first) = server.file_with_single_record_packs(128 * 1024).await;
    first.write(0, &vec![1; 4096]).await.unwrap();
    first.commit().await.unwrap();
    let id = first.base.body.id;
    let mut second = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    first.punch_hole(1024, 1024, false).await.unwrap();
    first.write(8192, b"extend").await.unwrap();
    first.punch_hole(8192, 6, false).await.unwrap();
    second.write(600, b"other").await.unwrap();
    second.commit().await.unwrap();
    first.commit().await.unwrap();
    assert_eq!(first.read(600, 5).await.unwrap(), b"other");
    assert_eq!(first.read(1024, 1024).await.unwrap(), vec![0; 1024]);
    assert_eq!(first.size, 8198);
    assert_eq!(first.read(8192, 6).await.unwrap(), vec![0; 6]);

    let mut remote = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    first.punch_hole(600, 5, false).await.unwrap();
    remote.write(601, b"new").await.unwrap();
    remote.commit().await.unwrap();
    assert!(matches!(first.commit().await, Err(Error::Conflict)));
    assert_eq!(first.read(600, 5).await.unwrap(), vec![0; 5]);
    assert_eq!(remote.read(600, 5).await.unwrap(), b"onewr");
}

#[tokio::test]
async fn stale_write_merges_partial_references_at_commit() {
    let server = Server::new();
    let (volume, mut remote) = server.file_with_single_record_packs(128 * 1024).await;
    remote.write(0, &vec![0; 128 * 1024]).await.unwrap();
    remote.commit().await.unwrap();
    let mut stale = volume.file(remote.base.clone(), &server.cache).unwrap();
    remote.write(100, b"remote").await.unwrap();
    remote.commit().await.unwrap();
    stale.write(200, b"local").await.unwrap();
    stale.commit().await.unwrap();
    assert_eq!(stale.read(100, 6).await.unwrap(), b"remote");
    assert_eq!(stale.read(200, 5).await.unwrap(), b"local");
}

#[tokio::test]
async fn refresh_preserves_local_shrink_extend_holes_and_conflicts_keep_dirty_data() {
    let server = Server::new();
    let (volume, mut remote) = server.file_with_single_record_packs(128 * 1024).await;
    remote.write(0, &vec![7; 5 * 128 * 1024]).await.unwrap();
    remote.commit().await.unwrap();
    let mut local = volume.file(remote.base.clone(), &server.cache).unwrap();
    local.resize(600_000).unwrap();
    local.resize(620_000).unwrap();
    local.write(0, b"local").await.unwrap();
    remote.write(550_000, b"remote").await.unwrap();
    remote.commit().await.unwrap();
    local.refresh(false).await.unwrap();
    assert_eq!(local.read(550_000, 6).await.unwrap(), b"remote");
    assert_eq!(local.size, 620_000);
    assert_eq!(local.read(610_000, 10).await.unwrap(), [0; 10]);
    local.commit().await.unwrap();
    let mut reader = volume.file(local.base.clone(), &server.cache).unwrap();
    assert_eq!(reader.read(0, 5).await.unwrap(), b"local");
    assert_eq!(reader.read(550_000, 6).await.unwrap(), b"remote");
    assert_eq!(reader.read(600_000, 20_000).await.unwrap(), vec![0; 20_000]);

    let mut other = volume.file(local.base.clone(), &server.cache).unwrap();
    local.write(0, b"dirty").await.unwrap();
    other.write(0, b"winner").await.unwrap();
    other.write(550_000, b"changed").await.unwrap();
    other.commit().await.unwrap();
    assert!(matches!(local.refresh(false).await, Err(Error::Conflict)));
    assert!(local.is_dirty());
    assert_eq!(local.read(0, 5).await.unwrap(), b"dirty");
    assert!(matches!(local.commit().await, Err(Error::Conflict)));
}

#[tokio::test]
async fn stale_merge_preserves_live_slices_and_conflict_never_deletes_predecessor() {
    let server = Server::new();
    let (volume, mut first) = server.file_with_single_record_packs(128 * 1024).await;
    first.write(0, &vec![0; 128 * 1024]).await.unwrap();
    first.commit().await.unwrap();
    let original = chunk_names(&volume, &first.base.body);
    let mut second = volume.file(first.base.clone(), &server.cache).unwrap();
    first.write(100, b"first").await.unwrap();
    second.write(200, b"second").await.unwrap();
    first.commit().await.unwrap();
    let predecessor = chunk_names(&volume, &first.base.body);
    assert!(
        server
            .state
            .objects
            .lock()
            .unwrap()
            .contains_key(&original[0])
    );
    first.write(200, b"conflict").await.unwrap();
    second.commit().await.unwrap();
    assert!(
        server
            .state
            .objects
            .lock()
            .unwrap()
            .contains_key(&predecessor[0])
    );
    let mut reader = volume.file(second.base.clone(), &server.cache).unwrap();
    assert_eq!(reader.read(100, 5).await.unwrap(), b"first");
    assert_eq!(reader.read(200, 6).await.unwrap(), b"second");
    let before_conflict = server.state.delete_started.load(Ordering::SeqCst);
    assert!(matches!(first.commit().await, Err(Error::Conflict)));
    assert_eq!(
        server.state.delete_started.load(Ordering::SeqCst),
        before_conflict
    );
    assert_eq!(
        volume.load(first.base.body.id).await.unwrap().etag,
        second.base.etag
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disjoint_writes_merge_inside_one_chunk_and_overlaps_conflict() {
    let server = Server::new();
    let (volume, mut original) = server.file_with_single_record_packs(128 * 1024).await;
    let id = original.base.body.id;
    original.write(0, &vec![0; 256 * 1024]).await.unwrap();
    original.commit().await.unwrap();
    let mut a = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let mut b = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    a.write(100, b"aaaa").await.unwrap();
    b.write(200, b"bbbb").await.unwrap();
    a.commit().await.unwrap();
    b.commit().await.unwrap();
    let mut reader = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(100, 4).await.unwrap(), b"aaaa");
    assert_eq!(reader.read(200, 4).await.unwrap(), b"bbbb");
    let mut a = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let mut b = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    a.write(100, b"1111").await.unwrap();
    b.write(102, b"2222").await.unwrap();
    a.commit().await.unwrap();
    assert!(matches!(b.commit().await, Err(Error::Conflict)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inline_disjoint_merge_and_append_first_cas_wins() {
    let server = Server::new();
    let (volume, mut original) = server.file_with_single_record_packs(128 * 1024).await;
    let id = original.base.body.id;
    original.write(0, &[0; 100]).await.unwrap();
    original.commit().await.unwrap();
    let mut a = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let mut b = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    a.write(0, b"one").await.unwrap();
    b.write(10, b"two").await.unwrap();
    b.commit().await.unwrap();
    a.commit().await.unwrap();
    let mut a = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let mut b = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    a.write(100, b"loser").await.unwrap();
    b.write(100, b"winner").await.unwrap();
    b.commit().await.unwrap();
    assert!(matches!(a.commit().await, Err(Error::Conflict)));
    let mut reader = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(100, 10).await.unwrap(), b"winner");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn metadata_permissions_persist_and_merge_preserves_other_fields() {
    use crate::volume::MetadataUpdate;
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let id = file.base.body.id;
    file.update_metadata(
        &MetadataUpdate {
            uid: Some(1000),
            gid: Some(2000),
            mode: Some(0o640),
            ..Default::default()
        },
        (0, 0),
    )
    .unwrap();
    file.commit().await.unwrap();
    assert!(
        file.update_metadata(
            &MetadataUpdate {
                mode: Some(0o777),
                ..Default::default()
            },
            (1001, 2000)
        )
        .is_err()
    );
    assert!(
        file.update_metadata(
            &MetadataUpdate {
                uid: Some(1001),
                ..Default::default()
            },
            (1000, 2000)
        )
        .is_err()
    );
    file.update_metadata(
        &MetadataUpdate {
            mode: Some(0o600),
            ..Default::default()
        },
        (1000, 2000),
    )
    .unwrap();
    file.commit().await.unwrap();
    let loaded = volume.load(id).await.unwrap();
    assert_eq!(
        (
            loaded.body.metadata.uid,
            loaded.body.metadata.gid,
            loaded.body.metadata.mode
        ),
        (1000, 2000, 0o600)
    );
    file.write(0, &[0; 100]).await.unwrap();
    file.commit().await.unwrap();
    let mut writer = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    writer.write(0, b"data").await.unwrap();
    volume
        .update_metadata(
            id,
            &MetadataUpdate {
                mode: Some(0o640),
                ..Default::default()
            },
            (1000, 2000),
        )
        .await
        .unwrap();
    writer.commit().await.unwrap();
    let final_inode = volume.load(id).await.unwrap();
    assert_eq!(final_inode.body.metadata.mode, 0o640);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_and_disjoint_existing_write_merge_but_two_appends_do_not() {
    let server = Server::new();
    let (volume, mut initial) = server.file_with_single_record_packs(128 * 1024).await;
    let id = initial.base.body.id;
    initial.write(0, &[0; 100]).await.unwrap();
    initial.commit().await.unwrap();
    let mut overwrite = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let mut append = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    overwrite.write(0, b"new").await.unwrap();
    append.write(100, b"tail").await.unwrap();
    overwrite.commit().await.unwrap();
    append.commit().await.unwrap();
    let mut reader = volume
        .file(volume.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, 3).await.unwrap(), b"new");
    assert_eq!(reader.read(100, 4).await.unwrap(), b"tail");
}

#[tokio::test]
async fn sparse_extents_do_not_upload_zero_objects_and_survive_split_shrink_extend() {
    let server = Server::new();
    let (v, mut f) = server.file_with_single_record_packs(128 * 1024).await;
    let id = f.base.body.id;
    let before = server.state.started.load(Ordering::SeqCst);
    f.resize(1 << 34).unwrap();
    f.commit().await.unwrap();
    assert_eq!(server.state.started.load(Ordering::SeqCst), before);
    let InodeContent::Chunks(c) = &f.base.body.content else {
        panic!()
    };
    assert!(c.extents.is_empty());
    assert_eq!(c.size, f.size);
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(f.read((1 << 34) - 16, 16).await.unwrap(), vec![0; 16]);
    f.write(1 << 33, b"middle").await.unwrap();
    f.commit().await.unwrap();
    assert_eq!(server.state.started.load(Ordering::SeqCst), before + 1);
    assert_eq!(
        f.read((1 << 33) - 3, 12).await.unwrap(),
        b"\0\0\0middle\0\0\0"
    );
    f.resize(1 << 32).unwrap();
    f.commit().await.unwrap();
    f.resize(1 << 34).unwrap();
    f.commit().await.unwrap();
    assert_eq!(f.read(1 << 33, 6).await.unwrap(), vec![0; 6]);
    assert_eq!(server.state.started.load(Ordering::SeqCst), before + 1);
}

#[tokio::test]
async fn shrink_merges_prefix_edits_but_conflicts_with_removed_bytes_and_append() {
    let server = Server::new();
    let (v, mut seed) = server.file_with_single_record_packs(128 * 1024).await;
    seed.write(0, &vec![3; 300_000]).await.unwrap();
    seed.commit().await.unwrap();
    let base = seed.base.clone();
    let mut truncate = v.file(base.clone(), &server.cache).unwrap();
    let mut prefix = v.file(base.clone(), &server.cache).unwrap();
    let mut old = v.file(base.clone(), &server.cache).unwrap();
    old.write(250_000, b"gone").await.unwrap();
    truncate.resize(200_000).unwrap();
    prefix.write(10, b"prefix").await.unwrap();
    prefix.commit().await.unwrap();
    truncate.commit().await.unwrap();
    assert_eq!(truncate.size, 200_000);
    assert_eq!(truncate.read(10, 6).await.unwrap(), b"prefix");
    assert!(matches!(old.commit().await, Err(Error::Conflict)));
    let base = truncate.base.clone();
    let mut a = v.file(base.clone(), &server.cache).unwrap();
    let mut b = v.file(base, &server.cache).unwrap();
    a.resize(100_000).unwrap();
    b.write(200_000, b"append").await.unwrap();
    a.commit().await.unwrap();
    assert!(matches!(b.commit().await, Err(Error::Conflict)));
    let mut a = v.file(a.base.clone(), &server.cache).unwrap();
    let mut b = v.file(a.base.clone(), &server.cache).unwrap();
    a.resize(90_000).unwrap();
    b.resize(80_000).unwrap();
    b.commit().await.unwrap();
    assert!(matches!(a.commit().await, Err(Error::Conflict)));
}

#[tokio::test]
async fn equal_byte_and_aba_writes_still_conflict_and_metadata_equal_values_succeed() {
    let server = Server::new();
    let (v, mut seed) = server.file_with_single_record_packs(128 * 1024).await;
    seed.write(0, b"abcdef").await.unwrap();
    seed.commit().await.unwrap();
    let mut a = v.file(seed.base.clone(), &server.cache).unwrap();
    let mut b = v.file(seed.base.clone(), &server.cache).unwrap();
    a.write(0, b"a").await.unwrap();
    b.write(0, b"a").await.unwrap();
    a.commit().await.unwrap();
    assert!(matches!(b.commit().await, Err(Error::Conflict)));
    let mut stale = v.file(a.base.clone(), &server.cache).unwrap();
    stale.write(1, b"Z").await.unwrap();
    a.write(1, b"X").await.unwrap();
    a.commit().await.unwrap();
    a.write(1, b"b").await.unwrap();
    a.commit().await.unwrap();
    assert!(matches!(stale.commit().await, Err(Error::Conflict)));
    let mut a = v.file(a.base.clone(), &server.cache).unwrap();
    let mut b = v.file(a.base.clone(), &server.cache).unwrap();
    let update = MetadataUpdate {
        mode: Some(0o600),
        ..Default::default()
    };
    a.update_metadata(&update, (0, 0)).unwrap();
    b.update_metadata(&update, (0, 0)).unwrap();
    a.commit().await.unwrap();
    b.commit().await.unwrap();
}

#[tokio::test]
async fn old_handle_merges_after_many_commits_and_metadata_aba_is_detected() {
    let server = Server::new();
    let (v, mut current) = server.file_with_single_record_packs(128 * 1024).await;
    current.write(0, &[0; 128]).await.unwrap();
    current.commit().await.unwrap();
    let mut stale = v.file(current.base.clone(), &server.cache).unwrap();
    stale.write(0, b"X").await.unwrap();
    for i in 1..=70 {
        current.write(i, &[i as u8]).await.unwrap();
        current.commit().await.unwrap();
    }
    stale.commit().await.unwrap();
    assert_eq!(stale.read(0, 2).await.unwrap(), b"X\x01");
    let mut stale = v.file(stale.base.clone(), &server.cache).unwrap();
    stale
        .update_metadata(
            &MetadataUpdate {
                mode: Some(0o600),
                ..Default::default()
            },
            (0, 0),
        )
        .unwrap();
    v.update_metadata(
        stale.base.body.id,
        &MetadataUpdate {
            mode: Some(0o700),
            ..Default::default()
        },
        (0, 0),
    )
    .await
    .unwrap();
    v.update_metadata(
        stale.base.body.id,
        &MetadataUpdate {
            mode: Some(0o644),
            ..Default::default()
        },
        (0, 0),
    )
    .await
    .unwrap();
    assert!(matches!(stale.commit().await, Err(Error::Conflict)));
    let base = v.load(stale.base.body.id).await.unwrap();
    let mut equal = v.file(base, &server.cache).unwrap();
    equal
        .update_metadata(
            &MetadataUpdate {
                mode: Some(0o644),
                ..Default::default()
            },
            (0, 0),
        )
        .unwrap();
    v.update_metadata(
        equal.base.body.id,
        &MetadataUpdate {
            mode: Some(0o600),
            ..Default::default()
        },
        (0, 0),
    )
    .await
    .unwrap();
    v.update_metadata(
        equal.base.body.id,
        &MetadataUpdate {
            mode: Some(0o644),
            ..Default::default()
        },
        (0, 0),
    )
    .await
    .unwrap();
    equal.commit().await.unwrap();
}
