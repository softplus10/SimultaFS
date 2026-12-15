use super::*;
use crate::volume::{ScrubOptions, SnapshotOptions};

async fn volume(server: &Server) -> Arc<Volume> {
    Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"scrub test",
        WriterPolicy {
            chunk_size: 128 * 1024,
            pack_size: 256 * 1024,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn scrub_authenticates_shared_records_once_across_live_and_snapshot_trees() {
    let server = Server::new();
    let volume = volume(&server).await;
    let inode = volume.create(volume.root, "source", FILE).await.unwrap();
    let id = inode.body.id;
    let mut file = volume.file(inode, &server.cache).unwrap();
    file.write(0, &vec![1; 256 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let committed = pieces(&file.base.body);
    assert_eq!(committed.len(), 2);
    let pack = volume.data_name(&committed[0].object);
    assert_eq!(committed[0].object, committed[1].object);
    assert_ne!(committed[0].record_offset, committed[1].record_offset);
    drop(file);
    volume.link(id, volume.root, "alias").await.unwrap();
    volume.clone_file(id, volume.root, "clone").await.unwrap();
    volume
        .create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    {
        let mut objects = server.state.objects.lock().unwrap();
        objects.insert(
            "unit/packs/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            (vec![0], "\"uncommitted\"".into()),
        );
    }
    let before = server.state.objects.lock().unwrap().clone();
    let reads = server.state.chunk_gets.lock().unwrap().clone();
    let report = volume.scrub(ScrubOptions::default()).await.unwrap();
    assert_eq!(report.checked_records, 2);
    assert_eq!(report.checked_packs, 1);
    assert_eq!(report.checked_bytes, 256 * 1024);
    assert_eq!(report.live_inodes, 3);
    assert_eq!(report.snapshots, 1);
    assert_eq!(report.snapshot_inodes, 3);
    assert_eq!(
        server.state.chunk_gets.lock().unwrap()[&pack] - reads.get(&pack).copied().unwrap_or(0),
        1
    );
    assert!(*server.state.objects.lock().unwrap() == before);
    let error = volume
        .scrub(ScrubOptions {
            max_records: 1,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("--max-records"));
}

#[tokio::test]
async fn scrub_detects_same_size_corruption_in_a_snapshot_only_record() {
    let server = Server::new();
    let volume = volume(&server).await;
    let inode = volume.create(volume.root, "source", FILE).await.unwrap();
    let mut file = volume.file(inode, &server.cache).unwrap();
    file.write(1_000_000, &vec![2; 8192]).await.unwrap();
    file.commit().await.unwrap();
    let piece = &pieces(&file.base.body)[0];
    let pack = volume.data_name(&piece.object);
    volume
        .create_snapshot("before-unlink", SnapshotOptions::default())
        .await
        .unwrap();
    drop(file);
    volume.unlink(volume.root, "source").await.unwrap();
    let report = volume.scrub(ScrubOptions::default()).await.unwrap();
    assert_eq!((report.live_inodes, report.checked_records), (1, 1));
    assert_eq!(report.checked_bytes, 8192);
    server
        .state
        .objects
        .lock()
        .unwrap()
        .get_mut(&pack)
        .unwrap()
        .0[piece.record_offset as usize + 50] ^= 1;

    let error = volume.scrub(ScrubOptions::default()).await.unwrap_err();
    let message = error.to_string();
    assert!(message.contains(&pack), "{message}");
    assert!(message.contains("authentication failed"), "{message}");
}

#[tokio::test]
async fn scrub_rejects_a_content_root_change_before_completing() {
    check_root_change(false).await;
}

#[tokio::test]
async fn scrub_rechecks_root_after_authentication_failure() {
    check_root_change(true).await;
}

async fn check_root_change(corrupt: bool) {
    let server = Server::new();
    let volume = volume(&server).await;
    let inode = volume.create(volume.root, "source", FILE).await.unwrap();
    let mut file = volume.file(inode, &server.cache).unwrap();
    file.write(0, &vec![3; 8192]).await.unwrap();
    file.commit().await.unwrap();
    let pack = volume.data_name(&pieces(&file.base.body)[0].object);
    drop(file);
    let started = server.state.get_started.load(Ordering::SeqCst);
    *server.state.block_get.lock().unwrap() = Some(pack.clone());
    let scrub = {
        let volume = volume.clone();
        tokio::spawn(async move { volume.scrub(ScrubOptions::default()).await })
    };
    wait_for(|| server.state.get_started.load(Ordering::SeqCst) > started).await;
    let created = volume.create(volume.root, "concurrent", FILE).await;
    if corrupt {
        // Keep the inventory ETag unchanged so only the root check catches the race.
        server
            .state
            .objects
            .lock()
            .unwrap()
            .get_mut(&pack)
            .unwrap()
            .0[50] ^= 1;
    }
    server.release();
    created.unwrap();
    assert!(matches!(scrub.await.unwrap(), Err(Error::Conflict)));
}

#[tokio::test]
async fn scrub_reads_packs_concurrently_and_reports_removal_as_a_change() {
    let server = Server::new();
    let volume = volume(&server).await;
    let inode = volume.create(volume.root, "source", FILE).await.unwrap();
    let mut file = volume.file(inode, &server.cache).unwrap();
    file.write(0, &vec![3; 512 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let mut packs = chunk_names(&volume, &file.base.body);
    drop(file);
    packs.sort();
    assert_eq!(packs.len(), 2);
    let reads = server.state.chunk_gets.lock().unwrap().clone();
    *server.state.block_get.lock().unwrap() = Some(packs[0].clone());
    let scrub = {
        let volume = volume.clone();
        tokio::spawn(async move { volume.scrub(ScrubOptions::default()).await })
    };
    // The second request must run while the first is still blocked.
    wait_for(|| {
        server.state.get_started.load(Ordering::SeqCst) > 0
            && server
                .state
                .chunk_gets
                .lock()
                .unwrap()
                .get(&packs[1])
                .copied()
                .unwrap_or(0)
                > reads.get(&packs[1]).copied().unwrap_or(0)
    })
    .await;
    server
        .state
        .objects
        .lock()
        .unwrap()
        .remove(&packs[0])
        .unwrap();
    server.release();
    assert!(matches!(scrub.await.unwrap(), Err(Error::Conflict)));
}

#[tokio::test]
async fn scrub_checks_each_record_in_a_range_and_splits_under_memory_pressure() {
    let server = Server::new();
    let volume = volume(&server).await;
    let inode = volume.create(volume.root, "source", FILE).await.unwrap();
    let mut file = volume.file(inode, &server.cache).unwrap();
    file.write(0, &vec![4; 256 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    let second = &pieces(&file.base.body)[1];
    let pack = volume.data_name(&second.object);
    let offset = second.record_offset as usize;
    assert!(offset > 0);
    drop(file);
    let flip_byte = || {
        server
            .state
            .objects
            .lock()
            .unwrap()
            .get_mut(&pack)
            .unwrap()
            .0[offset + 50] ^= 1
    };
    flip_byte();
    let error = volume
        .scrub(ScrubOptions::default())
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains(&format!("offset {offset} ")), "{error}");
    assert!(error.contains("authentication failed"), "{error}");
    flip_byte();

    volume
        .resources
        .configure(crate::volume::resources::Limits {
            memory_bytes: 512 * 1024,
            ..Default::default()
        })
        .unwrap();
    let before = server.state.chunk_gets.lock().unwrap()[&pack];
    let report = volume.scrub(ScrubOptions::default()).await.unwrap();
    assert_eq!((report.checked_packs, report.checked_records), (1, 2));
    assert_eq!(server.state.chunk_gets.lock().unwrap()[&pack] - before, 2);
}
