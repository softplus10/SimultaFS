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
        2
    );
    assert_eq!(
        fixture::without_root_register(server.state.objects.lock().unwrap().clone()),
        fixture::without_root_register(before),
    );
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
    let server = Server::new();
    let volume = volume(&server).await;
    let inode = volume.create(volume.root, "source", FILE).await.unwrap();
    let mut file = volume.file(inode, &server.cache).unwrap();
    file.write(0, &vec![3; 8192]).await.unwrap();
    file.commit().await.unwrap();
    let pack = volume.data_name(&pieces(&file.base.body)[0].object);
    drop(file);
    let started = server.state.get_started.load(Ordering::SeqCst);
    *server.state.block_get.lock().unwrap() = Some(pack);
    let scrub = {
        let volume = volume.clone();
        tokio::spawn(async move { volume.scrub(ScrubOptions::default()).await })
    };
    wait_for(|| server.state.get_started.load(Ordering::SeqCst) > started).await;
    let created = volume.create(volume.root, "concurrent", FILE).await;
    *server.state.block_get.lock().unwrap() = None;
    server.state.gate.notify_all();
    created.unwrap();
    assert!(matches!(scrub.await.unwrap(), Err(Error::Conflict)));
}
