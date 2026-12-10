use super::*;
use crate::volume::{CompactOptions, GcOptions, SnapshotOptions};

const BLOCK: usize = 128 * 1024;

fn options() -> CompactOptions {
    CompactOptions {
        offline: true,
        ..Default::default()
    }
}

async fn partial_pack(server: &Server) -> (Arc<Volume>, [u8; 16], String) {
    let volume = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"compaction test",
        WriterPolicy {
            chunk_size: BLOCK,
            pack_size: 2 * BLOCK,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let inode = volume.create(volume.root, "source", FILE).await.unwrap();
    let id = inode.body.id;
    let mut file = volume.file(inode, &server.cache).unwrap();
    file.write(0, &vec![1; 2 * BLOCK]).await.unwrap();
    file.commit().await.unwrap();
    let original = pieces(&file.base.body);
    assert_eq!(original.len(), 2);
    assert_eq!(original[0].object, original[1].object);
    let pack = volume.data_name(&original[0].object);
    file.resize(BLOCK as u64).unwrap();
    file.resize(3 * BLOCK as u64).unwrap();
    file.write((BLOCK / 4) as u64, &vec![9; BLOCK / 2])
        .await
        .unwrap();
    file.commit().await.unwrap();
    drop(file);
    (volume, id, pack)
}

fn expected_data() -> Vec<u8> {
    let mut bytes = vec![0; 3 * BLOCK];
    bytes[..BLOCK].fill(1);
    bytes[BLOCK / 4..3 * BLOCK / 4].fill(9);
    bytes
}

#[tokio::test]
async fn compaction_preserves_only_live_spans_and_uses_gc_for_retired_pack() {
    let server = Server::new();
    let (volume, inode, old_pack) = partial_pack(&server).await;
    volume.link(inode, volume.root, "alias").await.unwrap();
    let before = volume.load(inode).await.unwrap();
    assert!(matches!(
        volume.compact_packs(CompactOptions::default()).await,
        Err(Error::Invalid)
    ));
    let report = volume.compact_packs(options()).await.unwrap();
    assert_eq!(report.compacted_packs, 1);
    assert_eq!(report.bytes_saved_after_gc, (3 * BLOCK / 2) as u64);
    assert_eq!(report.unreduced_packs, 1);
    let mut after = volume.load(inode).await.unwrap();
    volume.hydrate_file(&mut after).await.unwrap();
    assert_eq!(before.body.metadata, after.body.metadata);
    assert_eq!(after.body.nlink, 2);
    let current = pieces(&after.body);
    assert!(
        current
            .iter()
            .all(|p| volume.data_name(&p.object) != old_pack)
    );
    let edges: Vec<_> = current
        .iter()
        .filter(|p| p.len as usize == BLOCK / 4)
        .collect();
    assert_eq!(edges.len(), 2);
    assert_eq!(edges[0].object, edges[1].object);
    assert!(
        edges
            .iter()
            .all(|p| p.chunk_len == p.len && p.chunk_offset == 0)
    );
    assert!(server.state.objects.lock().unwrap().contains_key(&old_pack));
    drop(before);
    drop(after);
    volume
        .collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!server.state.objects.lock().unwrap().contains_key(&old_pack));
    let alias = volume.lookup(volume.root, "alias").await.unwrap().unwrap();
    let mut reader = volume
        .file(volume.load(alias.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, 3 * BLOCK).await.unwrap(), expected_data());
    drop(reader);
    assert_eq!(
        volume
            .compact_packs(options())
            .await
            .unwrap()
            .compacted_packs,
        0
    );
}

#[tokio::test]
async fn compaction_skips_snapshot_and_clone_references() {
    let server = Server::new();
    let (volume, inode, old_pack) = partial_pack(&server).await;
    let snapshot = volume
        .create_snapshot("protected", SnapshotOptions::default())
        .await
        .unwrap();
    let report = volume.compact_packs(options()).await.unwrap();
    assert_eq!(report.compacted_packs, 0);
    assert_eq!(report.snapshot_packs, 2);
    volume
        .delete_snapshot(snapshot.id, SnapshotOptions::default())
        .await
        .unwrap();
    let clone = volume
        .clone_file(inode, volume.root, "clone")
        .await
        .unwrap();
    let report = volume.compact_packs(options()).await.unwrap();
    assert_eq!(report.compacted_packs, 0);
    assert_eq!(report.shared_packs, 2);
    let mut reader = volume.file(clone, &server.cache).unwrap();
    assert_eq!(reader.read(0, 3 * BLOCK).await.unwrap(), expected_data());
    drop(reader);
    volume.unlink(volume.root, "clone").await.unwrap();
    let report = volume.compact_packs(options()).await.unwrap();
    assert_eq!(report.compacted_packs, 0);
    assert_eq!(report.shared_packs, 1);
    assert!(server.state.objects.lock().unwrap().contains_key(&old_pack));
}

#[tokio::test]
async fn failed_compaction_root_cas_keeps_original_extents() {
    let server = Server::new();
    let (volume, inode, old_pack) = partial_pack(&server).await;
    let before = volume.load(inode).await.unwrap();
    let started = server.state.get_started.load(Ordering::SeqCst);
    let uploads = server.state.pack_puts.load(Ordering::SeqCst);
    *server.state.block_get.lock().unwrap() = Some(old_pack.clone());
    let compact = {
        let volume = volume.clone();
        tokio::spawn(async move { volume.compact_packs(options()).await })
    };
    wait_for(|| server.state.get_started.load(Ordering::SeqCst) > started).await;
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 1));
    *server.state.block_get.lock().unwrap() = None;
    server.state.gate.notify_all();
    assert!(compact.await.unwrap().is_err());
    assert!(server.state.pack_puts.load(Ordering::SeqCst) > uploads);
    assert!(server.state.objects.lock().unwrap().contains_key(&old_pack));
    let after = volume.load(inode).await.unwrap();
    assert_eq!(after.etag, before.etag);
    let mut reader = volume.file(after, &server.cache).unwrap();
    assert_eq!(reader.read(0, 3 * BLOCK).await.unwrap(), expected_data());
}
