use super::*;
use crate::volume::{OnlineGcOptions, SnapshotOptions};

async fn volume(server: &Server) -> Arc<Volume> {
    Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"online",
        WriterPolicy {
            chunk_size: 64 * 1024,
            pack_size: 128 * 1024,
            parallelism: 2,
        },
    )
    .await
    .unwrap()
}
fn options() -> OnlineGcOptions {
    OnlineGcOptions {
        delete: true,
        retention: Duration::ZERO,
        ..Default::default()
    }
}
async fn write(v: &Arc<Volume>, server: &Server, id: [u8; 16], byte: u8) {
    let mut file = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    file.write(0, &vec![byte; 8192]).await.unwrap();
    file.commit().await.unwrap();
}
async fn data(v: &Arc<Volume>, server: &Server, id: [u8; 16]) -> Vec<u8> {
    v.file(v.load(id).await.unwrap(), &server.cache)
        .unwrap()
        .read(0, 8192)
        .await
        .unwrap()
}
async fn packs(v: &Volume, id: [u8; 16]) -> BTreeSet<[u8; 16]> {
    let mut loaded = v.load(id).await.unwrap();
    v.hydrate_file(&mut loaded).await.unwrap();
    pieces(&loaded.body).into_iter().map(|p| p.object).collect()
}
fn exists(server: &Server, v: &Volume, ids: &BTreeSet<[u8; 16]>) -> bool {
    let objects = server.state.objects.lock().unwrap();
    ids.iter().all(|id| objects.contains_key(&v.data_name(id)))
}

#[tokio::test]
async fn a_pending_pack_keeps_one_birth_stamp_across_unrelated_commits() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    f.write(0, &vec![9; 64 * 1024]).await.unwrap();
    v.create(v.root, "unrelated", FILE).await.unwrap();
    f.write(64 * 1024, &vec![10; 64 * 1024]).await.unwrap();
    f.commit().await.unwrap();
    let refs = pieces(&f.base.body);
    assert_eq!(refs.len(), 2);
    assert_eq!(refs[0].object, refs[1].object);
    assert_eq!(refs[0].lifetime, refs[1].lifetime);
    assert_eq!(f.read(0, 64 * 1024).await.unwrap(), vec![9; 64 * 1024]);
    assert_eq!(
        f.read(64 * 1024, 64 * 1024).await.unwrap(),
        vec![10; 64 * 1024]
    );
}

#[tokio::test]
async fn online_gc_reclaims_retired_versions_but_keeps_open_baselines() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 11).await;
    let old = packs(&v, id).await;
    let mut open = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    write(&v, &server, id, 22).await;
    v.collect_garbage_online(options()).await.unwrap();
    assert!(exists(&server, &v, &old));
    assert_eq!(open.read(0, 8192).await.unwrap(), vec![11; 8192]);
    drop(open);
    let report = v.collect_garbage_online(options()).await.unwrap();
    assert!(report.deleted_objects > 0);
    assert!(!exists(&server, &v, &old));
    assert_eq!(data(&v, &server, id).await, vec![22; 8192]);
}

#[tokio::test]
async fn open_indexed_reader_resolves_private_pages_from_its_pinned_tree() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "indexed", FILE).await.unwrap().body.id;
    let mut writer = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    writer.write(0, &vec![15; 1024 * 1024]).await.unwrap();
    writer.commit().await.unwrap();
    drop(writer);
    let loaded = v.load(id).await.unwrap();
    assert!(matches!(loaded.body.content, InodeContent::Indexed(_)));
    let mut old = v.file(loaded, &server.cache).unwrap();
    let mut writer = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    writer.write(0, &vec![16; 1024 * 1024]).await.unwrap();
    writer.commit().await.unwrap();
    drop(writer);
    v.collect_garbage_online(options()).await.unwrap();
    assert_eq!(
        old.read(0, 1024 * 1024).await.unwrap(),
        vec![15; 1024 * 1024]
    );
    drop(old);
    v.collect_garbage_online(options()).await.unwrap();
}

#[tokio::test]
async fn offline_sweep_reseeds_snapshot_only_pack_lifetimes_for_later_online_gc() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 17).await;
    let old = packs(&v, id).await;
    let snapshot = v
        .create_snapshot("old", SnapshotOptions::default())
        .await
        .unwrap();
    write(&v, &server, id, 18).await;
    v.collect_garbage(crate::volume::GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(exists(&server, &v, &old));
    v.delete_snapshot(snapshot.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online(options()).await.unwrap();
    assert!(!exists(&server, &v, &old));
}

#[tokio::test]
async fn an_old_death_cannot_collect_a_revived_pack_retained_by_a_new_snapshot() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 19).await;
    let original = packs(&v, id).await;
    let first = v
        .create_snapshot("first", SnapshotOptions::default())
        .await
        .unwrap();
    write(&v, &server, id, 20).await; // first death
    let namespace = v.store.namespace_store().unwrap();
    let before_clients: BTreeSet<_> = namespace
        .gc_root()
        .await
        .unwrap()
        .0
        .gc
        .clients
        .into_iter()
        .map(|c| c.id)
        .collect();
    let restored = v
        .restore_snapshot(
            first.id,
            v.root,
            "restored",
            SnapshotOptions {
                offline: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let directory = restored.body.id;
    let reader = restored._reader.as_ref().and_then(|s| s.namespace_store());
    drop(restored);
    if let Some(reader) = reader {
        reader.release_idle_reader_fence().await.unwrap();
    }
    // Remove the temporary restore reader's protection before testing the
    // later lifetime; otherwise its old catalog could mask this regression.
    for _ in 0..200 {
        if namespace
            .gc_root()
            .await
            .unwrap()
            .0
            .gc
            .clients
            .iter()
            .all(|c| before_clients.contains(&c.id))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        namespace
            .gc_root()
            .await
            .unwrap()
            .0
            .gc
            .clients
            .iter()
            .all(|c| before_clients.contains(&c.id))
    );
    let revived = v.lookup(directory, "file").await.unwrap().unwrap().id;
    let second = v
        .create_snapshot("second", SnapshotOptions::default())
        .await
        .unwrap();
    v.delete_snapshot(first.id, SnapshotOptions::default())
        .await
        .unwrap();
    let mut file = v
        .file(v.load(revived).await.unwrap(), &server.cache)
        .unwrap();
    file.resize(0).unwrap();
    file.commit().await.unwrap();
    drop(file); // second death
    v.collect_garbage_online(options()).await.unwrap();
    assert!(exists(&server, &v, &original));
    let saved = v.open_snapshot(second.id).await.unwrap();
    let mut file = saved
        .file(saved.load(revived).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(file.read(0, 8192).await.unwrap(), vec![19; 8192]);
    drop(file);
    drop(saved);
    v.delete_snapshot(second.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online(options()).await.unwrap();
    assert!(!exists(&server, &v, &original));
    for id in original {
        assert!(v.read_shared_pack(&id).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn shared_pack_lifetime_serializes_two_last_reference_releases() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "owner", FILE).await.unwrap().body.id;
    write(&v, &server, id, 31).await;
    let old = packs(&v, id).await;
    let a = v.clone_file(id, v.root, "a").await.unwrap().body.id;
    let b = v.clone_file(id, v.root, "b").await.unwrap().body.id;
    for p in &old {
        assert_eq!(
            v.read_shared_pack(p).await.unwrap().unwrap().0.inodes.len(),
            3
        );
    }
    write(&v, &server, id, 32).await;
    v.collect_garbage_online(options()).await.unwrap();
    assert!(exists(&server, &v, &old));
    let mut fa = v.file(v.load(a).await.unwrap(), &server.cache).unwrap();
    let mut fb = v.file(v.load(b).await.unwrap(), &server.cache).unwrap();
    fa.resize(0).unwrap();
    fb.resize(0).unwrap();
    let (ra, rb) = tokio::join!(fa.commit(), fb.commit());
    ra.unwrap();
    rb.unwrap();
    drop(fa);
    drop(fb);
    for p in &old {
        assert!(
            v.read_shared_pack(p)
                .await
                .unwrap()
                .unwrap()
                .0
                .inodes
                .is_empty()
        );
    }
    v.collect_garbage_online(options()).await.unwrap();
    assert!(!exists(&server, &v, &old));
    assert_eq!(data(&v, &server, id).await, vec![32; 8192]);
}

#[tokio::test]
async fn snapshot_and_deleted_but_open_snapshot_keep_shared_data() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 41).await;
    let old = packs(&v, id).await;
    let info = v
        .create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    write(&v, &server, id, 42).await;
    v.collect_garbage_online(options()).await.unwrap();
    assert!(exists(&server, &v, &old));
    let view = v.open_snapshot(info.id).await.unwrap();
    v.delete_snapshot(info.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online(options()).await.unwrap();
    assert!(exists(&server, &v, &old));
    let mut f = view
        .file(view.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(f.read(0, 8192).await.unwrap(), vec![41; 8192]);
    drop(f);
    drop(view);
    v.collect_garbage_online(options()).await.unwrap();
    assert!(!exists(&server, &v, &old));
}

#[tokio::test]
async fn deleting_a_snapshot_retires_its_exclusive_metadata_after_history_compaction() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 45).await;
    let info = v
        .create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    let tree = format!(
        "unit/namespace/pages/{}",
        uuid::Uuid::from_bytes(info.tree.id).simple()
    );
    write(&v, &server, id, 46).await;
    v.collect_garbage_online(options()).await.unwrap();
    v.collect_garbage_online(options()).await.unwrap();
    assert!(server.state.objects.lock().unwrap().contains_key(&tree));
    let view = v.open_snapshot(info.id).await.unwrap();
    let mut f = view
        .file(view.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(f.read(0, 8192).await.unwrap(), vec![45; 8192]);
    drop(f);
    drop(view);
    v.delete_snapshot(info.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online(options()).await.unwrap();
    assert!(!server.state.objects.lock().unwrap().contains_key(&tree));
    assert_eq!(data(&v, &server, id).await, vec![46; 8192]);
}

#[tokio::test]
async fn unlink_waits_for_open_file_then_retires_pack_in_same_prune_commit() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 51).await;
    let old = packs(&v, id).await;
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    v.unlink(v.root, "file").await.unwrap();
    v.collect_garbage_online(options()).await.unwrap();
    assert_eq!(f.read(0, 8192).await.unwrap(), vec![51; 8192]);
    drop(f);
    v.collect_garbage_online(options()).await.unwrap();
    v.collect_garbage_online(options()).await.unwrap();
    assert!(matches!(v.load(id).await, Err(Error::Missing)));
    assert!(!exists(&server, &v, &old));
}

#[tokio::test]
async fn interrupted_delete_resumes_while_unrelated_writer_commits() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 61).await;
    let old = packs(&v, id).await;
    write(&v, &server, id, 62).await;
    server.state.deny_delete.store(true, Ordering::SeqCst);
    assert!(v.collect_garbage_online(options()).await.is_err());
    let ns = v.store.namespace_store().unwrap();
    assert!(ns.gc_root().await.unwrap().0.gc.pending.is_some());
    let other = v.create(v.root, "other", FILE).await.unwrap().body.id;
    write(&v, &server, other, 63).await;
    server.state.deny_delete.store(false, Ordering::SeqCst);
    let report = v.collect_garbage_online(options()).await.unwrap();
    assert!(report.resumed_deletions > 0);
    assert!(!exists(&server, &v, &old));
    assert_eq!(data(&v, &server, other).await, vec![63; 8192]);
    assert_eq!(data(&v, &server, id).await, vec![62; 8192]);
}

#[tokio::test]
async fn online_gc_does_not_list_or_remove_unpublished_preparations() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 71).await;
    write(&v, &server, id, 72).await;
    let orphan = "unit/namespace/objects/prepared.01234567890123456789012345678901";
    let pending = "unit/packs/01234567890123456789012345678901";
    {
        let mut objects = server.state.objects.lock().unwrap();
        objects.insert(orphan.into(), (vec![1, 2, 3], "prep".into()));
        objects.insert(pending.into(), (vec![4, 5, 6], "pack".into()));
    }
    let lists = server.state.list_requests.load(Ordering::SeqCst);
    v.collect_garbage_online(options()).await.unwrap();
    assert_eq!(server.state.list_requests.load(Ordering::SeqCst), lists);
    let objects = server.state.objects.lock().unwrap();
    assert!(objects.contains_key(orphan));
    assert!(objects.contains_key(pending));
}

#[tokio::test]
async fn retained_roots_and_dry_run_do_not_delete_objects() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 81).await;
    let old = packs(&v, id).await;
    write(&v, &server, id, 82).await;
    let retained = v
        .collect_garbage_online(OnlineGcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(retained.candidate_packs, 0);
    assert!(exists(&server, &v, &old));
    let report = v
        .collect_garbage_online(OnlineGcOptions {
            delete: false,
            ..options()
        })
        .await
        .unwrap();
    assert!(report.candidate_packs > 0);
    assert!(exists(&server, &v, &old));
}
