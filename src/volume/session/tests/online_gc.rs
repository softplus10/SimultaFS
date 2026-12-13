use super::*;
use crate::volume::{OnlineGcOptions, SnapshotOptions};

async fn volume(server: &Server) -> Arc<Volume> {
    volume_with_gc_policy(
        server,
        crate::volume::GcPolicy {
            retention_seconds: 0,
            ..Default::default()
        },
    )
    .await
}

async fn volume_with_gc_policy(server: &Server, gc: crate::volume::GcPolicy) -> Arc<Volume> {
    Volume::format_with_metadata_and_gc_policy(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"online",
        WriterPolicy {
            chunk_size: 64 * 1024,
            pack_size: 128 * 1024,
            parallelism: 2,
        },
        crate::format::metadata::Metadata::new(0, 0, 0o755),
        gc,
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
    v.collect_garbage_online(true).await.unwrap();
    assert!(exists(&server, &v, &old));
    assert_eq!(open.read(0, 8192).await.unwrap(), vec![11; 8192]);
    drop(open);
    let report = v.collect_garbage_online(true).await.unwrap();
    assert!(report.deleted_objects > 0);
    assert!(!exists(&server, &v, &old));
    assert_eq!(data(&v, &server, id).await, vec![22; 8192]);
}

#[tokio::test]
async fn an_old_pin_keeps_its_packs_but_releases_newer_retired_packs() {
    let server = Server::new();
    let v = volume(&server).await;
    let a = v.create(v.root, "a", FILE).await.unwrap().body.id;
    write(&v, &server, a, 11).await;
    let old_a = packs(&v, a).await;
    let mut open = v.file(v.load(a).await.unwrap(), &server.cache).unwrap();

    let b = v.create(v.root, "b", FILE).await.unwrap().body.id;
    write(&v, &server, b, 21).await;
    let old_b = packs(&v, b).await;
    write(&v, &server, a, 12).await;
    write(&v, &server, b, 22).await;
    v.collect_garbage_online(true).await.unwrap();

    assert!(!exists(&server, &v, &old_b));
    assert!(exists(&server, &v, &old_a));
    assert_eq!(open.read(0, 8192).await.unwrap(), vec![11; 8192]);
    drop(open);
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old_a));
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
    v.collect_garbage_online(true).await.unwrap();
    assert_eq!(
        old.read(0, 1024 * 1024).await.unwrap(),
        vec![15; 1024 * 1024]
    );
    drop(old);
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
    assert!(exists(&server, &v, &old));
    let view = v.open_snapshot(info.id).await.unwrap();
    v.delete_snapshot(info.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(exists(&server, &v, &old));
    let mut f = view
        .file(view.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(f.read(0, 8192).await.unwrap(), vec![41; 8192]);
    drop(f);
    drop(view);
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
    assert_eq!(f.read(0, 8192).await.unwrap(), vec![51; 8192]);
    drop(f);
    v.collect_garbage_online(true).await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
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
    assert!(v.collect_garbage_online(true).await.is_err());
    let ns = v.store.namespace_store().unwrap();
    assert!(ns.gc_root().await.unwrap().0.gc.pending.is_some());
    let other = v.create(v.root, "other", FILE).await.unwrap().body.id;
    write(&v, &server, other, 63).await;
    server.state.deny_delete.store(false, Ordering::SeqCst);
    let report = v.collect_garbage_online(true).await.unwrap();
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
    v.collect_garbage_online(true).await.unwrap();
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
        .collect_garbage_online_with_options(OnlineGcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(retained.candidate_packs, 0);
    assert!(exists(&server, &v, &old));
    let report = v
        .collect_garbage_online_with_options(OnlineGcOptions {
            delete: false,
            ..options()
        })
        .await
        .unwrap();
    assert!(report.candidate_packs > 0);
    assert!(exists(&server, &v, &old));
}

#[tokio::test]
async fn offline_sweep_removes_unlinked_inodes_from_shared_referrers() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "owner", FILE).await.unwrap().body.id;
    write(&v, &server, id, 81).await;
    let old = packs(&v, id).await;
    let clone = v.clone_file(id, v.root, "clone").await.unwrap().body.id;
    v.unlink(v.root, "owner").await.unwrap();
    v.collect_garbage(crate::volume::GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
    for id in &old {
        assert_eq!(
            v.read_shared_pack(id).await.unwrap().unwrap().0.inodes,
            vec![clone]
        );
    }
    v.unlink(v.root, "clone").await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
}

#[tokio::test]
async fn failed_offline_inventory_does_not_discard_online_history() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 82).await;
    let snap = v
        .create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    let old = packs(&v, id).await;
    write(&v, &server, id, 83).await;
    let ns = v.store.namespace_store().unwrap();
    let before = ns.gc_root().await.unwrap().0.gc.history;
    assert!(
        v.collect_garbage(crate::volume::GcOptions {
            delete: true,
            max_objects: 1
        })
        .await
        .is_err()
    );
    assert_eq!(ns.gc_root().await.unwrap().0.gc.history, before);
    v.delete_snapshot(snap.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
}

#[tokio::test]
async fn background_gc_collects_without_a_manual_command() {
    let server = Server::new();
    let gc = crate::volume::GcPolicy {
        interval_seconds: 1,
        retention_seconds: 0,
        max_objects: 10_000,
    };
    let v = volume_with_gc_policy(&server, gc).await;
    let reopened = Volume::open(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"online",
        None,
        v.writer,
    )
    .await
    .unwrap();
    assert_eq!(reopened.gc_policy(), gc);
    reopened
        .store
        .namespace_store()
        .unwrap()
        .release_idle_reader_fence()
        .await
        .unwrap();
    drop(reopened);
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 84).await;
    let old = packs(&v, id).await;
    write(&v, &server, id, 85).await;
    let worker = v.start_background_gc().unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while exists(&server, &v, &old) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    drop(worker);
    assert_eq!(data(&v, &server, id).await, vec![85; 8192]);
}

#[tokio::test]
async fn only_one_client_owns_a_resumable_gc_scan() {
    let server = Server::new();
    let v = volume(&server).await;
    let other = Volume::open(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"online",
        None,
        v.writer,
    )
    .await
    .unwrap();
    let ns = v.store.namespace_store().unwrap();
    let _pin = ns.begin().await.unwrap();
    let captured = ns.gc_begin().await.unwrap();
    let second = other.store.namespace_store().unwrap();
    let _other = second.begin().await.unwrap();
    let e = second.gc_begin().await.unwrap_err();
    assert_eq!(
        e.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::WouldBlock
    );
    assert_eq!(
        ns.gc_root().await.unwrap().0.gc.scanning,
        captured.gc.scanning
    );
}

async fn many_packs(
    v: &Arc<Volume>,
    server: &Server,
    name: &str,
) -> ([u8; 16], BTreeSet<[u8; 16]>) {
    let loaded = v.create(v.root, name, FILE).await.unwrap();
    let mut body = loaded.body.clone();
    let mut extents = vec![];
    let mut ids = BTreeSet::new();
    // Synthetic authenticated metadata stresses cardinality without allocating
    // 256 MiB of plaintext. These fixture packs are never read as file data.
    for offset in 0..4200 {
        let object = crate::crypto::random_uuid().unwrap();
        ids.insert(object);
        let mut piece = Piece::whole(
            offset,
            1,
            object,
            0,
            crate::format::inode::DataContext {
                id: crate::crypto::random_uuid().unwrap(),
                key: crate::crypto::random_array().unwrap(),
            },
        );
        piece.lifetime = crate::format::gc::PackStamp {
            owner: body.id,
            birth: 1,
        };
        server
            .state
            .objects
            .lock()
            .unwrap()
            .insert(v.data_name(&object), (vec![0; 41], "fixture".into()));
        extents.push(piece);
    }
    body.content = InodeContent::Chunks(crate::format::inode::ChunkedContent {
        size: 4200,
        extents,
    });
    v.publish_file_expected(&loaded, body, Some(&loaded.etag))
        .await
        .unwrap();
    (loaded.body.id, ids)
}

#[tokio::test]
async fn more_than_4096_pack_releases_are_resumable_for_truncate_and_unlink() {
    let server = Server::new();
    let v = volume(&server).await;
    let (id, old) = many_packs(&v, &server, "truncate").await;
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    f.resize(0).unwrap();
    f.commit().await.unwrap();
    drop(f);
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    assert_eq!(v.load(id).await.unwrap().body.size().unwrap(), 0);
    let (id, old) = many_packs(&v, &server, "unlink").await;
    v.unlink(v.root, "unlink").await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(matches!(v.load(id).await, Err(Error::Missing)));
    assert!(!exists(&server, &v, &old));
}

async fn set_oldest_death_time(v: &Volume, server: &Server, id: [u8; 16], timestamp: u64) {
    let ns = v.store.namespace_store().unwrap();
    let (mut root, _) = ns.gc_root().await.unwrap();
    let mut history = ns.gc_history(&root, 1000).await.unwrap();
    let (_, old) = history
        .iter_mut()
        .rev()
        .find(|(_, h)| h.deaths.iter().any(|d| d.pack == id))
        .unwrap();
    old.retired_at = timestamp;
    let mut head = None;
    for (_, mut h) in history.into_iter().rev() {
        h.previous = head;
        head = Some(ns.put_gc("history", h.encode().unwrap()).await.unwrap());
    }
    root.gc.history = head;
    root.gc.archives.clear();
    root.gc.control += 1;
    let key =
        crate::crypto::kdf::derive(&v.master, &v.fs_id, crate::crypto::kdf::Purpose::Namespace)
            .unwrap();
    let bytes = crate::format::namespace::seal(
        &key,
        &v.fs_id,
        "unit/namespace/root",
        &v.suite,
        &root.encode().unwrap(),
        true,
    )
    .unwrap();
    server.state.objects.lock().unwrap().insert(
        "unit/namespace/root".into(),
        (bytes, format!("\"clock-{}\"", root.gc.control)),
    );
}
#[tokio::test]
async fn clock_skew_cannot_expire_a_later_lifetime_before_an_older_death() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 86).await;
    let old = packs(&v, id).await;
    let pack = *old.first().unwrap();
    write(&v, &server, id, 87).await;
    // Model a superseding zero-reference lifetime with a different retirement ID.
    v.transaction(|view| async move {
        let (mut row, etag) = view.read_shared_pack(&pack).await?.unwrap();
        let retirement = crate::crypto::random_uuid()?;
        row.retirement = Some(retirement);
        view.write_shared_pack(&pack, &row, Some(&etag)).await?;
        view.store.retire_pack(pack, row.birth, retirement)?;
        Ok(())
    })
    .await
    .unwrap();
    set_oldest_death_time(
        &v,
        &server,
        pack,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 25,
    )
    .await;
    v.collect_garbage_online(true).await.unwrap();
    assert!(
        exists(&server, &v, &old),
        "later generation must wait for the older history boundary"
    );
    set_oldest_death_time(&v, &server, pack, 0).await;
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    v.collect_garbage_online(true).await.unwrap(); // no missing-sharing-row poison
}

#[tokio::test]
async fn completed_collector_releases_election_even_with_a_pinned_open_file() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "open", FILE).await.unwrap().body.id;
    write(&v, &server, id, 88).await;
    let _file = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    v.collect_garbage_online(true).await.unwrap();
    let ns = v.store.namespace_store().unwrap();
    let root = ns.gc_root().await.unwrap().0;
    assert!(root.gc.worker.is_none());
    assert!(!root.gc.clients.is_empty());
    let other = ns.with_empty_caches();
    let _pin = other.begin().await.unwrap();
    other.gc_begin().await.unwrap();
}
