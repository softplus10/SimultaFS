use super::*;
use crate::storage::ObjectStore;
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
async fn online_gc_reclaims_unmaterialized_open_versions_and_reads_retry() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 11).await;
    let old = packs(&v, id).await;
    let mut open = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    write(&v, &server, id, 22).await;
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    assert_eq!(open.read(0, 8192).await.unwrap(), vec![22; 8192]);
    assert_eq!(data(&v, &server, id).await, vec![22; 8192]);
}

#[tokio::test]
async fn indexed_open_reloads_after_its_old_pages_are_collected() {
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
        vec![16; 1024 * 1024]
    );
    drop(old);
    v.collect_garbage_online(true).await.unwrap();
}

#[tokio::test]
async fn materialized_mapping_reads_after_online_gc_reclaims_its_packs() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "mapped", FILE).await.unwrap().body.id;
    let data_len = 1024 * 1024;
    let file_size = 2 * data_len;
    let mut writer = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    writer.write(0, &vec![15; data_len]).await.unwrap();
    writer.resize(file_size as u64).unwrap();
    writer.commit().await.unwrap();
    drop(writer);
    let old = packs(&v, id).await;
    assert!(!old.is_empty());

    let cache = crate::volume::inode_cache::InodeCache::new(v.clone());
    let loaded = cache.open(id).await.unwrap();
    assert!(matches!(loaded.body.content, InodeContent::Indexed(_)));
    cache.pin(&loaded);
    drop(loaded);
    let mut mapped = v
        .file(cache.open(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(mapped.read_mapped(0, 1).await.unwrap(), [15]);
    assert!(mapped.spool.is_materialized());
    assert_eq!(mapped.spool.file_len(), file_size as u64);
    assert!(mapped.base._reader.is_none());

    let mut writer = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    writer.resize(0).unwrap();
    writer.write(0, &[22; 8192]).await.unwrap();
    writer.commit().await.unwrap();
    drop(writer);
    v.collect_garbage_online(true).await.unwrap();
    for pack in old {
        assert!(!exists(&server, &v, &BTreeSet::from([pack])));
    }

    let reads = server.state.chunk_gets.lock().unwrap().clone();
    assert_eq!(
        mapped
            .read_mapped((data_len - 4096) as u64, 4096)
            .await
            .unwrap(),
        vec![15; 4096]
    );
    assert_eq!(
        mapped
            .read_mapped((file_size - 4096) as u64, 4096)
            .await
            .unwrap(),
        vec![0; 4096]
    );
    assert_eq!(*server.state.chunk_gets.lock().unwrap(), reads);
    cache.unpin(id);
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
    drop(restored);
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
async fn registered_and_retained_snapshots_protect_packs_until_collection() {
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
    let mut stale = view
        .file(view.load(id).await.unwrap(), &server.cache)
        .unwrap();
    v.delete_snapshot(info.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online_with_options(OnlineGcOptions {
        retention: Duration::from_secs(3600),
        ..options()
    })
    .await
    .unwrap();
    assert!(exists(&server, &v, &old));
    let mut retained = view
        .file(view.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(retained.read(0, 8192).await.unwrap(), vec![41; 8192]);

    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    assert!(stale.read(0, 8192).await.unwrap_err().is_stale());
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
async fn unlink_can_retire_a_pack_while_a_remote_reader_is_open() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 51).await;
    let old = packs(&v, id).await;
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    v.unlink(v.root, "file").await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(f.read(0, 8192).await.unwrap_err().is_stale());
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
async fn collectors_share_a_checkpoint_and_only_one_plan_wins() {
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
    let second = other.store.namespace_store().unwrap();
    let captured = ns.gc_begin().await.unwrap();
    let peer = second.gc_begin().await.unwrap();
    assert_eq!(peer.gc.scanning, captured.gc.scanning);
    let guard = ns.begin().await.unwrap();
    assert!(guard.require_gc_scan(captured.gc.scanning.as_ref().unwrap()));
    guard.put("unit/late", vec![1], None).await.unwrap();
    let keys = BTreeSet::from([ns.gc_key("scans", captured.gc.scanning.as_ref().unwrap())]);
    let (a, b) = tokio::join!(
        ns.gc_install(&captured, &[], &keys),
        second.gc_install(&peer, &[], &keys)
    );
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(!ns.commit(&guard).await.unwrap());
    assert!(ns.gc_begin().await.unwrap().gc.pending.is_some());
    let (a, b) = tokio::join!(ns.gc_resume(100), second.gc_resume(100));
    assert_eq!(a.unwrap() + b.unwrap(), 1);
    assert!(ns.gc_root().await.unwrap().0.gc.pending.is_none());
    assert!(!second.gc_install(&peer, &[], &keys).await.unwrap());
}

#[tokio::test]
async fn only_retired_manifest_pages_can_disappear_during_resume() {
    let server = Server::new();
    let v = volume(&server).await;
    let ns = v.store.namespace_store().unwrap();
    let captured = ns.gc_begin().await.unwrap();
    let keys = BTreeSet::from([ns.gc_key("scans", captured.gc.scanning.as_ref().unwrap())]);
    assert!(ns.gc_install(&captured, &[], &keys).await.unwrap());
    let head = ns.gc_root().await.unwrap().0.gc.pending.unwrap();
    let key = ns.gc_key("deletions", &head);
    let page = server.state.objects.lock().unwrap().remove(&key).unwrap();
    assert!(ns.gc_resume(100).await.is_err());
    assert_eq!(
        ns.gc_root().await.unwrap().0.gc.pending.as_ref(),
        Some(&head)
    );
    server
        .state
        .objects
        .lock()
        .unwrap()
        .insert(key.clone(), page);

    let started = server.state.get_started.load(Ordering::SeqCst);
    *server.state.block_get.lock().unwrap() = Some(key);
    let peer = ns.with_empty_caches();
    let delayed = tokio::spawn(async move { peer.gc_resume(100).await });
    wait_for(|| server.state.get_started.load(Ordering::SeqCst) > started).await;
    // The first GET stays asleep until release. Let the second client finish.
    *server.state.block_get.lock().unwrap() = None;
    assert_eq!(ns.gc_resume(100).await.unwrap(), 1);
    server.release();
    assert_eq!(delayed.await.unwrap().unwrap(), 0);
    assert!(ns.gc_root().await.unwrap().0.gc.pending.is_none());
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
async fn completed_collector_leaves_no_lease_with_an_open_file() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "open", FILE).await.unwrap().body.id;
    write(&v, &server, id, 88).await;
    let _file = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    v.collect_garbage_online(true).await.unwrap();
    let ns = v.store.namespace_store().unwrap();
    let root = ns.gc_root().await.unwrap().0;
    assert!(root.gc.worker.is_none());
    let other = ns.with_empty_caches();
    other.gc_begin().await.unwrap();
}
