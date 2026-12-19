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
    v.store.namespace_store().unwrap().close_uploads().await;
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
    v.store.namespace_store().unwrap().close_uploads().await;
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
    v.store.namespace_store().unwrap().close_uploads().await;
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
async fn restore_copies_a_zero_count_pack_and_snapshots_protect_each_lifetime_separately() {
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
    let copy = v.lookup(directory, "file").await.unwrap().unwrap().id;
    let copied = packs(&v, copy).await;
    assert!(!copied.is_empty() && copied.is_disjoint(&original));
    for id in &original {
        assert!(
            v.read_shared_pack(id)
                .await
                .unwrap()
                .unwrap()
                .0
                .inodes
                .is_empty()
        );
    }
    let second = v
        .create_snapshot("second", SnapshotOptions::default())
        .await
        .unwrap();
    v.delete_snapshot(first.id, SnapshotOptions::default())
        .await
        .unwrap();
    let mut file = v.file(v.load(copy).await.unwrap(), &server.cache).unwrap();
    file.resize(0).unwrap();
    file.commit().await.unwrap();
    drop(file); // second death
    v.store.namespace_store().unwrap().close_uploads().await;
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &original));
    assert!(exists(&server, &v, &copied));
    let saved = v.open_snapshot(second.id).await.unwrap();
    let mut file = saved
        .file(saved.load(copy).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(file.read(0, 8192).await.unwrap(), vec![19; 8192]);
    drop(file);
    drop(saved);
    v.delete_snapshot(second.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &copied));
    for id in original.union(&copied) {
        assert!(v.read_shared_pack(id).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn restore_reseals_clipped_records_once_and_keeps_other_live_packs_shared() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 9).await;
    let retired = packs(&v, id).await;
    let mut file = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    file.write(1024, &[5; 512]).await.unwrap();
    file.commit().await.unwrap();
    let snapshot = v
        .create_snapshot("clipped", SnapshotOptions::default())
        .await
        .unwrap();
    let old = packs(&v, id).await;
    let live: BTreeSet<_> = old.difference(&retired).copied().collect();
    assert_eq!(live.len(), 1);
    file.write(0, &[1; 1024]).await.unwrap();
    file.write(1536, &[2; 8192 - 1536]).await.unwrap();
    file.commit().await.unwrap();
    let puts = server.state.pack_puts.load(Ordering::SeqCst);
    let restored = v
        .restore_snapshot(snapshot.id, v.root, "copy", SnapshotOptions::default())
        .await
        .unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), puts + 1);
    let copy = v
        .lookup(restored.body.id, "file")
        .await
        .unwrap()
        .unwrap()
        .id;
    let mut loaded = v.load(copy).await.unwrap();
    v.hydrate_file(&mut loaded).await.unwrap();
    let extents = pieces(&loaded.body);
    assert_eq!(extents.len(), 3);
    assert!(!retired.contains(&extents[0].object));
    assert!(live.contains(&extents[1].object));
    assert_eq!(extents[0].object, extents[2].object);
    assert_eq!(extents[0].record_offset, extents[2].record_offset);
    assert_eq!(extents[0].data, extents[2].data);
    v.delete_snapshot(snapshot.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.store.namespace_store().unwrap().close_uploads().await;
    v.collect_garbage_online(true).await.unwrap();
    let mut expected = vec![9; 8192];
    expected[1024..1536].fill(5);
    assert_eq!(data(&v, &server, copy).await, expected);
    assert!(!exists(&server, &v, &retired));
}

#[tokio::test]
async fn zero_count_and_missing_non_owner_packs_cannot_be_added_again() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 9).await;
    let old = v
        .file_gc_summary(&v.load(id).await.unwrap(), false)
        .await
        .unwrap()
        .0;
    assert_eq!(old.len(), 1);
    write(&v, &server, id, 10).await;
    let target = v.create(v.root, "new", FILE).await.unwrap().body.id;
    for sealed in [false, true] {
        if sealed {
            v.collect_garbage_online(true).await.unwrap();
        }
        let result = v
            .transaction(|view| {
                let old = &old;
                async move {
                    view.reconcile_pack_maps(target, &Default::default(), old, None)
                        .await
                }
            })
            .await;
        assert!(matches!(result, Err(Error::Conflict)));
    }
}

#[tokio::test]
async fn queued_writes_count_hard_links_and_shared_pack_owners_independently() {
    use crate::format::gc::Identity;
    let server = Server::new();
    let v = volume(&server).await;
    let namespace = v.store.namespace_store().unwrap();
    let folded = || async {
        let root = namespace.gc_root().await.unwrap().0;
        let history = namespace.gc_history(&root, 100).await.unwrap();
        namespace.gc_fold(&root, &history, 100).await.unwrap()
    };
    let queue = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(queue.clone().run());
    let id = v.create(v.root, "original", FILE).await.unwrap().body.id;
    write(&v, &server, id, 41).await;
    let pack = *packs(&v, id).await.first().unwrap();
    v.link(id, v.root, "alias").await.unwrap();
    let index = folded().await;
    assert_eq!(index.counts[&Identity::Inode(id)].refs, 2);
    assert_eq!(index.counts[&Identity::Pack(pack)].refs, 1);
    v.collect_garbage_online(true).await.unwrap();
    let clone = v.clone_file(id, v.root, "clone").await.unwrap().body.id;
    v.unlink(v.root, "original").await.unwrap();
    v.unlink(v.root, "alias").await.unwrap();
    let index = folded().await;
    assert_eq!(index.counts[&Identity::Inode(id)].refs, 0);
    assert_eq!(index.counts[&Identity::Inode(clone)].refs, 1);
    // The unlinked inode holds its edge until the conditional prune commits.
    assert_eq!(index.counts[&Identity::Pack(pack)].refs, 2);
    v.collect_garbage_online(true).await.unwrap();
    let index = folded().await;
    assert!(!index.counts.contains_key(&Identity::Inode(id)));
    assert_eq!(index.counts[&Identity::Pack(pack)].refs, 1);
    assert_eq!(data(&v, &server, clone).await, vec![41; 8192]);
    queue.shutdown().await;
    worker.await.unwrap();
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
    v.store.namespace_store().unwrap().close_uploads().await;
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
    v.store.namespace_store().unwrap().close_uploads().await;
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
    let tree = v.store.namespace_store().unwrap().page_key(&info.tree);
    write(&v, &server, id, 46).await;
    v.store.namespace_store().unwrap().close_uploads().await;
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
    v.store.namespace_store().unwrap().close_uploads().await;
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
    v.store.namespace_store().unwrap().close_uploads().await;
    server.state.deny_delete.store(true, Ordering::SeqCst);
    assert!(v.collect_garbage_online(true).await.is_err());
    let ns = v.store.namespace_store().unwrap();
    assert!(ns.gc_register().await.unwrap().0.pending.is_some());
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
    v.store.namespace_store().unwrap().close_uploads().await;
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
        ..Default::default()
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
    v.store.namespace_store().unwrap().close_uploads().await;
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
    v.store.namespace_store().unwrap().close_uploads().await;
    let captured = ns.gc_begin().await.unwrap();
    let peer = second.gc_begin().await.unwrap();
    assert_eq!(peer.gc.scanning, captured.gc.scanning);
    let guard = ns.begin().await.unwrap();
    assert!(guard.require_gc_scan(captured.gc.scanning.as_ref().unwrap()));
    guard.put("unit/late", vec![1], None).await.unwrap();
    let index = ns
        .gc_fold(
            &captured,
            &ns.gc_history(&captured, 100).await.unwrap(),
            100,
        )
        .await
        .unwrap();
    let keys = BTreeSet::from([ns.gc_key("history", captured.gc.history.as_ref().unwrap())]);
    let (a, b) = tokio::join!(
        ns.gc_install(&captured, &index, &keys),
        second.gc_install(&peer, &index, &keys)
    );
    assert_ne!(a.unwrap(), b.unwrap());
    assert!(!ns.commit(&guard).await.unwrap());
    assert!(ns.gc_register().await.unwrap().0.pending.is_some());
    let (a, b) = tokio::join!(ns.gc_resume(100), second.gc_resume(100));
    assert_eq!(a.unwrap() + b.unwrap(), 1);
    assert!(ns.gc_register().await.unwrap().0.pending.is_none());
    assert!(!second.gc_install(&peer, &index, &keys).await.unwrap());
}

#[tokio::test]
async fn only_retired_manifest_pages_can_disappear_during_resume() {
    let server = Server::new();
    let v = volume(&server).await;
    let ns = v.store.namespace_store().unwrap();
    v.store.namespace_store().unwrap().close_uploads().await;
    let captured = ns.gc_begin().await.unwrap();
    let index = ns
        .gc_fold(
            &captured,
            &ns.gc_history(&captured, 100).await.unwrap(),
            100,
        )
        .await
        .unwrap();
    let keys = BTreeSet::from([ns.gc_key("history", captured.gc.history.as_ref().unwrap())]);
    assert!(ns.gc_install(&captured, &index, &keys).await.unwrap());
    let head = ns.gc_register().await.unwrap().0.pending.unwrap();
    let key = ns.gc_key("deletions", &head);
    let page = server.state.objects.lock().unwrap().remove(&key).unwrap();
    assert!(ns.gc_resume(100).await.is_err());
    assert_eq!(
        ns.gc_register().await.unwrap().0.pending.as_ref(),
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
    assert!(ns.gc_register().await.unwrap().0.pending.is_none());
}

async fn many_packs(v: &Arc<Volume>, name: &str) -> ([u8; 16], BTreeSet<[u8; 16]>) {
    let loaded = v.create(v.root, name, FILE).await.unwrap();
    let mut body = loaded.body.clone();
    let mut extents = vec![];
    let mut ids = BTreeSet::new();
    let mut uploads = tokio::task::JoinSet::new();
    // Synthetic authenticated metadata stresses cardinality without allocating
    // 256 MiB of plaintext. These fixture packs are never read as file data.
    for offset in 0..4200 {
        let object = v
            .store
            .namespace_store()
            .unwrap()
            .new_pack_id(false)
            .unwrap();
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
        let volume = v.clone();
        uploads.spawn(async move {
            let key = volume.data_name(&object);
            assert!(matches!(
                volume
                    .store
                    .put_data(&key, vec![0; 41], None)
                    .await
                    .unwrap(),
                PutResult::Applied(_)
            ));
        });
        if uploads.len() >= 32 {
            uploads.join_next().await.unwrap().unwrap();
        }
        extents.push(piece);
    }
    while let Some(result) = uploads.join_next().await {
        result.unwrap();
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
    let (id, old) = many_packs(&v, "truncate").await;
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    f.resize(0).unwrap();
    f.commit().await.unwrap();
    drop(f);
    v.store.namespace_store().unwrap().close_uploads().await;
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    assert_eq!(v.load(id).await.unwrap().body.size().unwrap(), 0);
    let (id, old) = many_packs(&v, "unlink").await;
    v.unlink(v.root, "unlink").await.unwrap();
    v.store.namespace_store().unwrap().close_uploads().await;
    v.collect_garbage_online(true).await.unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(matches!(v.load(id).await, Err(Error::Missing)));
    assert!(!exists(&server, &v, &old));
}

async fn skew_death_time(v: &Volume, server: &Server, id: [u8; 16]) {
    let ns = v.store.namespace_store().unwrap();
    let (mut root, _) = ns.gc_root().await.unwrap();
    let history = ns.gc_history(&root, 1000).await.unwrap();
    let now = crate::volume::online_gc::now().unwrap();
    let mut head = None;
    for (_, mut h) in history.into_iter().rev() {
        // The first pack's retirement is inside the retention window while
        // all earlier and later commits appear to have expired.
        h.retired_at = if h.deaths.iter().any(|d| d.pack == id) {
            now
        } else {
            now.saturating_sub(25)
        };
        h.previous = head;
        head = Some(ns.put_gc("history", h.encode().unwrap()).await.unwrap());
    }
    root.gc.history = head;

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
async fn clock_skew_cannot_expire_a_later_pack_before_an_older_death() {
    let server = Server::new();
    let v = volume(&server).await;
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 86).await;
    let old = packs(&v, id).await;
    let pack = *old.first().unwrap();
    write(&v, &server, id, 87).await;
    let newer = packs(&v, id).await;
    write(&v, &server, id, 88).await;
    skew_death_time(&v, &server, pack).await;
    v.collect_garbage_online_with_options(OnlineGcOptions {
        retention: Duration::from_secs(20),
        ..options()
    })
    .await
    .unwrap();
    assert!(exists(&server, &v, &old));
    assert!(
        exists(&server, &v, &newer),
        "later generation must wait for the older history boundary"
    );
    v.store.namespace_store().unwrap().close_uploads().await;
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    assert!(!exists(&server, &v, &newer));
    v.collect_garbage_online(true).await.unwrap();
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
    assert!(root.gc.scanning.is_none());
    let other = ns.with_empty_caches();
    other.gc_begin().await.unwrap();
}

#[tokio::test]
async fn snapshot_rc_counts_ids_at_birth_excludes_death_and_consumes_each_drop_once() {
    use crate::format::gc::Identity;
    let server = Server::new();
    let v = volume(&server).await;
    let ns = v.store.namespace_store().unwrap();
    let file = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, file, 1).await;
    let old = packs(&v, file).await;
    let key = Identity::Pack(*old.first().unwrap());
    let first = v
        .create_snapshot("a", SnapshotOptions::default())
        .await
        .unwrap();
    // Publish another ID for the very same source, without advancing its height.
    let mut duplicate = first.clone();
    duplicate.id = crate::crypto::random_uuid().unwrap();
    duplicate.name = "b".into();
    v.transaction(|view| {
        let duplicate = duplicate.clone();
        async move {
            let mut loaded = view.read_snapshot_catalog().await?;
            loaded.catalog.snapshots.push(duplicate);
            view.publish_snapshot_catalog(&loaded.catalog, &loaded.extensions, Some(&loaded.etag))
                .await
        }
    })
    .await
    .unwrap();
    write(&v, &server, file, 2).await;
    let at_death = v
        .create_snapshot("c", SnapshotOptions::default())
        .await
        .unwrap();
    v.store.namespace_store().unwrap().close_uploads().await;
    v.collect_garbage_online(true).await.unwrap();
    let checkpoint = ns
        .gc_fold(&ns.gc_root().await.unwrap().0, &[], 1000)
        .await
        .unwrap();
    let c = &checkpoint.counts[&key];
    assert_eq!(
        (c.birth, c.death, c.refs, c.snapshot_rc),
        (first.generation, Some(at_death.generation), 0, 2)
    );
    v.delete_snapshot(first.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online_with_options(OnlineGcOptions {
        retention: Duration::from_secs(3600),
        ..options()
    })
    .await
    .unwrap();
    let root = ns.gc_root().await.unwrap().0;
    let history = ns.gc_history(&root, 1000).await.unwrap();
    assert!(!history.is_empty());
    let g = ns.gc_register().await.unwrap().0;
    assert_eq!(
        ns.gc_fold_prefix(&root, &history, g.applied, 1000, true)
            .await
            .unwrap()
            .counts[&key]
            .snapshot_rc,
        2
    );
    for _ in 0..2 {
        v.collect_garbage_online(true).await.unwrap();
        let checkpoint = ns
            .gc_fold(&ns.gc_root().await.unwrap().0, &[], 1000)
            .await
            .unwrap();
        assert_eq!(checkpoint.counts[&key].snapshot_rc, 1);
        assert!(exists(&server, &v, &old));
    }
    v.delete_snapshot(duplicate.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    v.open_snapshot(at_death.id).await.unwrap();
}

#[tokio::test]
async fn direct_preuploads_survive_a_scan_without_a_second_put() {
    let server = Server::new();
    let (v, mut file) = server.file_with_single_record_packs(8 * 1024 * 1024).await;
    let ns = v.store.namespace_store().unwrap();
    let data = vec![88; 16 * 1024 * 1024];
    file.write(0, &data).await.unwrap();
    tokio::time::timeout(Duration::from_secs(45), async {
        while server.state.pack_puts.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    v.collect_garbage_online(true).await.unwrap();
    let gc = ns.gc_root().await.unwrap().0.gc;
    assert_eq!((gc.current_epoch, gc.closed_epoch), (1, 0));
    file.commit().await.unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 2);
    let mut reader = v
        .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, data.len()).await.unwrap(), data);
}

#[tokio::test]
async fn background_writeback_accepts_mixed_open_epochs_without_latching() {
    let server = Server::new();
    let (v, mut file) = server.file_with_single_record_packs(65536).await;
    let ns = v.store.namespace_store().unwrap();
    let queue = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(queue.clone().run());
    file.write(0, &vec![1; 65536]).await.unwrap();
    wait_for(|| server.state.pack_puts.load(Ordering::SeqCst) == 1).await;
    ns.tick_epoch().await;
    file.write(65536, &vec![2; 65536]).await.unwrap();
    wait_for(|| server.state.pack_puts.load(Ordering::SeqCst) == 2).await;
    v.collect_garbage_online(true).await.unwrap();
    assert_eq!(v.collect_orphans(true).await.unwrap().expired_logs, 0);
    file.commit_background().await.unwrap();
    file.commit().await.unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 2);
    let ids = pieces(&file.base.body);
    assert_eq!(
        ids.iter()
            .map(|p| crate::storage::namespace::pack_epoch(&p.object))
            .collect::<Vec<_>>(),
        [1, 2]
    );
    queue.shutdown().await;
    worker.await.unwrap();
}

#[tokio::test]
async fn retired_open_pack_waits_for_closure_before_physical_collection() {
    let server = Server::new();
    let v = volume(&server).await;
    let ns = v.store.namespace_store().unwrap();
    let id = v.create(v.root, "file", FILE).await.unwrap().body.id;
    write(&v, &server, id, 5).await;
    let old = packs(&v, id).await;
    ns.tick_epoch().await;
    write(&v, &server, id, 6).await;
    let report = v.collect_garbage_online(true).await.unwrap();
    assert_eq!(report.candidate_packs, 1);
    let retired = old.first().unwrap();
    assert!(v.read_shared_pack(retired).await.unwrap().unwrap().0.sealed);
    assert_eq!(report.deleted_objects, 0);
    assert_eq!(v.collect_orphans(true).await.unwrap().expired_logs, 0);
    assert!(exists(&server, &v, &old));
    ns.tick_epoch().await;
    v.collect_orphans(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    assert!(v.read_shared_pack(retired).await.unwrap().is_none());
    assert_eq!(data(&v, &server, id).await, vec![6; 8192]);
}

#[tokio::test]
async fn expired_pack_is_resealed_from_spool_without_replacing_open_or_committed_packs() {
    use crate::storage::namespace::pack_epoch;
    for queued in [false, true] {
        let server = Server::new();
        let (v, mut file) = server.file_with_single_record_packs(65536).await;
        let ns = v.store.namespace_store().unwrap();
        let block = 65536;
        file.write(0, &vec![1; block]).await.unwrap();
        file.commit().await.unwrap();
        let committed = pieces(&file.base.body)[0].object;
        let queue = queued.then(|| {
            let q = v.enable_commit_queue().unwrap();
            let worker = tokio::spawn(q.clone().run());
            (q, worker)
        });
        file.write(block as u64, &vec![2; block]).await.unwrap();
        file.uploads.drain(&v).await;
        let expired = file.uploads.staged_pieces().next().unwrap().object;
        ns.tick_epoch().await;
        file.write(2 * block as u64, &vec![3; block]).await.unwrap();
        file.uploads.drain(&v).await;
        let open = file.uploads.staged_pieces().last().unwrap().object;
        assert_eq!((pack_epoch(&expired), pack_epoch(&open)), (1, 2));
        let peer = ns.with_empty_caches();
        peer.tick_epoch().await;
        peer.collect_orphans(true, 100).await.unwrap();
        assert!(!exists(&server, &v, &BTreeSet::from([expired])));
        assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 3);
        if queued {
            file.commit_background().await.unwrap();
            file.commit_background().await.unwrap();
        } else {
            file.commit().await.unwrap();
        }
        let ids = pieces(&file.base.body);
        assert_eq!(ids[0].object, committed);
        assert_eq!(pack_epoch(&ids[1].object), 3);
        assert_eq!(ids[2].object, open);
        assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 4);
        let mut reader = v
            .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
            .unwrap();
        assert_eq!(
            reader.read(0, 3 * block).await.unwrap(),
            [vec![1; block], vec![2; block], vec![3; block]].concat()
        );
        if let Some((q, worker)) = queue {
            q.shutdown().await;
            worker.await.unwrap();
        }
    }
}

#[tokio::test]
async fn expired_pack_replacement_failure_stays_latched_until_explicit_retry() {
    let server = Server::new();
    let (v, mut file) = server.file_with_single_record_packs(65536).await;
    file.write(0, &vec![5; 65536]).await.unwrap();
    file.uploads.drain(&v).await;
    v.store.namespace_store().unwrap().close_uploads().await;
    server.state.deny_chunks.store(true, Ordering::SeqCst);
    assert!(file.commit_background().await.is_err());
    server.state.deny_chunks.store(false, Ordering::SeqCst);
    assert!(file.commit_background().await.is_err());
    assert!(file.is_dirty());
    assert_eq!(
        v.load(file.base.body.id)
            .await
            .unwrap()
            .body
            .size()
            .unwrap(),
        0
    );
    file.commit().await.unwrap();
    assert_eq!(data(&v, &server, file.base.body.id).await, vec![5; 8192]);
}

#[tokio::test]
async fn small_gc_batches_make_progress_without_relaxing_inventory_limits() {
    use crate::volume::{GcBatch, GcStatus};
    let server = Server::new();
    let v = volume(&server).await;
    let ns = v.store.namespace_store().unwrap();
    let id = v.create(v.root, "batch", FILE).await.unwrap().body.id;
    for i in 1..=4 {
        write(&v, &server, id, i).await;
    }
    ns.close_uploads().await;
    let batch = GcBatch {
        generations: 1,
        deletions: 1,
        history_bytes: 1,
        ..Default::default()
    };
    let original = ns.gc_register().await.unwrap().0;
    let preview = v.collect_garbage_online_batch(false, batch).await.unwrap();
    assert_eq!(preview.status, GcStatus::MoreWork);
    assert_eq!(preview.expired_roots, 1);
    assert_eq!(
        original.revision,
        ns.gc_register().await.unwrap().0.revision
    );
    assert!(
        v.run_online_batch(
            OnlineGcOptions {
                max_objects: 1,
                delete: false,
                ..options()
            },
            batch
        )
        .await
        .is_err()
    );
    let mut previous = original.applied;
    let mut resumed = false;
    for _ in 0..128 {
        let report = v.collect_garbage_online_batch(true, batch).await.unwrap();
        assert!(report.resumed_deletions + report.deleted_objects <= 1);
        resumed |= report.resumed_deletions > 0;
        let gc = ns.gc_register().await.unwrap().0;
        assert!(gc.applied >= previous && gc.applied <= previous + 1);
        previous = gc.applied;
        if report.status == GcStatus::Complete {
            assert!(resumed);
            assert!(gc.pending.is_none());
            assert_eq!(gc.cleaned, gc.applied);
            assert_eq!(gc.applied, ns.gc_root().await.unwrap().0.generation);
            assert_eq!(data(&v, &server, id).await, vec![4; 8192]);
            return;
        }
        assert_eq!(report.status, GcStatus::MoreWork);
    }
    panic!("bounded online GC did not finish");
}

#[tokio::test]
async fn snapshot_drop_after_an_indexed_batch_cut_keeps_the_old_pack_pinned() {
    use crate::volume::{GcBatch, GcStatus};
    let server = Server::new();
    let v = volume(&server).await;
    let ns = v.store.namespace_store().unwrap();
    let id = v.create(v.root, "cut", FILE).await.unwrap().body.id;
    write(&v, &server, id, 41).await;
    let old = packs(&v, id).await;
    let info = v
        .create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    write(&v, &server, id, 42).await;
    let cut = ns.gc_root().await.unwrap().0.generation;
    v.delete_snapshot(info.id, SnapshotOptions::default())
        .await
        .unwrap();
    ns.close_uploads().await;
    v.collect_garbage_online_with_options(OnlineGcOptions {
        retention: Duration::from_secs(86400),
        ..options()
    })
    .await
    .unwrap();
    let g = ns.gc_register().await.unwrap().0;
    assert!(g.delta.as_ref().unwrap().drops);
    let batch = GcBatch {
        generations: (cut - g.applied) as usize,
        ..Default::default()
    };
    let first = v.collect_garbage_online_batch(true, batch).await.unwrap();
    assert_eq!(first.status, GcStatus::MoreWork);
    assert_eq!(ns.gc_register().await.unwrap().0.applied, cut);
    assert!(exists(&server, &v, &old));
    v.collect_garbage_online(true).await.unwrap();
    assert!(!exists(&server, &v, &old));
    assert_eq!(data(&v, &server, id).await, vec![42; 8192]);
}
