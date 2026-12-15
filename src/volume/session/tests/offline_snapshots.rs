use super::*;
use crate::volume::{GcOptions, SnapshotOptions, SnapshotView};

fn offline() -> SnapshotOptions {
    SnapshotOptions {
        offline: true,
        ..Default::default()
    }
}
async fn volume(server: &Server, suite: u16) -> Arc<Volume> {
    let mut v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"snapshots",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    Arc::get_mut(&mut v).unwrap().suite = encryption::algorithm(suite).unwrap();
    v
}
async fn read(view: &SnapshotView, server: &Server, id: [u8; 16], size: usize) -> Vec<u8> {
    view.file(view.load(id).await.unwrap(), &server.cache)
        .unwrap()
        .read(0, size)
        .await
        .unwrap()
}
async fn sweep(v: &Volume) -> crate::volume::GcReport {
    v.collect_garbage(GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn saved_data_survives_live_overwrite_unlink_gc_and_reopen_for_both_suites() {
    for suite in [encryption::XCHACHA20_POLY1305, encryption::AES256_GCM_SIV] {
        let server = Server::new();
        let v = volume(&server, suite).await;
        let loaded = v.create(v.root, "file", FILE).await.unwrap();
        let id = loaded.body.id;
        let mut f = v.file(loaded, &server.cache).unwrap();
        let bytes: Vec<_> = (0..300_000).map(|i| (i % 251) as u8).collect();
        f.write(0, &bytes).await.unwrap();
        f.commit().await.unwrap();
        drop(f);
        v.link(id, v.root, "alias").await.unwrap();
        let before = v.load(id).await.unwrap();
        let gets = server.state.pack_get_bytes.load(Ordering::SeqCst);
        let puts = server.state.pack_puts.load(Ordering::SeqCst);
        let info = v.create_snapshot("before", offline()).await.unwrap();
        assert_ne!(info.tree.id, [0; 16]);
        assert_eq!(server.state.pack_get_bytes.load(Ordering::SeqCst), gets);
        assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), puts);
        let view = v.open_snapshot(info.id).await.unwrap();
        let saved = view.load(id).await.unwrap();
        assert_eq!(saved.key.0, before.key.0);
        assert_eq!(saved.body, before.body);
        assert_eq!(
            view.lookup(view.root(), "alias").await.unwrap().unwrap().id,
            id
        );
        assert_eq!(read(&view, &server, id, bytes.len()).await, bytes);
        let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
        f.write(0, &vec![99; bytes.len()]).await.unwrap();
        f.commit().await.unwrap();
        drop(f);
        v.unlink(v.root, "file").await.unwrap();
        v.unlink(v.root, "alias").await.unwrap();
        drop(view);
        let report = sweep(&v).await;
        assert_eq!(report.snapshots, 1);
        assert_eq!(report.snapshot_inodes, 2);
        assert_eq!(report.live_inodes, 1);
        assert_eq!(report.logical_file_bytes, 0);
        let reopened = Volume::open(
            Connection::test_client(&server.endpoint),
            "unit/".into(),
            b"snapshots",
            None,
            WriterPolicy {
                chunk_size: 128 * 1024,
                parallelism: 2,
                ..WriterPolicy::default()
            },
        )
        .await
        .unwrap();
        let view = reopened.open_snapshot(info.id).await.unwrap();
        assert_eq!(read(&view, &server, id, bytes.len()).await, bytes);
        drop(view);
        reopened.delete_snapshot(info.id, offline()).await.unwrap();
        assert!(reopened.list_snapshots().await.unwrap().is_empty());
        let report = sweep(&reopened).await;
        assert_eq!(report.snapshots, 0);
        assert!(report.deleted_objects + report.namespace_versions_deleted > 0);
        assert!(
            !server
                .state
                .objects
                .lock()
                .unwrap()
                .keys()
                .any(|k| k.starts_with("unit/packs/"))
        );
    }
}

#[tokio::test]
async fn restore_preserves_metadata_hardlinks_symlinks_and_sparse_files_with_fresh_ids() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let dir = v.create(v.root, "dir", inode::DIRECTORY).await.unwrap();
    let file = v
        .create_with_metadata(
            dir.body.id,
            "file",
            FILE,
            crate::format::metadata::Metadata::new(123, 456, 0o640),
        )
        .await
        .unwrap();
    let id = file.body.id;
    let mut f = v.file(file, &server.cache).unwrap();
    f.write(0, b"head").await.unwrap();
    f.resize(1_000_000).unwrap();
    f.write(999_996, b"tail").await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    v.link(id, v.root, "alias").await.unwrap();
    v.symlink(v.root, "link", b"dir/file", Default::default())
        .await
        .unwrap();
    let original = v.load(id).await.unwrap();
    let info = v.create_snapshot("saved", offline()).await.unwrap();
    let puts = server.state.pack_puts.load(Ordering::SeqCst);
    let gets = server.state.pack_get_bytes.load(Ordering::SeqCst);
    let namespace = v.store.namespace_store().unwrap();
    let before = namespace.gc_root().await.unwrap().0.generation;
    let restored = v
        .restore_snapshot(info.id, v.root, "restored", offline())
        .await
        .unwrap();
    assert_eq!(namespace.gc_root().await.unwrap().0.generation, before + 1);
    assert_ne!(restored.body.id, v.root);
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), puts);
    assert_eq!(server.state.pack_get_bytes.load(Ordering::SeqCst), gets);
    let restored_dir = v.lookup(restored.body.id, "dir").await.unwrap().unwrap();
    let restored_file = v.lookup(restored_dir.id, "file").await.unwrap().unwrap();
    let alias = v.lookup(restored.body.id, "alias").await.unwrap().unwrap();
    assert_eq!(alias.id, restored_file.id);
    assert_ne!(alias.id, id);
    let copy = v.load(alias.id).await.unwrap();
    assert_eq!(copy.body.metadata, original.body.metadata);
    assert_eq!(pieces(&copy.body), pieces(&original.body));
    assert_eq!(copy.body.nlink, 2);
    let link = v.lookup(restored.body.id, "link").await.unwrap().unwrap();
    assert_eq!(v.readlink(link.id).await.unwrap(), b"dir/file");
    let mut f = v.file(copy, &server.cache).unwrap();
    assert_eq!(f.read(0, 8).await.unwrap(), b"head\0\0\0\0");
    assert_eq!(f.read(999_992, 8).await.unwrap(), b"\0\0\0\0tail");
    f.write(0, b"copy").await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    let view = v.open_snapshot(info.id).await.unwrap();
    assert_eq!(read(&view, &server, id, 4).await, b"head");
    assert!(matches!(
        v.restore_snapshot(info.id, v.root, "restored", offline())
            .await,
        Err(Error::Exists)
    ));
    drop(view);
    v.delete_snapshot(info.id, offline()).await.unwrap();
    sweep(&v).await;
    let mut f = v
        .file(v.load(alias.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(f.read(0, 4).await.unwrap(), b"copy");
}

#[tokio::test]
async fn indexed_file_and_directory_pages_remain_private_and_readable_after_source_retirement() {
    let server = Server::new();
    let (v, id) = super::scaling::large(&server).await;
    let mut root = v.load(v.root).await.unwrap();
    let entries: Vec<_> = (0..1100)
        .map(|i| crate::format::directory::Entry {
            name: format!("alias-{i:04}"),
            id,
            kind: FILE,
        })
        .collect();
    root.body.content = v
        .build_directory(&root, &crate::format::directory::Directory { entries })
        .await
        .unwrap();
    root.body.generation += 1;
    v.publish(&root, &root.body, Some(&root.etag))
        .await
        .unwrap();
    let info = v.create_snapshot("indexed", offline()).await.unwrap();
    let view = v.open_snapshot(info.id).await.unwrap();
    assert_eq!(view.list(view.root()).await.unwrap().len(), 1100);
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    f.write(128 * 2500, b"changed").await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    // Retire original directory pages, dropping every original reference in one CAS.
    root = v.load(v.root).await.unwrap();
    let (content, retired) = v
        .prepare_directory(&root, &crate::format::directory::Directory::default())
        .await
        .unwrap();
    root.body.content = content;
    root.body.generation += 1;
    v.publish(&root, &root.body, Some(&root.etag))
        .await
        .unwrap();
    v.delete_objects(retired).await;
    drop(view);
    sweep(&v).await;
    let view = v.open_snapshot(info.id).await.unwrap();
    let expected: Vec<_> = (0..5000).flat_map(|i| vec![(i % 251) as u8; 128]).collect();
    assert_eq!(read(&view, &server, id, expected.len()).await, expected);
    assert_eq!(view.list(view.root()).await.unwrap().len(), 1100);
}

#[tokio::test]
async fn capture_restore_and_delete_are_online() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    assert!(
        v.restore_snapshot([1; 16], v.root, "copy", SnapshotOptions::default())
            .await
            .is_err()
    );
    assert!(
        v.create_snapshot("bad/name", SnapshotOptions::default())
            .await
            .is_err()
    );
    let scans = server.state.list_requests.load(Ordering::SeqCst);
    let info = v
        .create_snapshot(
            "saved",
            SnapshotOptions {
                offline: false,
                max_objects: 1,
            },
        )
        .await
        .unwrap();
    assert_eq!(server.state.list_requests.load(Ordering::SeqCst), scans);
    assert!(matches!(
        v.create_snapshot("saved", SnapshotOptions::default()).await,
        Err(Error::Exists)
    ));
    assert_eq!(
        v.list_snapshots().await.unwrap().as_slice(),
        std::slice::from_ref(&info)
    );
    v.delete_snapshot(info.id, SnapshotOptions::default())
        .await
        .unwrap();
    assert!(v.list_snapshots().await.unwrap().is_empty());
}

#[tokio::test]
async fn failed_catalog_publication_leaves_only_collectable_orphans() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 1));
    assert!(v.create_snapshot("failed", offline()).await.is_err());
    assert!(v.list_snapshots().await.unwrap().is_empty());
    let report = sweep(&v).await;
    assert!(
        v.store
            .get(&v.snapshot_catalog_name(), crate::format::header::MAX_SIZE)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(report.snapshots, 0);
}

#[tokio::test]
async fn failed_restore_entry_publication_keeps_snapshot_and_current_namespace() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let info = v.create_snapshot("saved", offline()).await.unwrap();
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 1));
    assert!(
        v.restore_snapshot(info.id, v.root, "failed", offline())
            .await
            .is_err()
    );
    assert!(v.lookup(v.root, "failed").await.unwrap().is_none());
    assert_eq!(v.list_snapshots().await.unwrap(), [info]);
    {
        let report = sweep(&v).await;
        assert!(report.deleted_objects + report.namespace_versions_deleted > 0);
    }
}

#[tokio::test]
async fn missing_or_corrupt_catalog_and_missing_snapshot_inode_abort_gc_before_deletes() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let info = v.create_snapshot("saved", offline()).await.unwrap();
    // Inject faults into canonical metadata, including its bundled copy.
    let key = v.snapshot_catalog_name();
    let catalog = v
        .store
        .get(&key, crate::format::header::MAX_SIZE)
        .await
        .unwrap()
        .unwrap();
    v.store.delete(&key).await.unwrap();
    let deletes = server.state.delete_started.load(Ordering::SeqCst);
    assert!(
        v.collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .is_err()
    );
    assert!(v.cold_view().list_snapshots().await.is_err());
    let PutResult::Applied(bad_etag) = v.store.put(&key, vec![0; 20], None).await.unwrap() else {
        panic!()
    };
    assert!(
        v.collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .is_err()
    );
    v.store
        .put(&key, catalog.bytes, Some(&bad_etag))
        .await
        .unwrap();
    // A missing retained radix page must also fail closed before any deletion.
    let page_key = format!(
        "{}namespace/pages/{}",
        v.prefix,
        uuid::Uuid::from_bytes(info.tree.id).simple()
    );
    server.state.objects.lock().unwrap().remove(&page_key);
    assert!(
        v.collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .is_err()
    );
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), deletes);
}

#[tokio::test]
async fn catalog_ciphertext_cannot_be_moved_to_another_volume_or_prefix() {
    let server = Server::new();
    let a = volume(&server, 1).await;
    let b = Volume::format(
        Connection::test_client(&server.endpoint),
        "other/".into(),
        b"snapshots",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let a_key = a.snapshot_catalog_name();
    let b_key = b.snapshot_catalog_name();
    let data = a
        .store
        .get(&a_key, crate::format::header::MAX_SIZE)
        .await
        .unwrap()
        .unwrap();
    let target = b
        .store
        .get(&b_key, crate::format::header::MAX_SIZE)
        .await
        .unwrap()
        .unwrap();
    b.store
        .put(&b_key, data.bytes, Some(&target.etag))
        .await
        .unwrap();
    assert!(b.cold_view().list_snapshots().await.is_err());
}

#[tokio::test]
async fn concurrent_catalog_publishers_never_silently_drop_a_successful_snapshot() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let (a, b) = tokio::join!(
        v.create_snapshot("a", offline()),
        v.create_snapshot("b", offline())
    );
    let snapshots = v.list_snapshots().await.unwrap();
    assert_eq!(
        snapshots.len(),
        usize::from(a.is_ok()) + usize::from(b.is_ok())
    );
    for info in [a, b].into_iter().flatten() {
        assert!(snapshots.contains(&info));
    }
    assert!(!snapshots.is_empty());
}

#[tokio::test]
async fn empty_inline_and_large_all_hole_files_keep_their_saved_representations() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let empty = v.create(v.root, "empty", FILE).await.unwrap();
    let inline = v.create(v.root, "inline", FILE).await.unwrap();
    let inline_id = inline.body.id;
    let mut f = v.file(inline, &server.cache).unwrap();
    f.write(0, b"saved inline").await.unwrap();
    f.commit().await.unwrap();
    drop(f);
    let sparse = v.create(v.root, "sparse", FILE).await.unwrap();
    let sparse_id = sparse.body.id;
    let mut f = v.file(sparse, &server.cache).unwrap();
    f.resize(1 << 40).unwrap();
    f.commit().await.unwrap();
    drop(f);
    let info = v
        .create_snapshot("small-and-sparse", offline())
        .await
        .unwrap();
    let view = v.open_snapshot(info.id).await.unwrap();
    assert_eq!(read(&view, &server, empty.body.id, 10).await, b"");
    assert_eq!(read(&view, &server, inline_id, 100).await, b"saved inline");
    assert!(matches!(
        view.load(inline_id).await.unwrap().body.content,
        InodeContent::Inline(_)
    ));
    let mut f = view
        .file(view.load(sparse_id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(f.size(), 1 << 40);
    assert_eq!(f.read((1 << 40) - 10, 10).await.unwrap(), vec![0; 10]);
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_concurrent_commit_rebases_capture_without_changing_its_t0_tree() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let catalog = v.read_snapshot_catalog().await.unwrap();
    v.publish_snapshot_catalog(
        &catalog.catalog,
        &external_extensions(),
        Some(&catalog.etag),
    )
    .await
    .unwrap();
    let started = server.state.started.load(Ordering::SeqCst);
    let metadata_puts = server.state.metadata_puts.load(Ordering::SeqCst);
    *server.state.block.lock().unwrap() = true;
    let writer = v.clone();
    let task = tokio::spawn(async move { writer.create_snapshot("raced", offline()).await });
    wait_for(|| server.state.started.load(Ordering::SeqCst) > started).await;
    // The first catalog preparation is blocked; the live namespace can still advance.
    let loaded = v.load(v.root).await.unwrap();
    let mut body = loaded.body.clone();
    body.generation += 1;
    v.publish(&loaded, &body, Some(&loaded.etag)).await.unwrap();
    server.release();
    let info = task.await.unwrap().unwrap();
    let snapshot = v.open_snapshot(info.id).await.unwrap();
    assert_eq!(
        snapshot.load(v.root).await.unwrap().body.generation,
        loaded.body.generation
    );
    assert_eq!(
        v.load(v.root).await.unwrap().body.generation,
        body.generation
    );
    assert_eq!(
        server.state.metadata_puts.load(Ordering::SeqCst) - metadata_puts,
        1,
        "one external catalog revision, embedded live inode, no catalog reupload on rebase"
    );
    assert_eq!(v.list_snapshots().await.unwrap().len(), 1);
    {
        let report = sweep(&v).await;
        assert!(report.deleted_objects + report.namespace_versions_deleted > 0);
    }
}

#[tokio::test]
async fn unknown_optional_extensions_are_preserved_across_inode_and_catalog_updates() {
    use crate::format::header::Extension;

    let server = Server::new();
    let v = volume(&server, 1).await;

    // Seed unknown optional extensions on both InodeObject and InodeBody.
    let mut file = v.create(v.root, "ext.txt", FILE).await.unwrap();
    let obj_ext = Extension {
        kind: 0x8001,
        required: false,
        value: b"inode-object-ext".to_vec(),
    };
    let body_ext = Extension {
        kind: 0x8002,
        required: false,
        value: b"inode-body-ext".to_vec(),
    };
    file.object_extensions = vec![obj_ext.clone()];
    file.body.extensions = vec![body_ext.clone()];
    file.body.generation += 1;
    v.publish(&file, &file.body, Some(&file.etag))
        .await
        .unwrap();

    // Update file contents and metadata; both extension lists must survive.
    let mut session = v
        .file(v.load(file.body.id).await.unwrap(), &server.cache)
        .unwrap();
    session.write(0, b"updated").await.unwrap();
    session.commit().await.unwrap();
    drop(session);
    v.update_metadata(
        file.body.id,
        &crate::volume::MetadataUpdate {
            mode: Some(0o600),
            ..Default::default()
        },
        (0, 0),
    )
    .await
    .unwrap();
    let reloaded = v.load(file.body.id).await.unwrap();
    assert_eq!(reloaded.object_extensions, vec![obj_ext.clone()]);
    assert_eq!(reloaded.body.extensions, vec![body_ext.clone()]);

    // Seed unknown optional extensions on CatalogObject and Catalog, then create/delete snapshots.
    let cat_obj_ext = Extension {
        kind: 0x8010,
        required: false,
        value: b"catalog-object-ext".to_vec(),
    };
    let cat_ext = Extension {
        kind: 0x8011,
        required: false,
        value: b"catalog-ext".to_vec(),
    };
    let loaded_cat = v.read_snapshot_catalog().await.unwrap();
    let mut cat = loaded_cat.catalog;
    cat.extensions = vec![cat_ext.clone()];
    v.publish_snapshot_catalog(
        &cat,
        std::slice::from_ref(&cat_obj_ext),
        Some(&loaded_cat.etag),
    )
    .await
    .unwrap();

    let first = v.create_snapshot("first", offline()).await.unwrap();
    // Attach an optional extension to the first SnapshotInfo entry and verify it survives creating/deleting another snapshot.
    let info_ext = Extension {
        kind: 0x8012,
        required: false,
        value: b"snapshot-info-ext".to_vec(),
    };
    let loaded_cat = v.read_snapshot_catalog().await.unwrap();
    assert_eq!(loaded_cat.extensions, vec![cat_obj_ext.clone()]);
    assert_eq!(loaded_cat.catalog.extensions, vec![cat_ext.clone()]);
    let mut cat = loaded_cat.catalog;
    cat.snapshots[0].extensions = vec![info_ext.clone()];
    v.publish_snapshot_catalog(&cat, &loaded_cat.extensions, Some(&loaded_cat.etag))
        .await
        .unwrap();

    let second = v.create_snapshot("second", offline()).await.unwrap();
    v.delete_snapshot(second.id, offline()).await.unwrap();

    let final_cat = v.read_snapshot_catalog().await.unwrap();
    assert_eq!(final_cat.extensions, vec![cat_obj_ext]);
    assert_eq!(final_cat.catalog.extensions, vec![cat_ext]);
    assert_eq!(final_cat.catalog.snapshots.len(), 1);
    assert_eq!(final_cat.catalog.snapshots[0].id, first.id);
    assert_eq!(final_cat.catalog.snapshots[0].extensions, vec![info_ext]);

    // Snapshot copy also preserves inode object/body extensions.
    let view = v.open_snapshot(first.id).await.unwrap();
    let saved = view.load(file.body.id).await.unwrap();
    assert_eq!(saved.object_extensions, vec![obj_ext]);
    assert_eq!(saved.body.extensions, vec![body_ext]);
}

async fn pause_restore_at_publication(
    server: &Server,
    v: &Arc<Volume>,
    id: [u8; 16],
) -> tokio::task::JoinHandle<crate::volume::Result<crate::volume::Loaded>> {
    server.externalize(v, v.root).await;
    *server.state.inode.lock().unwrap() = v.inode_name(&v.root).unwrap();
    *server.state.block_inode.lock().unwrap() = true;
    let started = server.state.inode_started.load(Ordering::SeqCst);
    let restore = {
        let v = v.clone();
        tokio::spawn(async move {
            v.restore_snapshot(id, v.root, "restored", SnapshotOptions::default())
                .await
        })
    };
    wait_for(|| server.state.inode_started.load(Ordering::SeqCst) > started).await;
    // Let the competing writer update the same parent while this PUT waits.
    server.state.inode.lock().unwrap().clear();
    restore
}

#[tokio::test]
async fn restore_rejects_deleted_snapshot_even_if_name_is_reused() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let saved = v
        .create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    let restore = pause_restore_at_publication(&server, &v, saved.id).await;
    v.delete_snapshot(saved.id, SnapshotOptions::default())
        .await
        .unwrap();
    v.create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    server.release();
    assert!(matches!(restore.await.unwrap(), Err(Error::Conflict)));
    assert!(v.lookup(v.root, "restored").await.unwrap().is_none());
}

#[tokio::test]
async fn restore_does_not_replace_a_concurrent_create() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let saved = v
        .create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    let restore = pause_restore_at_publication(&server, &v, saved.id).await;
    let winner = v.create(v.root, "restored", inode::FILE).await.unwrap();
    server.release();
    assert!(matches!(restore.await.unwrap(), Err(Error::Exists)));
    assert_eq!(
        v.lookup(v.root, "restored").await.unwrap().unwrap().id,
        winner.body.id
    );
}

#[tokio::test]
async fn restore_retries_a_changed_parent_without_repeating_its_inventory() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let saved = v
        .create_snapshot("saved", SnapshotOptions::default())
        .await
        .unwrap();
    let restore = pause_restore_at_publication(&server, &v, saved.id).await;
    let sibling = v.create(v.root, "sibling", inode::FILE).await.unwrap();
    let scans = server.state.list_requests.load(Ordering::SeqCst);
    server.release();
    let restored = restore.await.unwrap().unwrap();
    assert_eq!(server.state.list_requests.load(Ordering::SeqCst), scans);
    assert_eq!(
        v.lookup(v.root, "sibling").await.unwrap().unwrap().id,
        sibling.body.id
    );
    assert_eq!(
        v.lookup(v.root, "restored").await.unwrap().unwrap().id,
        restored.body.id
    );
}

#[tokio::test]
async fn restore_rebases_a_concurrent_commit_without_repeating_its_inventory() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let other = v.create(v.root, "other", inode::FILE).await.unwrap();
    let saved = v.create_snapshot("saved", offline()).await.unwrap();
    let restore = pause_restore_at_publication(&server, &v, saved.id).await;
    let scans = server.state.list_requests.load(Ordering::SeqCst);
    v.update_metadata(
        other.body.id,
        &crate::volume::MetadataUpdate {
            mode: Some(0o600),
            ..Default::default()
        },
        (0, 0),
    )
    .await
    .unwrap();
    server.release();
    let restored = restore.await.unwrap().unwrap();
    assert_eq!(server.state.list_requests.load(Ordering::SeqCst), scans);
    assert_eq!(
        v.lookup(v.root, "restored").await.unwrap().unwrap().id,
        restored.body.id
    );
    assert_eq!(v.list_snapshots().await.unwrap().len(), 1);
}

#[tokio::test]
async fn capture_exceeds_the_former_copy_limit_without_scanning_or_copying_inodes() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    for batch in 0..11 {
        v.transaction(|view| async move {
            for index in 0..100 {
                view.create(view.root, &format!("file-{}", batch * 100 + index), FILE)
                    .await?;
            }
            Ok(())
        })
        .await
        .unwrap();
    }
    let scans = server.state.list_requests.load(Ordering::SeqCst);
    let inode_puts = server.state.inode_puts.load(Ordering::SeqCst);
    let metadata_puts = server.state.metadata_puts.load(Ordering::SeqCst);
    let page_puts = server.state.page_puts.load(Ordering::SeqCst);
    let commits = v.store.namespace_store().unwrap().metrics().commits;
    let info = v
        .create_snapshot("large", SnapshotOptions::default())
        .await
        .unwrap();
    assert_eq!(server.state.list_requests.load(Ordering::SeqCst), scans);
    assert_eq!(server.state.inode_puts.load(Ordering::SeqCst), inode_puts);
    assert_eq!(
        server.state.metadata_puts.load(Ordering::SeqCst) - metadata_puts,
        0
    );
    assert!(server.state.page_puts.load(Ordering::SeqCst) - page_puts <= 4);
    assert_eq!(
        v.store.namespace_store().unwrap().metrics().commits - commits,
        1
    );
    let view = v.open_snapshot(info.id).await.unwrap();
    assert_eq!(view.list(view.root()).await.unwrap().len(), 1100);
    let last = view
        .lookup(view.root(), "file-1099")
        .await
        .unwrap()
        .unwrap();
    v.unlink(v.root, "file-1099").await.unwrap();
    assert_eq!(view.load(last.id).await.unwrap().body.kind, FILE);
    assert_eq!(
        v.open_snapshot(info.id)
            .await
            .unwrap()
            .list(view.root())
            .await
            .unwrap()
            .len(),
        1100
    );
    let namespace = v.store.namespace_store().unwrap();
    let before = namespace.gc_root().await.unwrap().0.generation;
    let restored = v
        .restore_snapshot(
            info.id,
            v.root,
            "restored-large",
            SnapshotOptions::default(),
        )
        .await
        .unwrap();
    assert!(namespace.gc_root().await.unwrap().0.generation >= before + 2);
    assert_eq!(v.list(restored.body.id).await.unwrap().len(), 1100);
    let copied = v
        .lookup(restored.body.id, "file-1099")
        .await
        .unwrap()
        .unwrap();
    assert_ne!(copied.id, last.id);
    assert_eq!(v.load(copied.id).await.unwrap().body.kind, FILE);
}

#[tokio::test]
async fn interrupted_batched_restore_leaves_no_destination_and_offline_gc_can_clean_up() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    for batch in 0..11 {
        v.transaction(|view| async move {
            for index in 0..100 {
                view.create(view.root, &format!("file-{}", batch * 100 + index), FILE)
                    .await?;
            }
            Ok(())
        })
        .await
        .unwrap();
    }
    let info = v.create_snapshot("saved", offline()).await.unwrap();
    let namespace = v.store.namespace_store().unwrap();
    let before = namespace.gc_root().await.unwrap().0.generation;
    // The restore commits detached inodes, then
    // encounters the denied root update when publishing the next batch.
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 2));
    assert!(
        v.restore_snapshot(info.id, v.root, "failed", offline())
            .await
            .is_err()
    );
    assert_eq!(namespace.gc_root().await.unwrap().0.generation, before + 1);
    assert!(v.lookup(v.root, "failed").await.unwrap().is_none());
    assert_eq!(v.list_snapshots().await.unwrap(), [info]);
    let report = sweep(&v).await;
    assert!(report.unreferenced_objects >= 1024);
    assert_eq!(v.list(v.root).await.unwrap().len(), 1100);
}

#[tokio::test]
async fn historical_catalog_entries_are_not_transitive_snapshot_pins() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let loaded = v.create(v.root, "data", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, &vec![73; 150_000]).await.unwrap();
    file.commit().await.unwrap();
    drop(file);
    let first = v
        .create_snapshot("first", SnapshotOptions::default())
        .await
        .unwrap();
    let before = server.state.list_requests.load(Ordering::SeqCst);
    v.collect_garbage(GcOptions::default()).await.unwrap();
    let lists_for_one_root = server.state.list_requests.load(Ordering::SeqCst) - before;
    let shared = v
        .create_snapshot("shared", SnapshotOptions::default())
        .await
        .unwrap();
    let before = server.state.list_requests.load(Ordering::SeqCst);
    v.collect_garbage(GcOptions::default()).await.unwrap();
    assert_eq!(
        server.state.list_requests.load(Ordering::SeqCst) - before,
        lists_for_one_root,
        "additional retained roots must reuse the physical inventory"
    );
    v.unlink(v.root, "data").await.unwrap();
    // This captures a catalog mentioning both earlier snapshots. It must not pin them.
    let empty = v
        .create_snapshot("empty", SnapshotOptions::default())
        .await
        .unwrap();
    v.delete_snapshot(first.id, SnapshotOptions::default())
        .await
        .unwrap();
    sweep(&v).await;
    let view = v.open_snapshot(shared.id).await.unwrap();
    assert_eq!(read(&view, &server, id, 4).await, vec![73; 4]);
    let frozen = v.snapshot_volume(&shared);
    assert!(
        frozen
            .store
            .put_data(&v.data_name(&[3; 16]), vec![1], None)
            .await
            .is_err()
    );
    assert!(
        frozen
            .store
            .delete(&v.inode_name(&id).unwrap())
            .await
            .is_err()
    );
    drop(view);
    drop(frozen);
    v.delete_snapshot(shared.id, SnapshotOptions::default())
        .await
        .unwrap();
    sweep(&v).await;
    assert!(
        v.open_snapshot(empty.id)
            .await
            .unwrap()
            .list(v.root)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !server
            .state
            .objects
            .lock()
            .unwrap()
            .keys()
            .any(|key| key.starts_with("unit/packs/"))
    );
}

#[tokio::test]
async fn native_acl_and_full_user_map_survive_clone_and_restore() {
    use crate::{format::acl, volume::XattrSetMode::Set};
    let server = Server::new();
    let v = volume(&server, 1).await;
    let id = v.create(v.root, "source", FILE).await.unwrap().body.id;
    // One count byte, one name length byte, six name bytes and two value length bytes.
    let data = vec![0xff; 16 * 1024 - 10];
    v.set_xattr(id, b"user.x", &data, Set).await.unwrap();
    assert!(matches!(
        v.set_xattr(id, b"user.y", &[], Set).await,
        Err(Error::NoSpace)
    ));

    let mut acl = 2_u32.to_le_bytes().to_vec();
    for (tag, permissions) in [(1_u16, 6_u16), (4, 4), (16, 4), (32, 0)] {
        acl.extend(tag.to_le_bytes());
        acl.extend(permissions.to_le_bytes());
        acl.extend(u32::MAX.to_le_bytes());
    }
    v.set_acl(id, acl::ACCESS, &acl, Set, (0, 0)).await.unwrap();
    let original = v.load(id).await.unwrap().body;
    assert!(original.extensions.is_empty());
    let inode::UserXattrs::Inline(values) = &original.xattrs;
    assert_eq!(values[b"user.x".as_slice()], data);
    assert!(original.access_acl.is_some());
    let mut invalid = original.clone();
    invalid.metadata.mode ^= 0o040;
    assert!(invalid.encode().is_err());
    invalid = original;
    invalid.default_acl = invalid.access_acl.clone();
    assert!(invalid.encode().is_err());

    let saved = v.create_snapshot("saved", offline()).await.unwrap();
    let clone = v.clone_file(id, v.root, "clone").await.unwrap();
    v.remove_acl(id, acl::ACCESS, 0).await.unwrap();
    v.remove_xattr(id, b"user.x").await.unwrap();
    let restored = v
        .restore_snapshot(saved.id, v.root, "restored", SnapshotOptions::default())
        .await
        .unwrap();
    let copy = v.lookup(restored.body.id, "source").await.unwrap().unwrap();
    for target in [clone.body.id, copy.id] {
        assert_eq!(v.get_xattr(target, acl::ACCESS).await.unwrap(), acl);
        assert_eq!(v.get_xattr(target, b"user.x").await.unwrap(), data);
    }
}
