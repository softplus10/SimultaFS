use super::*;
use crate::{
    format::directory::Entry,
    volume::{GcOptions, resources::Limits},
};

#[tokio::test]
async fn repeated_large_directory_attributes_reuse_immutable_revisions() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"large listing",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    for i in 0..300 {
        v.create(v.root, &format!("file-{i:04}"), inode::FILE)
            .await
            .unwrap();
    }
    let reader = v.cold_view();
    reader
        .set_metadata_cache_ttl(Duration::from_secs(20))
        .unwrap();
    let entries = reader.list(reader.root).await.unwrap();
    let cold_before = server.state.payload_gets.load(Ordering::SeqCst);
    for entry in &entries {
        reader.load(entry.id).await.unwrap();
    }
    assert_eq!(
        server.state.payload_gets.load(Ordering::SeqCst) - cold_before,
        0,
        "cold inode attributes must come from bundled radix leaves"
    );
    let before = server.state.payload_gets.load(Ordering::SeqCst);
    for entry in &entries {
        reader.load(entry.id).await.unwrap();
    }
    assert_eq!(
        server.state.payload_gets.load(Ordering::SeqCst) - before,
        0,
        "an unchanged directory should not refetch every inode on a second scan"
    );
}

#[tokio::test]
async fn directory_attribute_batches_read_one_root_independent_of_upload_parallelism() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"listing batch",
        WriterPolicy {
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    for i in 0..40 {
        v.create(v.root, &format!("file-{i:04}"), inode::FILE)
            .await
            .unwrap();
    }
    let before = server.state.root_gets.load(Ordering::SeqCst);
    let entries = v
        .directory_after_with_inodes(v.root, None, 32)
        .await
        .unwrap();
    assert_eq!(entries.len(), 32);
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 1);
    for (entry, loaded) in &entries {
        assert_eq!(entry.id, loaded.as_ref().unwrap().body.id);
    }
    let old_view = v.fresh_read_view().await.unwrap();
    v.unlink(v.root, "file-0000").await.unwrap();
    let old = old_view
        .directory_after_with_inodes(v.root, None, 32)
        .await
        .unwrap();
    assert_eq!(old[0].0.name, "file-0000");
    assert!(old[0].1.is_some());
    let fresh = v
        .directory_after_with_inodes(v.root, None, 32)
        .await
        .unwrap();
    assert_eq!(fresh[0].0.name, "file-0001");
}

#[tokio::test]
async fn inherited_create_reuses_parent_read_and_keeps_setgid_rules() {
    let server = Server::new();
    let v = Volume::format_with_metadata(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"inherit test",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
        crate::format::metadata::Metadata::new(10, 42, 0o2775),
    )
    .await
    .unwrap();
    let v = Arc::new(v.cold_view());
    let before = server.state.payload_gets.load(Ordering::SeqCst);
    let file = v
        .create_inheriting_metadata(
            v.root,
            "file",
            inode::FILE,
            crate::format::metadata::Metadata::new(11, 12, 0o640),
        )
        .await
        .unwrap();
    assert_eq!(file.body.metadata.gid, 42);
    assert_eq!(file.body.metadata.uid, 11);
    assert_eq!(file.body.metadata.mode, 0o640);
    assert_eq!(
        server.state.payload_gets.load(Ordering::SeqCst) - before,
        0,
        "parent revision is bundled with its radix leaf"
    );
    let directory = v
        .create_inheriting_metadata(
            v.root,
            "dir",
            inode::DIRECTORY,
            crate::format::metadata::Metadata::new(11, 12, 0o750),
        )
        .await
        .unwrap();
    assert_eq!(directory.body.metadata.gid, 42);
    assert_eq!(directory.body.metadata.mode, 0o2750);
}

#[tokio::test]
async fn conditional_upload_retry_keeps_bytes_and_does_not_rebase_stale_etag() {
    let server = Server::new();
    let connection = Connection::test_client_attempts(&server.endpoint, 3);
    // The server stores the chunk and drops the successful response. The SDK
    // retries the same create-only PUT. Its ensuing 412 cannot grant ownership.
    *server.state.lose_put_once.lock().unwrap() = Some((false, true));
    let bytes = vec![37; 128 * 1024];
    assert!(matches!(
        connection
            .put_data("unit/retry", bytes.clone(), None)
            .await
            .unwrap(),
        PutResult::Conflict
    ));
    let existing = connection
        .get_data("unit/retry", bytes.len())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(existing.bytes, bytes);
    let etag = existing.etag;
    assert_eq!(server.state.completed.load(Ordering::SeqCst), 1);
    assert_eq!(server.state.started.load(Ordering::SeqCst), 2);
    assert!(matches!(
        connection
            .put_data("unit/retry", b"updated".to_vec(), Some(&etag))
            .await
            .unwrap(),
        PutResult::Applied(_)
    ));
    assert!(matches!(
        connection
            .put_data("unit/retry", b"stale".to_vec(), Some(&etag))
            .await
            .unwrap(),
        PutResult::Conflict
    ));
    assert_eq!(
        connection
            .get_data("unit/retry", bytes.len())
            .await
            .unwrap()
            .unwrap()
            .bytes,
        b"updated"
    );
}

pub(super) async fn large(server: &Server) -> (Arc<Volume>, [u8; 16]) {
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"index test",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let loaded = v.create(v.root, "large", inode::FILE).await.unwrap();
    let id = loaded.body.id;
    let object = v
        .store
        .namespace_store()
        .unwrap()
        .new_pack_id(false)
        .unwrap();
    let mut body = loaded.body.clone();
    body.generation = 6000;
    body.content = InodeContent::Chunks(ChunkedContent {
        size: 128 * 5000,
        extents: (0..5000)
            .map(|i| {
                Piece::whole(
                    i * 128,
                    128,
                    object,
                    i * 168,
                    inode::DataContext {
                        id: crypto::random_uuid().unwrap(),
                        key: crypto::random_array().unwrap(),
                    },
                )
            })
            .collect(),
    });
    body.mutations = (1..=5000)
        .map(|generation| Mutation {
            generation,
            size_changed: generation == 5000,
            attribute_fields: 0,
            ranges: vec![(generation * 64, generation * 64 + 1)],
        })
        .collect();
    let name = v.data_name(&object);
    let mut bytes = vec![];
    for (index, piece) in pieces(&body).iter().enumerate() {
        let context = crate::format::data_chunk::RecordContext {
            filesystem_id: &v.fs_id,
            data_id: &piece.data.id,
            object_key: &name,
            offset: (index * 168) as u64,
        };
        bytes.extend_from_slice(
            &objects::seal_record(
                &SecretKey::from_bytes(piece.data.key),
                &context,
                &loaded.suite,
                &[(index % 251) as u8; 128],
            )
            .unwrap(),
        );
    }
    assert!(matches!(
        v.store.put_data(&name, bytes, None).await.unwrap(),
        PutResult::Applied(_)
    ));
    v.publish_file(&loaded, body).await.unwrap();
    (v, id)
}
#[tokio::test]
async fn large_extent_and_version_trees_read_by_path_copy_edits_and_survive_gc() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    let loaded = v.load(id).await.unwrap();
    assert!(matches!(loaded.body.content, InodeContent::Indexed(_)));
    assert!(loaded.body.encode().unwrap().len() < 4096);
    let before = server.state.payload_gets.load(Ordering::SeqCst);
    let mut f = v.file(loaded, &server.cache).unwrap();
    assert_eq!(
        f.read(1234 * 128 + 7, 6).await.unwrap(),
        vec![(1234 % 251) as u8; 6]
    );
    assert!(server.state.payload_gets.load(Ordering::SeqCst) - before <= 5);
    let read_requests = server.state.payload_gets.load(Ordering::SeqCst);
    f.commit().await.unwrap();
    assert_eq!(
        server.state.payload_gets.load(Ordering::SeqCst),
        read_requests
    );
    f.prepare().await.unwrap();
    assert!(f.base.body.mutations.len() > 4096);
    let old_pages = v.index_page_names(&f.base).unwrap();
    let puts = server.state.metadata_puts.load(Ordering::SeqCst);
    f.write(2000 * 128 + 3, b"changed").await.unwrap();
    let namespace = v.store.namespace_store().unwrap();
    let commits = namespace.metrics().commits;
    f.commit().await.unwrap();
    assert_eq!(
        namespace.metrics().commits - commits,
        1,
        "inode/index publication and retired-page deletion share one root CAS"
    );
    assert!(server.state.metadata_puts.load(Ordering::SeqCst) - puts < 14);
    let pages = v.index_page_names(&f.base).unwrap();
    assert!(old_pages.iter().filter(|p| pages.contains(p)).count() > old_pages.len() - 10);
    drop(f);
    let report = v.collect_garbage(GcOptions::default()).await.unwrap();
    assert_eq!(report.live_inodes, 2);
    assert_eq!(report.unreferenced_objects, 0);
    let mut read = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(read.read(2000 * 128 + 3, 7).await.unwrap(), b"changed");
}
#[tokio::test]
async fn indexed_history_keeps_disjoint_merge_overlap_and_sparse_resize_rules() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    let mut a = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    let mut b = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    a.write(0, b"first!").await.unwrap();
    b.write(128 * 3000, b"other!").await.unwrap();
    b.commit().await.unwrap();
    a.commit().await.unwrap();
    let mut loser = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    let mut winner = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    loser.write(0, b"loser!").await.unwrap();
    winner.write(0, b"winner").await.unwrap();
    winner.commit().await.unwrap();
    assert!(matches!(loser.commit().await, Err(Error::Conflict)));
    drop(loser);
    drop(winner);
    drop(a);
    drop(b);
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    f.resize(128).unwrap();
    f.resize(1 << 34).unwrap();
    f.commit().await.unwrap();
    assert_eq!(f.read(0, 6).await.unwrap(), b"winner");
    assert_eq!(f.read(128, 64).await.unwrap(), vec![0; 64]);
    assert_eq!(f.allocated_size(), 128);
    f.resize(4).unwrap();
    f.commit().await.unwrap();
    assert_eq!(f.read(0, 8).await.unwrap(), b"winn");
}
#[tokio::test]
async fn mount_budgets_preserve_dirty_data_release_spool_and_fail_before_publication() {
    let server = Server::new();
    let (v, mut a) = server.file_with_single_record_packs(128 * 1024).await;
    v.resources
        .configure(Limits {
            memory_bytes: 4 * 1024 * 1024,
            spool_bytes: 4096,
        })
        .unwrap();
    a.write(0, b"accepted").await.unwrap();
    assert!(matches!(
        a.write(8192, b"rejected").await,
        Err(Error::NoSpace)
    ));
    assert_eq!(a.size, 8);
    assert_eq!(a.read(0, 8).await.unwrap(), b"accepted");
    a.commit().await.unwrap();
    let other = v
        .create_inode([5; 16], inode::FILE, Default::default())
        .await
        .unwrap();
    let mut other = v.file(other, &server.cache).unwrap();
    assert!(matches!(
        other.write(0, b"blocked").await,
        Err(Error::NoSpace)
    ));
    assert_eq!(other.size, 0);
    drop(other);
    assert_eq!(v.resources.usage().1, 4096);
    a.resize(0).unwrap();
    a.commit().await.unwrap();
    assert_eq!(v.resources.usage().1, 0);
    v.resources
        .configure(Limits {
            memory_bytes: 4 * 1024 * 1024,
            spool_bytes: 512 * 1024,
        })
        .unwrap();
    a.write(0, &vec![5; 200_000]).await.unwrap();
    a.commit().await.unwrap();
    assert_eq!(v.resources.usage().1, 200_704);
    assert_eq!(a.read(0, 6).await.unwrap(), vec![5; 6]);
    drop(a);
    assert_eq!(v.resources.usage().1, 0);
    let guard = v.resources.memory(2 * 1024 * 1024).unwrap();
    assert!(matches!(
        v.resources.memory(2 * 1024 * 1024),
        Err(Error::NoMemory)
    ));
    let progress = v.resources.work_memory(1024 * 1024).unwrap();
    drop(progress);
    drop(guard);
}
#[tokio::test]
async fn directory_batches_are_bounded() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let directory = crate::format::directory::Directory {
        entries: (0..4100)
            .map(|i| Entry {
                name: format!("item-{i:05}"),
                id: [4; 16],
                kind: inode::FILE,
            })
            .collect(),
    };
    v.replace_directory(v.root, &directory).await.unwrap();
    let before = server.state.payload_gets.load(Ordering::SeqCst);
    let batch = v
        .directory_after(v.root, Some("item-03000"), 64)
        .await
        .unwrap();
    assert_eq!(batch.len(), 64);
    assert_eq!(batch[0].name, "item-03001");
    assert!(server.state.payload_gets.load(Ordering::SeqCst) - before < 9);
}

#[tokio::test]
async fn shared_request_budget_leaves_control_capacity_and_releases_failed_put_permits() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    let c = Connection::test_client(&server.endpoint)
        .with_request_limit(2)
        .unwrap();
    let started = server.state.started.load(Ordering::SeqCst);
    *server.state.block.lock().unwrap() = true;
    let first = c.clone();
    let one = tokio::spawn(async move {
        first
            .put_data("unit/pipeline-one", vec![1; 1024], None)
            .await
    });
    wait_for(|| server.state.started.load(Ordering::SeqCst) > started).await;
    let second = c.clone();
    let two = tokio::spawn(async move {
        second
            .put_data("unit/pipeline-two", vec![2; 1024], None)
            .await
    });
    tokio::time::timeout(
        Duration::from_secs(2),
        c.head_etag(&v.physical_name(&v.inode_name(&[4; 16]).unwrap()).await),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(server.state.started.load(Ordering::SeqCst), started + 1);
    server.release();
    one.await.unwrap().unwrap();
    two.await.unwrap().unwrap();
    server.state.deny_chunks.store(true, Ordering::SeqCst);
    assert!(
        tokio::time::timeout(
            Duration::from_secs(2),
            c.put_data("unit/denied", vec![3; 1024], None)
        )
        .await
        .unwrap()
        .is_err()
    );
}
#[tokio::test]
async fn indexed_missing_pages_and_failed_inode_publication_preserve_the_previous_tree() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    let loaded = v.load(id).await.unwrap();
    let previous = loaded.etag.clone();
    let InodeContent::Indexed(root) = &loaded.body.content else {
        panic!()
    };
    let key = v
        .file_page_name(&loaded, &root.versions.as_ref().unwrap().child)
        .unwrap();
    // Remove the canonical logical index page, including its bundled form.
    let page = v
        .store
        .get(&key, inode::MAX_INODE_SIZE)
        .await
        .unwrap()
        .unwrap();
    v.store.delete(&key).await.unwrap();
    let v = Arc::new(v.cold_view());
    // A handle opened before the logical deletion can still use its pinned
    // tree. A new handle must diagnose the now-incomplete committed index.
    let mut cold = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(cold.read(0, 3).await.unwrap(), vec![0; 3]);
    assert!(matches!(
        cold.write(0, b"x").await,
        Err(Error::ChunkMissing)
    ));
    assert_eq!(v.inode_etag(id).await.unwrap(), previous);
    v.store.put(&key, page.bytes, None).await.unwrap();
    drop(cold);
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    f.prepare().await.unwrap();
    let mut pages = v.index_page_names(&f.base).unwrap();
    for key in &mut pages {
        *key = v.physical_name(key).await;
    }
    *server.state.inode.lock().unwrap() = v.inode_name(&id).unwrap();
    f.write(0, b"local!").await.unwrap();
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 1));
    assert!(f.commit().await.is_err());
    assert_eq!(v.inode_etag(id).await.unwrap(), previous);
    {
        let objects = server.state.objects.lock().unwrap();
        assert!(pages.iter().all(|key| objects.contains_key(key)));
    }
    server.state.deny_inode.store(false, Ordering::SeqCst);
    f.commit().await.unwrap();
    drop(f);
    let inspected = v.collect_garbage(GcOptions::default()).await.unwrap();
    assert_eq!(inspected.unreferenced_objects, 0); // Failed metadata preparations never entered the logical map.
    let swept = v
        .collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(swept.namespace_versions_deleted > 0);
    let mut f = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(f.read(0, 6).await.unwrap(), b"local!");
}

#[tokio::test]
async fn exhausted_metadata_budget_does_not_change_sparse_layout_before_acceptance() {
    let server = Server::new();
    let (v, mut f) = server.file_with_single_record_packs(128 * 1024).await;
    f.resize(512 * 1024).unwrap();
    f.commit().await.unwrap();
    v.resources
        .configure(Limits {
            memory_bytes: 4 * 1024 * 1024,
            spool_bytes: 1024 * 1024,
        })
        .unwrap();
    let before = f.edits.holes.clone();
    let usage = v.resources.usage().0;
    let full = v.resources.memory(3 * 1024 * 1024 - usage - 512).unwrap();
    assert!(matches!(
        f.write(4096, b"rejected").await,
        Err(Error::NoMemory)
    ));
    assert_eq!(f.edits.holes, before);
    assert!(!f.is_dirty());
    drop(full);
    f.write(4096, b"accepted").await.unwrap();
    f.commit().await.unwrap();
    assert_eq!(f.read(4096, 8).await.unwrap(), b"accepted");
}

#[tokio::test]
async fn indexed_inline_history_never_discloses_the_volume_naming_key() {
    let server = Server::new();
    let (v, f) = server.file_with_single_record_packs(128 * 1024).await;
    let mut body = f.base.body.clone();
    body.generation = 600;
    body.content = InodeContent::Inline(vec![7; 128]);
    body.mutations = (1..=600)
        .map(|generation| Mutation {
            generation,
            size_changed: false,
            attribute_fields: 0,
            ranges: vec![(generation * 2, generation * 2 + 1)],
        })
        .collect();
    let stored = v.publish_file(&f.base, body).await.unwrap();
    let cold = v.load(stored.body.id).await.unwrap();
    let InodeContent::Indexed(root) = &cold.body.content else {
        panic!()
    };
    assert!(
        !cold
            .body
            .encode()
            .unwrap()
            .windows(32)
            .any(|w| w == v.names.key)
    );
    assert!(root.extents.is_none());
    let child = &root.versions.as_ref().unwrap().child;
    let first = v.file_page_name(&cold, child).unwrap();
    let mut different = cold.clone();
    different.key = Arc::new(SecretKey::generate().unwrap());
    assert_ne!(first, v.file_page_name(&different, child).unwrap());
    let mut read = v.file(cold, &server.cache).unwrap();
    assert_eq!(read.read(12, 6).await.unwrap(), vec![7; 6]);
    read.prepare().await.unwrap();
    assert_eq!(read.base.body.mutations.len(), 600);
}

#[tokio::test]
async fn lookup_and_attributes_share_one_root_and_follow_other_clients() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"metadata",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let file = v.create(v.root, "lookup", inode::FILE).await.unwrap();
    let before = server.state.root_gets.load(Ordering::SeqCst);
    let (entry, loaded) = v
        .lookup_with_inode(v.root, "lookup")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.id, file.body.id);
    assert_eq!(loaded.body.id, entry.id);
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 1);
    let other = v.cold_view();
    other
        .update_metadata(
            file.body.id,
            &crate::volume::MetadataUpdate {
                mode: Some(0o640),
                ..Default::default()
            },
            (0, 0),
        )
        .await
        .unwrap();
    let (_, fresh) = v
        .lookup_with_inode(v.root, "lookup")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.body.metadata.mode, 0o640);
    other.unlink(other.root, "lookup").await.unwrap();
    assert!(
        v.lookup_with_inode(v.root, "lookup")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn standalone_attribute_update_uses_one_write_transaction() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"metadata",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let file = v.create(v.root, "metadata", inode::FILE).await.unwrap();
    let before = server.state.root_gets.load(Ordering::SeqCst);
    let updated = v
        .update_metadata(
            file.body.id,
            &crate::volume::MetadataUpdate {
                mode: Some(0o640),
                ..Default::default()
            },
            (0, 0),
        )
        .await
        .unwrap();
    assert_eq!(updated.body.metadata.mode, 0o640);
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 1);
    assert_eq!(
        v.load(file.body.id).await.unwrap().body.metadata.mode,
        0o640
    );
}

#[tokio::test]
async fn packed_inode_attributes_follow_hardlinks_across_directories_and_keep_snapshots() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"packed links",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let left = v
        .create(v.root, "left", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let right = v
        .create(v.root, "right", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let file = v.create(left, "file", inode::FILE).await.unwrap().body.id;
    v.link(file, right, "alias").await.unwrap();
    let old = v.fresh_read_view().await.unwrap();
    v.update_metadata(
        file,
        &crate::volume::MetadataUpdate {
            mode: Some(0o600),
            ..Default::default()
        },
        (0, 0),
    )
    .await
    .unwrap();
    for dir in [left, right] {
        let entries = v.directory_after_with_inodes(dir, None, 32).await.unwrap();
        assert_eq!(entries[0].0.id, file);
        assert_eq!(entries[0].1.as_ref().unwrap().body.metadata.mode, 0o600);
        assert_eq!(entries[0].1.as_ref().unwrap().body.nlink, 2);
    }
    v.unlink(left, "file").await.unwrap();
    assert_eq!(
        v.lookup_with_inode(right, "alias")
            .await
            .unwrap()
            .unwrap()
            .1
            .body
            .nlink,
        1
    );
    assert_eq!(
        old.lookup_with_inode(left, "file")
            .await
            .unwrap()
            .unwrap()
            .1
            .body
            .nlink,
        2
    );
}

#[tokio::test]
async fn clustered_inode_birth_groups_are_stable_across_links_moves_and_clones() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"birth groups",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let left = v
        .create(v.root, "left", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let right = v
        .create(v.root, "right", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let names: Vec<_> = (0..64).map(|i| format!("f{i:03}")).collect();
    v.create_files_batch(left, &names, &[], &server.cache)
        .await
        .unwrap();
    let entries = v.list(left).await.unwrap();
    let group = crate::crypto::naming::birth_group(&v.names, &v.fs_id, &left).unwrap();
    assert!(entries.iter().all(|e| e.id[..8] == group));
    assert!(entries.windows(2).all(|e| e[0].id != e[1].id));
    let id = entries[0].id;
    v.link(id, right, "alias").await.unwrap();
    v.rename(left, "f000", right, "moved", false).await.unwrap();
    assert_eq!(v.lookup(right, "alias").await.unwrap().unwrap().id, id);
    assert_eq!(v.lookup(right, "moved").await.unwrap().unwrap().id, id);
    let clone = v.clone_file(id, right, "clone").await.unwrap();
    assert_eq!(
        &clone.body.id[..8],
        &crate::crypto::naming::birth_group(&v.names, &v.fs_id, &right).unwrap()
    );
}

#[tokio::test]
async fn clustered_small_file_headers_exclude_payload_and_preserve_logical_aad() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"small headers",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    for size in [4096, 32768] {
        let loaded = v
            .create(v.root, &format!("f{size}"), inode::FILE)
            .await
            .unwrap();
        let id = loaded.body.id;
        let mut file = v.file(loaded, &server.cache).unwrap();
        file.write(0, &vec![73; size]).await.unwrap();
        file.commit().await.unwrap();
        assert!(!matches!(file.base.body.content, InodeContent::Inline(_)));
        let cold = Arc::new(v.cold_view());
        let before = server.state.pack_get_bytes.load(Ordering::SeqCst);
        let loaded = cold.load(id).await.unwrap();
        assert_eq!(loaded.body.size().unwrap(), size as u64);
        assert_eq!(server.state.pack_get_bytes.load(Ordering::SeqCst), before);
        let route = cold.inode_name(&id).unwrap();
        let aad = cold.inode_aad_name(&id).unwrap();
        assert_ne!(route, aad);
        let stored = cold
            .store
            .get(&route, inode::MAX_INODE_SIZE)
            .await
            .unwrap()
            .unwrap();
        assert!(stored.bytes.len() <= crate::format::namespace::MAX_INLINE);
        let object = crate::format::inode::InodeObject::decode(&stored.bytes).unwrap();
        assert!(objects::open_shared_inode(&loaded.key, &v.fs_id, &aad, &id, &object).is_ok());
        assert!(objects::open_shared_inode(&loaded.key, &v.fs_id, &route, &id, &object).is_err());
        let mut read = cold.file(loaded, &server.cache).unwrap();
        assert_eq!(read.read(0, size).await.unwrap(), vec![73; size]);
    }
}

#[tokio::test]
async fn bounded_atomic_import_does_not_publish_a_partial_batch() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"batch",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    v.create(v.root, "existing", inode::FILE).await.unwrap();
    let before = v.fresh_read_view().await.unwrap().store.root_etag();
    assert!(matches!(
        v.create_files_batch(
            v.root,
            &["new".into(), "existing".into()],
            b"data",
            &server.cache
        )
        .await,
        Err(Error::Exists)
    ));
    assert!(v.lookup(v.root, "new").await.unwrap().is_none());
    assert!(v.lookup(v.root, "existing").await.unwrap().is_some());
    assert_eq!(v.fresh_read_view().await.unwrap().store.root_etag(), before);
}

#[tokio::test]
#[ignore = "manual index and offline GC timing"]
async fn benchmark_cold_index_and_inventory() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    for i in 0..5 {
        let cold = Arc::new(v.cold_view());
        let mut f = cold
            .file(cold.load(id).await.unwrap(), &server.cache)
            .unwrap();
        let start = std::time::Instant::now();
        let reads = server.state.payload_gets.load(Ordering::SeqCst);
        f.write(128 * (1000 + i * 201) + 7, b"patch").await.unwrap();
        f.commit().await.unwrap();
        eprintln!(
            "point update us={} GETs={} retained={} B",
            start.elapsed().as_micros(),
            server.state.payload_gets.load(Ordering::SeqCst) - reads,
            cold.resources.usage().0
        );
    }
    for i in 0..10000 {
        server.state.objects.lock().unwrap().insert(
            format!("unit/foreign/{i:08}"),
            (vec![0], format!("\"{i}\"")),
        );
    }
    for _ in 0..3 {
        let start = std::time::Instant::now();
        let report = v
            .cold_view()
            .collect_garbage(GcOptions::default())
            .await
            .unwrap();
        assert_eq!(report.ignored_objects, 10000);
        eprintln!(
            "GC us={} objects={}",
            start.elapsed().as_micros(),
            report.listed_objects
        );
    }
}

#[tokio::test]
async fn cold_point_writes_fit_below_one_expanded_index_and_preserve_old_readers() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    let cold = Arc::new(v.cold_view());
    cold.resources
        .configure(crate::volume::resources::Limits {
            memory_bytes: 2 << 20,
            spool_bytes: 4 << 20,
        })
        .unwrap();
    let mut file = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let queue = cold.enable_commit_queue().unwrap();
    let worker = tokio::spawn(queue.clone().run());
    let start = server.state.payload_gets.load(Ordering::SeqCst);
    let offset = 128 * 2048;
    file.write(offset + 2, b"first").await.unwrap();
    file.commit().await.unwrap();
    assert!(server.state.payload_gets.load(Ordering::SeqCst) - start < 15);
    assert!(matches!(file.base.body.content, InodeContent::Indexed(_)));
    let mut pinned = cold.file(file.base.clone(), &server.cache).unwrap();
    file.write(offset, &[66; 128]).await.unwrap();
    file.commit().await.unwrap();
    assert_eq!(pinned.read(offset + 2, 5).await.unwrap(), b"first");
    let mut reopened = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reopened.read(offset, 128).await.unwrap(), [66; 128]);
    assert_eq!(
        reopened.read(128 * 4000, 3).await.unwrap(),
        [(4000 % 251) as u8; 3]
    );
    queue.shutdown().await;
    worker.await.unwrap();
}

#[tokio::test]
async fn offline_scans_need_one_page_not_a_working_copy() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    let v = v.cold_view();
    v.resources
        .configure(crate::volume::resources::Limits {
            memory_bytes: 1 << 20,
            spool_bytes: 1 << 20,
        })
        .unwrap();
    let mut full = v.load(id).await.unwrap();
    assert!(matches!(
        v.hydrate_file(&mut full).await,
        Err(Error::NoMemory)
    ));
    let report = v.collect_garbage(GcOptions::default()).await.unwrap();
    assert_eq!((report.live_inodes, report.unreferenced_objects), (2, 0));
    assert_eq!(report.logical_file_bytes, 5000 * 128);
    assert_eq!(v.fsck(Default::default()).await.unwrap().issues_found(), 0);
}

#[tokio::test]
async fn paged_sparse_append_truncate_and_metadata_do_not_expand_history() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    let before = v.load(id).await.unwrap();
    let mut f = v.file(before.clone(), &server.cache).unwrap();
    let end = before.body.size().unwrap();
    f.write(end + 512, b"end").await.unwrap();
    assert_eq!(f.allocated_size(), end + 3);
    f.commit().await.unwrap();
    f.write(end + 25, b"xy").await.unwrap();
    f.write(end + 26, b"z").await.unwrap();
    assert_eq!(f.stat_allocation().await.unwrap(), end + 5);
    f.write(127, b"cross").await.unwrap();
    f.write(254, b"another").await.unwrap();
    f.commit().await.unwrap();
    let updated = v
        .update_metadata(
            id,
            &MetadataUpdate {
                mode: Some(0o600),
                ..Default::default()
            },
            (0, 0),
        )
        .await
        .unwrap();
    assert_eq!(updated.body.metadata.mode, 0o600);
    assert!(matches!(updated.body.content, InodeContent::Indexed(_)));
    f.resize(end + 513).unwrap();
    f.resize(end + 520).unwrap();
    assert_eq!(f.stat_allocation().await.unwrap(), end + 3);
    f.commit().await.unwrap();
    let mut other = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(other.metadata.mode, 0o600);
    assert_eq!(other.allocated_size(), end + 3);
    assert_eq!(other.read(end + 25, 2).await.unwrap(), b"xz");
    assert_eq!(other.read(127, 5).await.unwrap(), b"cross");
    assert_eq!(other.read(254, 7).await.unwrap(), b"another");
    assert_eq!(
        other.read(end + 510, 10).await.unwrap(),
        b"\0\0e\0\0\0\0\0\0\0"
    );
    let snapshot = v
        .create_snapshot("pinned", Default::default())
        .await
        .unwrap();
    let frozen = Arc::new(v.view(v.store.namespace_store().unwrap().frozen(snapshot.tree)));
    let mut saved = frozen
        .file(frozen.load(id).await.unwrap(), &server.cache)
        .unwrap();
    saved.resize(end).unwrap();
    assert!(saved.commit().await.is_err());
    assert_eq!(v.load(id).await.unwrap().body.size().unwrap(), end + 520);
}

#[tokio::test]
async fn export_paged_losing_view_with_less_memory_than_full_hydration() {
    use std::{fs, os::unix::fs::FileExt};
    let server = Server::new();
    let (v, id) = large(&server).await;
    let cold = Arc::new(v.cold_view());
    cold.resources
        .configure(Limits {
            memory_bytes: 2 << 20,
            spool_bytes: 4 << 20,
        })
        .unwrap();
    let mut losing = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    let end = 150 * 128 + 10;
    losing.resize(end).unwrap();
    losing.resize(1 << 34).unwrap();
    losing.write(128 * 128 - 2, b"local").await.unwrap();
    assert!(matches!(losing.base.body.content, InodeContent::Indexed(_)));
    let cache = server.cache.clone();
    let runtime = tokio::runtime::Handle::current();
    let image = tokio::task::spawn_blocking(move || losing.export_conflict(&runtime, &cache))
        .await
        .unwrap()
        .unwrap();
    let output = server.cache.join("recovered");
    export::recover(&cold.master, &cold.fs_id, &image, &output).unwrap();
    let file = fs::File::open(&output).unwrap();
    assert_eq!(file.metadata().unwrap().len(), 1 << 34);
    let mut actual = vec![0; end as usize + 128];
    file.read_exact_at(&mut actual, 0).unwrap();
    let mut expected: Vec<u8> = (0..end).map(|i| (i / 128) as u8).collect();
    expected[128 * 128 - 2..128 * 128 + 3].copy_from_slice(b"local");
    expected.resize(actual.len(), 0);
    assert_eq!(actual, expected);
    fs::remove_file(output).unwrap();
    fs::remove_file(image).unwrap();
}

#[tokio::test]
async fn pack_index_cold_rewrites_do_not_scan_unrelated_extents() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    let offset = 128 * 2048 + 7;
    for i in 1..=5u8 {
        let cold = Arc::new(v.cold_view());
        let mut f = cold
            .file(cold.load(id).await.unwrap(), &server.cache)
            .unwrap();
        let start = server.state.payload_gets.load(Ordering::SeqCst);
        f.write(offset, &[i; 5]).await.unwrap();
        f.commit().await.unwrap();
        let reads = server.state.payload_gets.load(Ordering::SeqCst) - start;
        eprintln!("cold rewrite {i}: {reads} payload GETs");
        // 5,000 records require at least 40 leaves. Starting at the second
        // commit, the overwritten pack has no other slice in the file.
        assert!(reads < 15, "cold rewrite read {reads} payloads");
        let InodeContent::Indexed(root) = &f.base.body.content else {
            panic!()
        };
        assert_eq!(root.extents.as_ref().unwrap().child.count, 5002);
        assert_eq!(root.packs.as_ref().unwrap().slices, 5002);
    }
    let cold = Arc::new(v.cold_view());
    let mut f = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(f.read(offset, 5).await.unwrap(), [5; 5]);
    assert_eq!(
        f.read(128 * 4096, 3).await.unwrap(),
        [(4096 % 251) as u8; 3]
    );
    let ns = cold.store.namespace_store().unwrap();
    let root = ns.gc_root().await.unwrap().0;
    let history = ns.gc_history(&root, 1000).await.unwrap();
    let index = ns.gc_fold(&root, &history, 1000).await.unwrap();
    let mut refs: Vec<_> = index
        .counts
        .iter()
        .filter_map(|(key, c)| {
            matches!(key, crate::format::gc::Identity::Pack(_)).then_some(c.refs)
        })
        .collect();
    refs.sort_unstable();
    // Four replaced patches, the original pack and the final patch.
    assert_eq!(refs, [0, 0, 0, 0, 1, 1]);
    drop(f);
    cold.collect_garbage(GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut reopened = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reopened.read(offset, 5).await.unwrap(), [5; 5]);
    assert_eq!(
        cold.fsck(Default::default()).await.unwrap().issues_found(),
        0
    );
}

#[tokio::test]
async fn pack_index_upgrades_legacy_roots_and_fails_closed_on_a_missing_page() {
    let server = Server::new();
    let (v, id) = large(&server).await;
    let old = v.load(id).await.unwrap();
    let mut body = old.body.clone();
    let InodeContent::Indexed(root) = &mut body.content else {
        panic!()
    };
    let pack = root.packs.take().unwrap();
    // Simulate a file committed before pack counts were introduced.
    v.publish(&old, &body, Some(&old.etag)).await.unwrap();
    v.store
        .delete(&v.file_page_id(&old, &pack.id).unwrap())
        .await
        .unwrap();
    let cold = Arc::new(v.cold_view());
    let mut f = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(f.read(0, 3).await.unwrap(), [0; 3]);
    f.write(16, b"change").await.unwrap();
    f.commit().await.unwrap();
    let updated = cold.load(id).await.unwrap();
    let InodeContent::Indexed(root) = &updated.body.content else {
        panic!()
    };
    let tree = root.packs.as_ref().unwrap();
    assert_eq!(tree.slices, 5002);
    v.store
        .delete(&v.file_page_id(&updated, &tree.id).unwrap())
        .await
        .unwrap();
    let cold = Arc::new(v.cold_view());
    let mut f = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    f.write(16, b"second").await.unwrap();
    assert!(matches!(f.commit().await, Err(Error::ChunkMissing)));
    assert_eq!(cold.inode_etag(id).await.unwrap(), updated.etag);
    assert!(
        cold.collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .is_err()
    );
}

#[tokio::test]
async fn pack_index_crosses_threshold_edits_multiple_leaves_and_collapses() {
    use crate::format::pack_index::Page;
    let server = Server::new();
    let (v, mut f) = server.file_with_single_record_packs(1024).await;
    let id = f.base.body.id;
    f.write(0, &vec![7; 128 * 1024]).await.unwrap();
    f.commit().await.unwrap();
    let InodeContent::Indexed(small) = v.load(id).await.unwrap().body.content else {
        panic!()
    };
    assert!(small.packs.is_none());
    f.write(128 * 1024, &vec![8; 256 * 1024]).await.unwrap();
    f.commit().await.unwrap();
    let before = v.load(id).await.unwrap();
    let InodeContent::Indexed(root) = &before.body.content else {
        panic!()
    };
    let tree = root.packs.as_ref().unwrap();
    assert_eq!(tree.slices, 384);
    let page = v.pack_page(&before, tree).await.unwrap();
    let Page::Branch(old) = page.as_ref() else {
        panic!()
    };
    assert_eq!(old.len(), 3);

    let cold = Arc::new(v.cold_view());
    let mut f = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    // Keep two fragments of the first pack and insert one new pack.
    f.write(7, b"patch").await.unwrap();
    f.commit().await.unwrap();
    let after = cold.load(id).await.unwrap();
    let InodeContent::Indexed(root) = &after.body.content else {
        panic!()
    };
    let tree = root.packs.as_ref().unwrap();
    assert_eq!(tree.slices, 386);
    let page = cold.pack_page(&after, tree).await.unwrap();
    let Page::Branch(new) = page.as_ref() else {
        panic!()
    };
    assert!(old.iter().any(|c| new.contains(c)));
    let mut expanded = after.clone();
    cold.hydrate_file(&mut expanded).await.unwrap();
    f.resize(8 * 1024).unwrap();
    f.commit().await.unwrap();
    let mut shrunk = cold.load(id).await.unwrap();
    let InodeContent::Indexed(root) = &shrunk.body.content else {
        panic!()
    };
    assert_eq!(root.packs.as_ref().unwrap().height, 0);
    cold.hydrate_file(&mut shrunk).await.unwrap();
    f.resize(0).unwrap();
    f.commit().await.unwrap();
    let InodeContent::Indexed(empty) = cold.load(id).await.unwrap().body.content else {
        panic!()
    };
    assert!(empty.packs.is_none());
    assert!(empty.extents.is_none());
}

#[tokio::test]
async fn pack_index_offline_scan_rejects_valid_ciphertext_with_wrong_lifetime() {
    use crate::format::pack_index::Page;
    let server = Server::new();
    let (v, id) = large(&server).await;
    let loaded = v.load(id).await.unwrap();
    let InodeContent::Indexed(root) = &loaded.body.content else {
        panic!()
    };
    let c = root.packs.as_ref().unwrap();
    let key = v.file_page_id(&loaded, &c.id).unwrap();
    let mut page = v.pack_page(&loaded, c).await.unwrap();
    let Page::Leaf(rows) = Arc::make_mut(&mut page) else {
        panic!()
    };
    rows[0].stamp.owner[0] ^= 1;
    let bytes = objects::seal_chunk(
        &loaded.key,
        &v.fs_id,
        &key,
        &loaded.suite,
        &page.encode().unwrap(),
    )
    .unwrap();
    let old = v
        .store
        .get(&key, inode::MAX_INODE_SIZE)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        v.store.put(&key, bytes, Some(&old.etag)).await.unwrap(),
        PutResult::Applied(_)
    ));
    let cold = v.cold_view();
    let mut updated = cold.load(id).await.unwrap();
    assert!(matches!(
        cold.hydrate_file(&mut updated).await,
        Err(Error::Invalid)
    ));
    assert!(matches!(
        cold.collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await,
        Err(Error::Invalid)
    ));
}
