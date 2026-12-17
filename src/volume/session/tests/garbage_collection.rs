use super::*;
use crate::{
    format::directory::{Directory, Entry},
    volume::GcOptions,
};

async fn volume(server: &Server) -> Arc<Volume> {
    Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"gc test",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap()
}
fn sweep() -> GcOptions {
    GcOptions {
        delete: true,
        ..Default::default()
    }
}
fn orphan(server: &Server) -> String {
    let key = format!("unit/packs/{}", "a".repeat(32));
    server
        .state
        .objects
        .lock()
        .unwrap()
        .insert(key.clone(), (vec![9; 7], "\"orphan\"".into()));
    key
}

#[tokio::test]
async fn offline_gc_marks_indexed_pages_hardlinks_sparse_files_and_preserves_foreign_keys() {
    let server = Server::new();
    let v = volume(&server).await;
    let loaded = v.create(v.root, "data", inode::FILE).await.unwrap();
    let id = loaded.body.id;
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, &vec![3; 180_000]).await.unwrap();
    file.write(1_000_000, b"tail").await.unwrap();
    file.commit().await.unwrap();
    let contents = file.base.body.clone();
    drop(file);
    let small = v.create(v.root, "small", inode::FILE).await.unwrap();
    let mut file = v.file(small.clone(), &server.cache).unwrap();
    file.write(0, b"inline").await.unwrap();
    file.commit().await.unwrap();
    drop(file);
    let link = v
        .symlink(v.root, "symbolic", b"missing/target", Default::default())
        .await
        .unwrap();
    let mut entries: Vec<_> = (0..1100)
        .map(|i| Entry {
            name: format!("alias-{i:06}"),
            id,
            kind: inode::FILE,
        })
        .collect();
    entries.push(Entry {
        name: "small".into(),
        id: small.body.id,
        kind: inode::FILE,
    });
    entries.push(Entry {
        name: "symbolic".into(),
        id: link.body.id,
        kind: inode::SYMLINK,
    });
    v.replace_directory(v.root, &Directory { entries })
        .await
        .unwrap();
    let root = v.load(v.root).await.unwrap();
    let pages = v.directory_pages(&root).await.unwrap().1;
    assert!(!pages.is_empty());
    let unused = orphan(&server);
    let mut dead = v
        .file(
            v.create(v.root, "dead", inode::FILE).await.unwrap(),
            &server.cache,
        )
        .unwrap();
    dead.write(0, &vec![4; 140_000]).await.unwrap();
    dead.commit().await.unwrap();
    let mut garbage = chunk_names(&v, &dead.base.body);
    garbage.push(v.inode_name(&dead.base.body.id).unwrap());
    drop(dead);
    v.unlink(v.root, "dead").await.unwrap();
    let pages = v
        .directory_pages(&v.load(v.root).await.unwrap())
        .await
        .unwrap()
        .1;
    let mut original_pages = Vec::new();
    for key in &pages {
        original_pages.push(
            v.store
                .get(key, inode::MAX_INODE_SIZE)
                .await
                .unwrap()
                .unwrap()
                .bytes,
        );
    }
    let before = {
        let mut objects = server.state.objects.lock().unwrap();
        objects.insert("unit/notes.txt".into(), (vec![1], "\"foreign\"".into()));
        objects.insert(
            format!("other/{}", "b".repeat(64)),
            (vec![2], "\"outside\"".into()),
        );
        objects.clone()
    };
    server.state.list_page_size.store(2, Ordering::SeqCst);
    let deletes = server.state.delete_started.load(Ordering::SeqCst);
    let report = v.collect_garbage(GcOptions::default()).await.unwrap();
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), deletes);
    assert!(
        fixture::without_reader_registration(server.state.objects.lock().unwrap().clone())
            == fixture::without_reader_registration(before),
        "GC reporting must leave every content object unchanged"
    );
    assert_eq!(report.live_inodes, 4);
    assert_eq!(report.logical_file_bytes, 1_000_010);
    assert_eq!(report.ignored_objects, 1);
    assert_eq!(report.unreferenced_objects, garbage.len() + 1);
    assert!(server.state.list_requests.load(Ordering::SeqCst) > 2);
    let report = v.collect_garbage(sweep()).await.unwrap();
    assert_eq!(report.deleted_objects, garbage.len() + 1);
    {
        let objects = server.state.objects.lock().unwrap();
        for key in garbage.iter().chain([&unused]) {
            assert!(!objects.contains_key(key));
        }
        for key in chunk_names(&v, &contents).iter() {
            assert!(objects.contains_key(key));
        }
        assert!(objects.contains_key("unit/notes.txt"));
        assert!(objects.contains_key(&format!("other/{}", "b".repeat(64))));
    }
    for (key, expected) in pages.iter().zip(&original_pages) {
        assert_eq!(
            &v.store
                .get(key, inode::MAX_INODE_SIZE)
                .await
                .unwrap()
                .unwrap()
                .bytes,
            expected
        );
    }
    assert_eq!(v.collect_garbage(sweep()).await.unwrap().deleted_objects, 0);
    let mut read = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(read.read(999_999, 5).await.unwrap(), b"\0tail");
}

#[tokio::test]
async fn offline_gc_aborts_before_deletion_on_inventory_limit_missing_references_and_bad_metadata()
{
    let server = Server::new();
    let v = volume(&server).await;
    let unused = orphan(&server);
    assert!(
        v.collect_garbage(GcOptions {
            delete: true,
            max_objects: 1
        })
        .await
        .is_err()
    );
    let loaded = v.create(v.root, "data", inode::FILE).await.unwrap();
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, &vec![1; 140_000]).await.unwrap();
    file.commit().await.unwrap();
    let chunk = chunk_names(&v, &file.base.body).remove(0);
    let original = server.state.objects.lock().unwrap().remove(&chunk).unwrap();
    assert!(v.collect_garbage(sweep()).await.is_err());
    server
        .state
        .objects
        .lock()
        .unwrap()
        .insert(chunk.clone(), (vec![0], original.1.clone()));
    assert!(v.collect_garbage(sweep()).await.is_err());
    server.state.objects.lock().unwrap().insert(chunk, original);
    // Publish malformed canonical metadata; corrupting only an external
    // duplicate no longer makes a healthy inline revision unreadable.
    let root_key = v.inode_name(&v.root).unwrap();
    let original = v
        .store
        .get(&root_key, inode::MAX_INODE_SIZE)
        .await
        .unwrap()
        .unwrap();
    let mut bad = original.bytes.clone();
    bad[0] ^= 1;
    let PutResult::Applied(etag) = v
        .store
        .put(&root_key, bad, Some(&original.etag))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(v.collect_garbage(sweep()).await.is_err());
    v.store
        .put(&root_key, original.bytes, Some(&etag))
        .await
        .unwrap();
    *server.state.deny_get_once.lock().unwrap() = Some(format!("{}namespace/root", v.prefix));
    assert!(v.collect_garbage(sweep()).await.is_err());
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), 0);
    assert!(server.state.objects.lock().unwrap().contains_key(&unused));
}

#[tokio::test]
async fn offline_gc_rechecks_inventory_and_checks_candidate_etags_before_deletion() {
    let server = Server::new();
    let v = volume(&server).await;
    let unused = orphan(&server);
    *server.state.change_on_list.lock().unwrap() = Some((2, unused.clone()));
    assert!(matches!(
        v.collect_garbage(sweep()).await,
        Err(Error::Conflict)
    ));
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), 0);
    assert!(v.store.delete_checked(&unused, "\"orphan\"").await.is_err());
    assert!(server.state.objects.lock().unwrap().contains_key(&unused));
    v.store
        .delete_checked(&unused, "\"concurrent-change\"")
        .await
        .unwrap();
    v.store.delete(&unused).await.unwrap();
}

#[tokio::test]
async fn offline_gc_delete_error_is_visible_and_rerunning_sweep_is_safe() {
    let server = Server::new();
    let v = volume(&server).await;
    let unused = orphan(&server);
    server.state.deny_delete.store(true, Ordering::SeqCst);
    assert!(v.collect_garbage(sweep()).await.is_err());
    assert!(server.state.objects.lock().unwrap().contains_key(&unused));
    server.state.deny_delete.store(false, Ordering::SeqCst);
    assert_eq!(v.collect_garbage(sweep()).await.unwrap().deleted_objects, 1);
    assert_eq!(v.collect_garbage(sweep()).await.unwrap().deleted_objects, 0);
}

#[tokio::test]
async fn inventory_rejects_malformed_pagination_scope_and_sizes() {
    let server = Server::new();
    let connection = Connection::test_client(&server.endpoint);
    for contents in [
        "<IsTruncated>true</IsTruncated>",
        "<IsTruncated>true</IsTruncated><NextContinuationToken>0</NextContinuationToken>",
        "<IsTruncated>false</IsTruncated><Contents><Key>outside/key</Key><ETag>x</ETag><Size>1</Size></Contents>",
        "<IsTruncated>false</IsTruncated><Contents><Key>unit/key</Key><ETag>x</ETag><Size>-1</Size></Contents>",
        "<IsTruncated>false</IsTruncated><Contents><Key>unit/key</Key><Size>1</Size></Contents>",
    ] {
        *server.state.list_override.lock().unwrap() =
            Some(format!("<ListBucketResult>{contents}</ListBucketResult>"));
        assert!(connection.list_page("unit/", Some("0")).await.is_err());
    }
}

#[tokio::test]
async fn gc_preserves_partial_objects_through_index_promotion_and_deletes_last_reference() {
    let server = Server::new();
    let v = volume(&server).await;
    let loaded = v.create(v.root, "slices", inode::FILE).await.unwrap();
    let id = loaded.body.id;
    let mut file = v.file(loaded, &server.cache).unwrap();
    let mut expected = vec![6; 128 * 1024];
    file.write(0, &expected).await.unwrap();
    file.commit().await.unwrap();
    let original = chunk_names(&v, &file.base.body).remove(0);
    // 600 separated one-byte patches create over 1,024 logical extents.
    for i in 0..600 {
        file.write((i * 2) as u64, &[i as u8]).await.unwrap();
        expected[i * 2] = i as u8;
    }
    file.commit().await.unwrap();
    assert!(matches!(
        v.load(id).await.unwrap().body.content,
        InodeContent::Indexed(_)
    ));
    let loaded = v.load(id).await.unwrap();
    let mut reader = v.file(loaded, &server.cache).unwrap();
    assert_eq!(reader.read(0, expected.len()).await.unwrap(), expected);
    drop(reader);
    drop(file); // all handles are closed during exclusive offline maintenance
    assert_eq!(
        v.collect_garbage(sweep())
            .await
            .unwrap()
            .unreferenced_objects,
        0
    );
    assert!(server.state.objects.lock().unwrap().contains_key(&original));
    let mut file = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    file.write(0, &vec![9; 128 * 1024]).await.unwrap();
    file.commit().await.unwrap();
    assert!(server.state.objects.lock().unwrap().contains_key(&original));
    drop(file);
    // A collapsing COW tree can leave unpublished intermediate pages. Offline
    // GC may sweep those, but must keep every currently referenced object.
    v.collect_garbage(sweep()).await.unwrap();
    assert!(!server.state.objects.lock().unwrap().contains_key(&original));
    assert_eq!(v.collect_garbage(sweep()).await.unwrap().deleted_objects, 0);
    let mut reader = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(
        reader.read(0, 128 * 1024).await.unwrap(),
        vec![9; 128 * 1024]
    );
}

#[tokio::test]
async fn volume_gc_keeps_shared_packs_until_the_last_inode_reference_is_removed() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"shared GC",
        WriterPolicy {
            chunk_size: 1024 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let mut a = v
        .file(v.create(v.root, "a", FILE).await.unwrap(), &server.cache)
        .unwrap();
    let mut b = v
        .file(v.create(v.root, "b", FILE).await.unwrap(), &server.cache)
        .unwrap();
    a.write(0, &vec![1; 96 * 1024]).await.unwrap();
    b.write(0, &vec![2; 96 * 1024]).await.unwrap();
    let (x, y) = tokio::join!(a.commit(), b.commit());
    x.unwrap();
    y.unwrap();
    // Construct an old two-inode pack explicitly. New writers isolate inodes,
    // but GC must continue preserving legacy multi-record shared objects.
    let id = v
        .store
        .namespace_store()
        .unwrap()
        .new_pack_id(false)
        .unwrap();
    let name = v.data_name(&id);
    let lifetime = pieces(&a.base.body)[0].lifetime.clone();
    let mut encoded = Vec::new();
    let mut records = Vec::new();
    for (file, value) in [(&a, 1u8), (&b, 2u8)] {
        let mut piece = pieces(&file.base.body)[0].clone();
        piece.lifetime = lifetime.clone();
        piece.object = id;
        piece.record_offset = encoded.len() as u32;
        let context = crate::format::data_chunk::RecordContext {
            filesystem_id: &v.fs_id,
            data_id: &piece.data.id,
            object_key: &name,
            offset: piece.record_offset,
        };
        encoded.extend(
            objects::seal_record(
                &SecretKey::from_bytes(piece.data.key),
                &context,
                &file.base.suite,
                &vec![value; 96 * 1024],
            )
            .unwrap(),
        );
        records.push(piece);
    }
    assert!(matches!(
        v.store.put_data(&name, encoded, None).await.unwrap(),
        PutResult::Applied(_)
    ));
    for (file, piece) in [&mut a, &mut b].into_iter().zip(records) {
        let mut body = file.base.body.clone();
        let inode::InodeContent::Chunks(chunks) = &mut body.content else {
            panic!("chunked fixture")
        };
        chunks.extents = vec![piece];
        body.generation += 1;
        let loaded = v.publish_file(&file.base, body).await.unwrap();
        *file = v.file(loaded, &server.cache).unwrap();
    }
    a.resize(0).unwrap();
    a.commit().await.unwrap();
    let bid = b.base.body.id;
    drop(a);
    drop(b);
    v.collect_garbage(sweep()).await.unwrap();
    assert!(server.state.objects.lock().unwrap().contains_key(&name));
    let mut reader = v.file(v.load(bid).await.unwrap(), &server.cache).unwrap();
    assert_eq!(reader.read(0, 96 * 1024).await.unwrap(), vec![2; 96 * 1024]);
    drop(reader);
    let mut b = v.file(v.load(bid).await.unwrap(), &server.cache).unwrap();
    b.resize(0).unwrap();
    b.commit().await.unwrap();
    drop(b);
    v.collect_garbage(sweep()).await.unwrap();
    assert!(!server.state.objects.lock().unwrap().contains_key(&name));
}

#[tokio::test]
async fn volume_totals_cross_sixteen_eib_without_allocating_payloads() {
    let server = Server::new();
    let v = volume(&server).await;
    // Publish sparse descriptors directly so the host's spool filesystem
    // does not need to support EiB-sized files.
    for i in 0..16 {
        let loaded = v
            .create(v.root, &format!("hole-{i}"), inode::FILE)
            .await
            .unwrap();
        let mut body = loaded.body.clone();
        body.generation += 1;
        body.content = InodeContent::Chunks(ChunkedContent {
            size: 1 << 60,
            extents: vec![],
        });
        v.publish_file(&loaded, body).await.unwrap();
    }
    let report = v
        .cold_view()
        .collect_garbage(GcOptions::default())
        .await
        .unwrap();
    assert_eq!(report.logical_file_bytes, 1u128 << 64);
    assert_eq!(report.live_inodes, 17);
    let loaded = v.create(v.root, "extra", inode::FILE).await.unwrap();
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, b"x").await.unwrap();
    file.commit().await.unwrap();
    drop(file);
    orphan(&server);
    let swept = v.cold_view().collect_garbage(sweep()).await.unwrap();
    assert_eq!(swept.logical_file_bytes, (1u128 << 64) + 1);
    assert_eq!(swept.deleted_objects, 1);
    assert_eq!(
        v.cold_view()
            .fsck(Default::default())
            .await
            .unwrap()
            .issues_found(),
        0
    );
    assert_eq!(
        v.cold_view()
            .scrub(Default::default())
            .await
            .unwrap()
            .checked_bytes,
        0
    );
}
