use super::*;
use crate::format::{data_chunk::RecordContext, inode::DataContext};

async fn volume(server: &Server, suite: u16) -> Arc<Volume> {
    let mut v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"record keys",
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

fn decrypt_with(
    v: &Volume,
    server: &Server,
    p: &Piece,
    known: &DataContext,
    suite: &crate::format::header::Algorithm,
) -> crate::crypto::Result<zeroize::Zeroizing<Vec<u8>>> {
    let name = v.data_name(&p.object);
    let encoded_len = p.chunk_len as usize + encryption::nonce_size(suite)? + encryption::TAG_SIZE;
    let objects = server.state.objects.lock().unwrap();
    let bytes = &objects[&name].0[p.record_offset as usize..p.record_offset as usize + encoded_len];
    // Give the adversary the real target descriptor too; rejection must come
    // from not knowing the new record key, rather than from guessing its ID.
    objects::open_record(
        &SecretKey::from_bytes(known.key),
        &RecordContext {
            filesystem_id: &v.fs_id,
            data_id: &p.data.id,
            object_key: &name,
            offset: p.record_offset,
        },
        suite,
        p.chunk_len,
        bytes,
    )
}

#[tokio::test]
async fn old_clone_capabilities_cannot_decrypt_future_source_records_for_both_suites() {
    for suite in [encryption::XCHACHA20_POLY1305, encryption::AES256_GCM_SIV] {
        let server = Server::new();
        let v = volume(&server, suite).await;
        let loaded = v.create(v.root, "source", FILE).await.unwrap();
        let id = loaded.body.id;
        let mut source = v.file(loaded, &server.cache).unwrap();
        source.write(0, &vec![1; 256 * 1024]).await.unwrap();
        source.commit().await.unwrap();
        let copy = v.clone_file(id, v.root, "copy").await.unwrap();
        let granted = pieces(&copy.body);
        assert_eq!(granted, pieces(&source.base.body));
        assert_ne!(granted[0].data.key, granted[1].data.key);
        source.write(4096, &vec![2; 4096]).await.unwrap();
        source.commit().await.unwrap();
        let new: Vec<_> = pieces(&source.base.body)
            .into_iter()
            .filter(|p| {
                !granted
                    .iter()
                    .any(|q| p.object == q.object && p.record_offset == q.record_offset)
            })
            .collect();
        assert!(!new.is_empty());
        for p in &new {
            assert!(decrypt_with(&v, &server, p, &p.data, &source.base.suite).is_ok());
            for q in &granted {
                assert_ne!(p.data.key, q.data.key);
                assert!(decrypt_with(&v, &server, p, &q.data, &source.base.suite).is_err());
            }
        }
        let name = v.inode_name(&id).unwrap();
        let encoded = v
            .store
            .get(&name, crate::format::inode::MAX_INODE_SIZE)
            .await
            .unwrap()
            .unwrap()
            .bytes;
        let object = crate::format::inode::InodeObject::decode(&encoded).unwrap();
        assert!(
            objects::open_shared_inode(
                &copy.key,
                &v.fs_id,
                &v.inode_aad_name(&id).unwrap(),
                &id,
                &object
            )
            .is_err()
        );
        let mut reader = v.file(copy, &server.cache).unwrap();
        assert_eq!(
            reader.read(0, 256 * 1024).await.unwrap(),
            vec![1; 256 * 1024]
        );
    }
}

#[tokio::test]
async fn share_copy_merges_visible_slices_and_contains_no_historical_source_capabilities() {
    for suite in [encryption::XCHACHA20_POLY1305, encryption::AES256_GCM_SIV] {
        let server = Server::new();
        let v = volume(&server, suite).await;
        let loaded = v.create(v.root, "source", FILE).await.unwrap();
        let id = loaded.body.id;
        let mut source = v.file(loaded, &server.cache).unwrap();
        let mut bytes = vec![7; 128 * 1024];
        bytes[4096..8192].fill(99); // Previous data deliberately hidden by overwrite.
        source.write(0, &bytes).await.unwrap();
        source.commit().await.unwrap();
        let old = pieces(&source.base.body).remove(0);
        source.write(4096, &vec![3; 4096]).await.unwrap();
        source.commit().await.unwrap();
        bytes[4096..8192].fill(3);
        let before = v.load(id).await.unwrap();
        assert!(pieces(&before.body).iter().any(|p| p.chunk_offset != 0));
        let gets = server.state.pack_get_bytes.load(Ordering::SeqCst);
        let puts = server.state.pack_puts.load(Ordering::SeqCst);
        let copy = v
            .clone_file_for_share(id, v.root, "share", &server.cache)
            .await
            .unwrap();
        assert_eq!(v.load(id).await.unwrap().etag, before.etag);
        assert!(server.state.pack_get_bytes.load(Ordering::SeqCst) > gets);
        assert!(server.state.pack_puts.load(Ordering::SeqCst) > puts);
        assert_eq!(copy.body.generation, 0);
        assert!(copy.body.mutations.is_empty());
        let granted = pieces(&copy.body);
        assert_eq!(granted.len(), 1);
        assert_eq!(granted[0].len, granted[0].chunk_len);
        assert_eq!(granted[0].chunk_offset, 0);
        assert_ne!(granted[0].data.key, old.data.key);
        assert!(decrypt_with(&v, &server, &old, &granted[0].data, &before.suite).is_err());
        let plain = decrypt_with(&v, &server, &granted[0], &granted[0].data, &copy.suite).unwrap();
        assert_eq!(plain.as_slice(), bytes);
        assert!(!plain.contains(&99));
        let mut reader = v.file(copy, &server.cache).unwrap();
        assert_eq!(reader.read(0, bytes.len()).await.unwrap(), bytes);
    }
}

#[tokio::test]
async fn share_copy_preserves_sparse_holes_inline_and_empty_files() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    for (name, bytes) in [("empty", b"".as_slice()), ("inline", b"inline".as_slice())] {
        let loaded = v.create(v.root, name, FILE).await.unwrap();
        let id = loaded.body.id;
        let mut f = v.file(loaded, &server.cache).unwrap();
        f.write(0, bytes).await.unwrap();
        f.commit().await.unwrap();
        let copy = v
            .clone_file_for_share(id, v.root, &format!("{name}-share"), &server.cache)
            .await
            .unwrap();
        let mut f = v.file(copy, &server.cache).unwrap();
        assert_eq!(f.read(0, 100).await.unwrap(), bytes);
    }
    let loaded = v.create(v.root, "sparse", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut f = v.file(loaded, &server.cache).unwrap();
    f.resize(1 << 40).unwrap();
    f.write((1 << 40) - 4, b"tail").await.unwrap();
    f.commit().await.unwrap();
    let old = pieces(&f.base.body).remove(0);
    let copy = v
        .clone_file_for_share(id, v.root, "sparse-share", &server.cache)
        .await
        .unwrap();
    let refs = pieces(&copy.body);
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].len, 4);
    assert_eq!(refs[0].chunk_len, 4);
    assert_ne!(refs[0].data.key, old.data.key);
    let mut f = v.file(copy, &server.cache).unwrap();
    assert_eq!(f.size, 1 << 40);
    assert_eq!(f.read((1 << 40) - 8, 8).await.unwrap(), b"\0\0\0\0tail");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn share_copy_rejects_source_changes_and_never_publishes_partial_results() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let loaded = v.create(v.root, "source", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut f = v.file(loaded, &server.cache).unwrap();
    f.write(0, &vec![7; 128 * 1024]).await.unwrap();
    f.commit().await.unwrap();
    let started = server.state.started.load(Ordering::SeqCst);
    *server.state.block.lock().unwrap() = true;
    let worker = v.clone();
    let cache = server.cache.clone();
    let copy = tokio::spawn(async move {
        worker
            .clone_file_for_share(id, worker.root, "share", &cache)
            .await
    });
    wait_for(|| server.state.started.load(Ordering::SeqCst) > started).await;
    let loaded = v.load(id).await.unwrap();
    let mut body = loaded.body.clone();
    body.generation += 1;
    v.publish(&loaded, &body, Some(&loaded.etag)).await.unwrap();
    server.release();
    assert!(matches!(copy.await.unwrap(), Err(Error::Conflict)));
    assert!(v.lookup(v.root, "share").await.unwrap().is_none());
    drop(f);
    let report = v
        .collect_garbage(crate::volume::GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(report.deleted_objects > 0);
}

#[tokio::test]
async fn multi_chunk_share_copy_batches_inode_publications_and_preserves_bytes() {
    let server = Server::new();
    let mut v = volume(&server, 1).await;
    Arc::get_mut(&mut v).unwrap().writer.pack_size = 4 * v.writer.chunk_size;
    let loaded = v.create(v.root, "source", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut source = v.file(loaded, &server.cache).unwrap();
    let bytes: Vec<_> = (0..10 * v.writer.chunk_size)
        .map(|i| (i % 251) as u8)
        .collect();
    source.write(0, &bytes).await.unwrap();
    source.commit().await.unwrap();
    let etag = source.base.etag.clone();
    let before = server.state.root_puts.load(Ordering::SeqCst);
    let generation = v
        .store
        .namespace_store()
        .unwrap()
        .gc_root()
        .await
        .unwrap()
        .0
        .generation;
    let copy = v
        .clone_file_for_share(id, v.root, "share", &server.cache)
        .await
        .unwrap();
    // Intermediate generations are staged locally; one root CAS publishes
    // final child/parent headers without individual revision PUTs.
    assert_eq!(server.state.root_puts.load(Ordering::SeqCst) - before, 2); // reader fence + content CAS
    assert_eq!(
        v.store
            .namespace_store()
            .unwrap()
            .gc_root()
            .await
            .unwrap()
            .0
            .generation,
        generation + 1
    );
    assert_eq!(copy.body.generation, 0);
    assert!(copy.body.mutations.is_empty());
    assert_eq!(v.load(id).await.unwrap().etag, etag);
    assert_eq!(
        v.lookup(v.root, "share").await.unwrap().unwrap().id,
        copy.body.id
    );
    let mut reader = v.file(copy, &server.cache).unwrap();
    assert_eq!(reader.read(0, bytes.len()).await.unwrap(), bytes);
}
