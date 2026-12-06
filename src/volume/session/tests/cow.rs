use super::*;
use crate::volume::GcOptions;

async fn volume(server: &Server, suite: u16) -> Arc<Volume> {
    let mut v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"cow test",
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

async fn read(v: &Arc<Volume>, server: &Server, id: [u8; 16], size: usize) -> Vec<u8> {
    v.file(v.load(id).await.unwrap(), &server.cache)
        .unwrap()
        .read(0, size)
        .await
        .unwrap()
}

#[tokio::test]
async fn clones_share_records_without_data_io_and_both_sides_write_independently() {
    for suite in [encryption::XCHACHA20_POLY1305, encryption::AES256_GCM_SIV] {
        let server = Server::new();
        let v = volume(&server, suite).await;
        let loaded = v.create(v.root, "source", FILE).await.unwrap();
        let id = loaded.body.id;
        let mut source = v.file(loaded, &server.cache).unwrap();
        let initial: Vec<_> = (0..300_000).map(|i| (i % 251) as u8).collect();
        source.write(0, &initial).await.unwrap();
        source.commit().await.unwrap();
        v.link(id, v.root, "source-alias").await.unwrap();
        let puts = server.state.pack_puts.load(Ordering::SeqCst);
        let gets = server.state.pack_get_bytes.load(Ordering::SeqCst);
        let cloned = v.clone_file(id, v.root, "clone").await.unwrap();
        let clone_id = cloned.body.id;
        assert_ne!(clone_id, id);
        assert_ne!(cloned.key.0, source.base.key.0);
        assert_eq!(cloned.body.generation, 0);
        assert!(cloned.body.mutations.is_empty());
        assert_eq!(cloned.body.nlink, 1);
        assert_eq!(v.load(id).await.unwrap().body.nlink, 2);
        assert_eq!(pieces(&cloned.body), pieces(&source.base.body));
        assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), puts);
        assert_eq!(server.state.pack_get_bytes.load(Ordering::SeqCst), gets);
        let mut clone = v.file(cloned, &server.cache).unwrap();
        let mut expected_source = initial.clone();
        let mut expected_clone = initial.clone();
        source.write(1000, b"source").await.unwrap();
        clone.write(1000, b"clone!").await.unwrap();
        expected_source[1000..1006].copy_from_slice(b"source");
        expected_clone[1000..1006].copy_from_slice(b"clone!");
        let (a, b) = tokio::join!(source.commit(), clone.commit());
        a.unwrap();
        b.unwrap();
        assert_eq!(read(&v, &server, id, initial.len()).await, expected_source);
        assert_eq!(
            read(&v, &server, clone_id, initial.len()).await,
            expected_clone
        );
        // Shrinking one clone and extending it again must not expose shared old bytes.
        clone.resize(70_000).unwrap();
        clone.commit().await.unwrap();
        clone.resize(300_000).unwrap();
        clone.commit().await.unwrap();
        expected_clone[70_000..].fill(0);
        assert_eq!(
            read(&v, &server, clone_id, initial.len()).await,
            expected_clone
        );
        assert_eq!(read(&v, &server, id, initial.len()).await, expected_source);
        let reopened = Volume::open(
            Connection::test_client(&server.endpoint),
            "unit/".into(),
            b"cow test",
            None,
            WriterPolicy {
                chunk_size: 128 * 1024,
                parallelism: 2,
                ..WriterPolicy::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            read(&reopened, &server, clone_id, initial.len()).await,
            expected_clone
        );
    }
}

#[tokio::test]
async fn inline_empty_sparse_and_clone_of_clone_keep_independent_contents() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    for bytes in [b"".as_slice(), b"inline"] {
        let name = if bytes.is_empty() { "empty" } else { "small" };
        let loaded = v.create(v.root, name, FILE).await.unwrap();
        let id = loaded.body.id;
        let mut source = v.file(loaded, &server.cache).unwrap();
        source.write(0, bytes).await.unwrap();
        source.commit().await.unwrap();
        let cloned = v
            .clone_file(id, v.root, &format!("{name}-copy"))
            .await
            .unwrap();
        assert_eq!(read(&v, &server, cloned.body.id, 100).await, bytes);
        source.write(0, b"changed").await.unwrap();
        source.commit().await.unwrap();
        assert_eq!(read(&v, &server, cloned.body.id, 100).await, bytes);
    }
    let loaded = v.create(v.root, "sparse", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut sparse = v.file(loaded, &server.cache).unwrap();
    sparse.resize(1_000_000_000).unwrap();
    sparse.commit().await.unwrap();
    let cloned = v.clone_file(id, v.root, "sparse-copy").await.unwrap();
    assert!(pieces(&cloned.body).is_empty());
    let cloned = v
        .clone_file(cloned.body.id, v.root, "sparse-copy-2")
        .await
        .unwrap();
    let mut cloned = v.file(cloned, &server.cache).unwrap();
    assert_eq!(cloned.read(999_999_990, 10).await.unwrap(), vec![0; 10]);
    cloned.write(999_999_995, b"tail!").await.unwrap();
    cloned.commit().await.unwrap();
    assert_eq!(sparse.read(999_999_990, 10).await.unwrap(), vec![0; 10]);
}

#[tokio::test]
async fn clone_uses_committed_source_and_gc_keeps_records_until_last_clone_is_unlinked() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let loaded = v.create(v.root, "source", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut source = v.file(loaded, &server.cache).unwrap();
    let initial = vec![7; 180_000];
    source.write(0, &initial).await.unwrap();
    source.commit().await.unwrap();
    let packs: BTreeSet<_> = pieces(&source.base.body)
        .iter()
        .map(|p| v.data_name(&p.object))
        .collect();
    source.write(0, b"pending").await.unwrap();
    let clone = v.clone_file(id, v.root, "clone").await.unwrap();
    assert_eq!(
        read(&v, &server, clone.body.id, initial.len()).await,
        initial
    );
    // Stop all sessions before offline collection, including unpublished uploads.
    source.commit().await.unwrap();
    drop(source);
    drop(clone);
    v.unlink(v.root, "source").await.unwrap();
    v.collect_garbage(GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(
        packs
            .iter()
            .all(|p| server.state.objects.lock().unwrap().contains_key(p))
    );
    let clone_id = v.lookup(v.root, "clone").await.unwrap().unwrap().id;
    assert_eq!(read(&v, &server, clone_id, initial.len()).await, initial);
    v.unlink(v.root, "clone").await.unwrap();
    v.collect_garbage(GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(
        packs
            .iter()
            .all(|p| !server.state.objects.lock().unwrap().contains_key(p))
    );
}

#[tokio::test]
async fn indexed_clones_own_their_pages_and_survive_source_page_retirement_and_gc() {
    let server = Server::new();
    let (v, id) = super::scaling::large(&server).await;
    let mut source = v.load(id).await.unwrap();
    v.hydrate_file(&mut source).await.unwrap();
    let source_pages: BTreeSet<_> = v.index_page_names(&source).unwrap().into_iter().collect();
    let puts = server.state.pack_puts.load(Ordering::SeqCst);
    let gets = server.state.pack_get_bytes.load(Ordering::SeqCst);
    let cloned = v.clone_file(id, v.root, "clone").await.unwrap();
    let clone_id = cloned.body.id;
    let clone_pages: BTreeSet<_> = v.index_page_names(&cloned).unwrap().into_iter().collect();
    assert!(!clone_pages.is_empty());
    assert!(source_pages.is_disjoint(&clone_pages));
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), puts);
    assert_eq!(server.state.pack_get_bytes.load(Ordering::SeqCst), gets);
    let mut source = v.file(source, &server.cache).unwrap();
    source.write(128 * 2500, b"source").await.unwrap();
    source.commit().await.unwrap();
    drop(source);
    v.unlink(v.root, "large").await.unwrap();
    drop(cloned);
    v.collect_garbage(GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let expected: Vec<_> = (0..5000).flat_map(|i| vec![(i % 251) as u8; 128]).collect();
    assert_eq!(read(&v, &server, clone_id, expected.len()).await, expected);
    let mut clone = v
        .file(v.load(clone_id).await.unwrap(), &server.cache)
        .unwrap();
    clone.write(128 * 2500, b"clone!").await.unwrap();
    clone.commit().await.unwrap();
    drop(clone);
    v.collect_garbage(GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
    let mut expected = expected;
    expected[128 * 2500..128 * 2500 + 6].copy_from_slice(b"clone!");
    assert_eq!(read(&v, &server, clone_id, expected.len()).await, expected);
}

#[tokio::test]
async fn clone_rejects_existing_destinations_and_nonfiles_and_keeps_failed_clones_unpublished() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let source = v.create(v.root, "source", FILE).await.unwrap();
    let alias = v
        .symlink(v.root, "symlink", b"source", Default::default())
        .await
        .unwrap();
    assert!(matches!(
        v.clone_file(source.body.id, v.root, "source").await,
        Err(Error::Exists)
    ));
    assert!(matches!(
        v.clone_file(v.root, v.root, "dir-copy").await,
        Err(Error::IsDirectory)
    ));
    assert!(matches!(
        v.clone_file(alias.body.id, v.root, "link-copy").await,
        Err(Error::Unsupported)
    ));
    assert!(
        v.clone_file(source.body.id, v.root, "../bad")
            .await
            .is_err()
    );
    *server.state.deny_put_once.lock().unwrap() = Some((v.inode_name(&v.root).unwrap(), 1));
    assert!(
        v.clone_file(source.body.id, v.root, "failed")
            .await
            .is_err()
    );
    assert!(v.lookup(v.root, "failed").await.unwrap().is_none());
    assert_eq!(v.load(source.body.id).await.unwrap().body.nlink, 1);
    let report = v
        .collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(report.deleted_objects + report.namespace_versions_deleted > 0);
    assert!(v.lookup(v.root, "source").await.unwrap().is_some());
}

#[tokio::test]
async fn concurrent_clones_publish_only_one_destination() {
    let server = Server::new();
    let v = volume(&server, 1).await;
    let source = v.create(v.root, "source", FILE).await.unwrap();
    let id = source.body.id;
    let (a, b) = tokio::join!(
        v.clone_file(id, v.root, "copy"),
        v.clone_file(id, v.root, "copy")
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    let winner = a.or(b).unwrap();
    assert_eq!(
        v.lookup(v.root, "copy").await.unwrap().unwrap().id,
        winner.body.id
    );
    assert_eq!(v.load(id).await.unwrap().body.nlink, 1);
}
