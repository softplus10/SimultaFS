use super::*;

#[tokio::test]
async fn batch_creation_preserves_contents_generations_and_one_root_publication() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"batched directory edits",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    for existing in [0, 128] {
        let parent = v
            .create(v.root, &format!("parent-{existing}"), inode::DIRECTORY)
            .await
            .unwrap()
            .body
            .id;
        if existing > 0 {
            let names = (0..existing)
                .map(|i| format!("item-{i:04}-a"))
                .collect::<Vec<_>>();
            v.create_files_batch(parent, &names, &[], &server.cache)
                .await
                .unwrap();
        }
        let before = v.load(parent).await.unwrap();
        let names = (0..64)
            .rev()
            .map(|i| format!("item-{i:04}-b"))
            .collect::<Vec<_>>();
        let payload = vec![73; if existing == 0 { 0 } else { 1024 }];
        let roots = server.state.root_puts.load(Ordering::SeqCst);
        v.create_files_batch(parent, &names, &payload, &server.cache)
            .await
            .unwrap();
        assert_eq!(server.state.root_puts.load(Ordering::SeqCst) - roots, 1);
        let after = v.load(parent).await.unwrap();
        assert_eq!(
            after.body.generation,
            before.body.generation + names.len() as u64
        );
        assert_eq!(after.body.nlink, before.body.nlink);
        assert_eq!(after.body.metadata.mode, before.body.metadata.mode);
        let entries = v.list(parent).await.unwrap();
        assert_eq!(entries.len(), existing + names.len());
        let created = entries
            .iter()
            .filter(|e| e.name.ends_with("-b"))
            .collect::<Vec<_>>();
        assert_eq!(created.len(), names.len());
        assert_eq!(
            created.iter().map(|e| e.id).collect::<BTreeSet<_>>().len(),
            names.len()
        );
        let cold = Arc::new(v.cold_view());
        for name in [&names[0], &names[32], &names[63]] {
            let entry = cold.lookup(parent, name).await.unwrap().unwrap();
            let loaded = cold.load(entry.id).await.unwrap();
            assert_eq!(loaded.body.kind, inode::FILE);
            let mut file = cold.file(loaded, &server.cache).unwrap();
            assert_eq!(file.read(0, payload.len() + 1).await.unwrap(), payload);
        }
        assert!(entries.windows(2).all(|w| w[0].name < w[1].name));
    }
}

#[tokio::test]
async fn duplicate_names_abort_the_batch_without_publishing_an_inode_or_entry() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"duplicate batch names",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let before = v.fresh_read_view().await.unwrap().store.root_etag();
    assert!(matches!(
        v.create_files_batch(
            v.root,
            &["duplicate".into(), "duplicate".into()],
            b"data",
            &server.cache
        )
        .await,
        Err(Error::Exists)
    ));
    assert!(v.lookup(v.root, "duplicate").await.unwrap().is_none());
    assert!(v.list(v.root).await.unwrap().is_empty());
    assert_eq!(v.fresh_read_view().await.unwrap().store.root_etag(), before);
}

#[tokio::test]
async fn atomic_import_reserves_all_ready_packs_in_one_log() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"import",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let names: Vec<_> = (0..64).map(|i| format!("file-{i}")).collect();
    v.create_files_batch(v.root, &names, &vec![17; 4096], &server.cache)
        .await
        .unwrap();
    let ns = v.store.namespace_store().unwrap();
    let logs: Vec<_> = server
        .state
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| k.starts_with("unit/namespace/reservations/"))
        .cloned()
        .collect();
    let mut pack_batches = vec![];
    for log in logs {
        let batch = ns.get_reservation(&log).await.unwrap();
        let packs = batch
            .members
            .iter()
            .filter(|m| m.key.starts_with("unit/packs/"))
            .count();
        if packs > 0 {
            pack_batches.push(packs);
        }
    }
    assert_eq!(pack_batches, [64]);
    v.collect_garbage_online(true).await.unwrap();
    let cold = Arc::new(v.cold_view());
    let id = cold.lookup(v.root, &names[63]).await.unwrap().unwrap().id;
    let mut file = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(file.read(0, 4096).await.unwrap(), vec![17; 4096]);
}

#[tokio::test]
async fn atomic_import_streams_when_staging_would_exhaust_record_memory() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"bounded import",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    // The staging area alone fits the normal memory ceiling by 784 bytes.
    v.resources
        .configure(crate::volume::resources::Limits {
            memory_bytes: 1_400_000,
            ..Default::default()
        })
        .unwrap();
    let names: Vec<_> = (0..16).map(|i| format!("file-{i}")).collect();
    let data = vec![7; 65536];
    v.create_files_batch(v.root, &names, &data, &server.cache)
        .await
        .unwrap();
    let cold = Arc::new(v.cold_view());
    let id = cold.lookup(v.root, &names[15]).await.unwrap().unwrap().id;
    let mut file = cold
        .file(cold.load(id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(file.read(0, data.len()).await.unwrap(), data);
}
