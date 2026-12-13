use super::*;

async fn volumes(server: &Server) -> (Arc<Volume>, Arc<Volume>) {
    let a = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"metadata cache",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let b = Volume::open(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"metadata cache",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    (a, b)
}
#[tokio::test]
async fn remote_changes_are_bounded_and_cache_hits_do_not_renew_validation_age() {
    let server = Server::new();
    let (a, b) = volumes(&server).await;
    // Start the age now, after both password unlocks.
    a.lookup(a.root, "remote").await.unwrap();
    a.set_metadata_cache_ttl(Duration::from_secs(20)).unwrap();
    b.create(b.root, "remote", FILE).await.unwrap();
    let before = server.state.root_gets.load(Ordering::SeqCst);
    assert!(a.lookup(a.root, "remote").await.unwrap().is_none());
    a.list(a.root).await.unwrap();
    a.load(a.root).await.unwrap();
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst), before);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(a.lookup(a.root, "remote").await.unwrap().is_none()); // a hit, not revalidation
    a.set_metadata_cache_ttl(Duration::from_millis(50)).unwrap();
    assert!(a.lookup(a.root, "remote").await.unwrap().is_some());
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 2);
    a.set_metadata_cache_ttl(Duration::ZERO).unwrap();
    b.unlink(b.root, "remote").await.unwrap();
    assert!(a.lookup(a.root, "remote").await.unwrap().is_none());
}
#[tokio::test]
async fn local_commits_are_visible_immediately_and_stale_reads_do_not_weaken_writes() {
    let server = Server::new();
    let (a, b) = volumes(&server).await;
    a.set_metadata_cache_ttl(Duration::from_secs(20)).unwrap();
    b.set_metadata_cache_ttl(Duration::from_secs(20)).unwrap();
    let qa = a.enable_commit_queue().unwrap();
    let qb = b.enable_commit_queue().unwrap();
    let wa = tokio::spawn(qa.clone().run());
    let wb = tokio::spawn(qb.clone().run());
    b.create(b.root, "remote", FILE).await.unwrap();
    assert!(a.lookup(a.root, "remote").await.unwrap().is_none());
    assert!(matches!(
        a.create(a.root, "remote", FILE).await,
        Err(Error::Exists)
    ));
    // Error validation refreshes the stale reader too.
    assert!(a.lookup(a.root, "remote").await.unwrap().is_some());
    let before = server.state.root_gets.load(Ordering::SeqCst);
    let dir = a.create(a.root, "local", inode::DIRECTORY).await.unwrap();
    a.create(dir.body.id, "child", FILE).await.unwrap();
    a.rename(dir.body.id, "child", a.root, "moved", false)
        .await
        .unwrap();
    assert!(a.lookup(a.root, "moved").await.unwrap().is_some());
    assert!(a.lookup(dir.body.id, "child").await.unwrap().is_none());
    a.unlink(a.root, "moved").await.unwrap();
    a.rmdir(a.root, "local").await.unwrap();
    assert!(a.lookup(a.root, "moved").await.unwrap().is_none());
    assert!(a.lookup(a.root, "local").await.unwrap().is_none());
    // Each new generation needs one pin admission check; cached reads share it.
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 5);
    qa.shutdown().await;
    qb.shutdown().await;
    wa.await.unwrap();
    wb.await.unwrap();
}
#[tokio::test]
async fn expired_cache_does_not_mask_a_failed_refresh_and_parallel_misses_coalesce() {
    let server = Server::new();
    let (a, _b) = volumes(&server).await;
    a.lookup(a.root, "missing").await.unwrap();
    a.set_metadata_cache_ttl(Duration::from_secs(20)).unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    a.set_metadata_cache_ttl(Duration::from_millis(500))
        .unwrap();
    *server.state.deny_get_once.lock().unwrap() = Some("unit/namespace/root".into());
    assert!(a.lookup(a.root, "missing").await.is_err());
    // The failed refresh must not renew the expired entry. All queued readers
    // now share one successful refresh instead of retrying the stale snapshot.
    let before = server.state.root_gets.load(Ordering::SeqCst);
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let a = a.clone();
        jobs.spawn(async move { a.lookup(a.root, "missing").await });
    }
    while let Some(result) = jobs.join_next().await {
        assert!(result.unwrap().unwrap().is_none());
    }
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 1);
}
#[tokio::test]
async fn cached_open_versions_still_merge_disjoint_data_and_reject_overlaps() {
    let server = Server::new();
    let (a, b) = volumes(&server).await;
    let loaded = a.create(a.root, "file", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut seed = a.file(loaded, &server.cache).unwrap();
    seed.write(0, b"abcdefgh").await.unwrap();
    seed.commit().await.unwrap();
    let mut first = a.file(a.load(id).await.unwrap(), &server.cache).unwrap();
    let mut second = b.file(b.load(id).await.unwrap(), &server.cache).unwrap();
    a.set_metadata_cache_ttl(Duration::from_secs(20)).unwrap();
    b.set_metadata_cache_ttl(Duration::from_secs(20)).unwrap();
    let qa = a.enable_commit_queue().unwrap();
    let qb = b.enable_commit_queue().unwrap();
    let wa = tokio::spawn(qa.clone().run());
    let wb = tokio::spawn(qb.clone().run());
    first.write(0, b"AA").await.unwrap();
    second.write(6, b"ZZ").await.unwrap();
    first.commit().await.unwrap();
    second.commit().await.unwrap();
    b.set_metadata_cache_ttl(Duration::ZERO).unwrap();
    let mut result = b.file(b.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(result.read(0, 8).await.unwrap(), b"AAcdefZZ");
    let mut conflict = a
        .file(
            a.fresh_read_view().await.unwrap().load(id).await.unwrap(),
            &server.cache,
        )
        .unwrap();
    result.write(0, b"xx").await.unwrap();
    conflict.write(0, b"yy").await.unwrap();
    result.commit().await.unwrap();
    assert!(matches!(conflict.commit().await, Err(Error::Conflict)));
    assert!(conflict.is_dirty());
    qa.shutdown().await;
    qb.shutdown().await;
    wa.await.unwrap();
    wb.await.unwrap();
}
