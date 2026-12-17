use super::*;

#[tokio::test]
async fn namespace_links_rename_replacement_symlink_and_deleted_directory() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let a = v
        .create(v.root, "a", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let b = v
        .create(v.root, "b", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let file = v.create(a, "file", inode::FILE).await.unwrap();
    let mut open = v.file(file.clone(), &server.cache).unwrap();
    open.write(0, b"old snapshot").await.unwrap();
    open.commit().await.unwrap();
    v.link(file.body.id, b, "alias").await.unwrap();
    assert_eq!(v.load(file.body.id).await.unwrap().body.nlink, 2);
    v.unlink(a, "file").await.unwrap();
    assert_eq!(v.load(file.body.id).await.unwrap().body.nlink, 1);
    assert_eq!(open.read(0, 12).await.unwrap(), b"old snapshot");
    v.unlink(b, "alias").await.unwrap();
    assert!(matches!(
        v.link(file.body.id, b, "revive").await,
        Err(Error::Missing)
    ));
    open.write(0, b"new").await.unwrap();
    open.commit().await.unwrap();
    assert_eq!(open.base.body.nlink, 0);
    assert!(v.list(b).await.unwrap().is_empty());
    let source = v.create(a, "source", inode::FILE).await.unwrap();
    let target = v.create(b, "target", inode::FILE).await.unwrap();
    assert!(matches!(
        v.rename(a, "source", b, "target", true).await,
        Err(Error::Exists)
    ));
    v.rename(a, "source", b, "target", false).await.unwrap();
    assert!(v.list(a).await.unwrap().is_empty());
    assert_eq!(v.list(b).await.unwrap()[0].id, source.body.id);
    assert_eq!(v.load(target.body.id).await.unwrap().body.nlink, 0);
    v.rename(b, "target", b, "renamed", false).await.unwrap();
    let sym = v
        .symlink(a, "sym", b"../b/renamed", Default::default())
        .await
        .unwrap();
    assert_eq!(v.readlink(sym.body.id).await.unwrap(), b"../b/renamed");
    assert!(matches!(v.rmdir(v.root, "a").await, Err(Error::NotEmpty)));
    v.unlink(a, "sym").await.unwrap();
    v.rmdir(v.root, "a").await.unwrap();
    assert!(v.load(a).await.unwrap().body.deleted);
    assert!(matches!(
        v.create(a, "resurrect", inode::FILE).await,
        Err(Error::Missing)
    ));
    let c = v.create(b, "c", inode::DIRECTORY).await.unwrap().body.id;
    assert!(matches!(
        v.rename(v.root, "b", c, "cycle", false).await,
        Err(Error::Invalid)
    ));
    let d = v
        .create(v.root, "d", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    v.rename(b, "c", v.root, "d", false).await.unwrap();
    assert!(v.load(d).await.unwrap().body.deleted);
}

#[tokio::test]
async fn failed_rename_and_rmdir_publish_no_partial_changes() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let a = v
        .create(v.root, "a", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let b = v
        .create(v.root, "b", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let source = v.create(a, "source", inode::FILE).await.unwrap();
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 1));
    assert!(v.rename(a, "source", b, "target", false).await.is_err());
    assert_eq!(v.list(a).await.unwrap()[0].id, source.body.id);
    assert!(v.list(b).await.unwrap().is_empty());
    v.unlink(a, "source").await.unwrap();
    let empty = v
        .create(v.root, "empty", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 1));
    assert!(v.rmdir(v.root, "empty").await.is_err());
    assert!(!v.load(empty).await.unwrap().body.deleted);
    v.create(empty, "visible", inode::FILE).await.unwrap();
}

#[tokio::test]
async fn competing_directory_moves_cannot_make_a_cycle_and_disjoint_entries_survive() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let a = v
        .create(v.root, "a", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let b = v
        .create(v.root, "b", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let (left, right) = tokio::join!(
        v.rename(v.root, "a", b, "a", false),
        v.rename(v.root, "b", a, "b", false)
    );
    assert_eq!(usize::from(left.is_ok()) + usize::from(right.is_ok()), 1);
    let (a, b, c) = tokio::join!(
        v.create(v.root, "one", inode::FILE),
        v.create(v.root, "two", inode::FILE),
        v.create(v.root, "three", inode::FILE)
    );
    assert!(a.is_ok() && b.is_ok() && c.is_ok());
    let (a, b) = tokio::join!(
        v.create(v.root, "same", inode::FILE),
        v.create(v.root, "same", inode::FILE)
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
}

#[tokio::test]
async fn create_racing_rmdir_never_publishes_an_unreachable_child() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    for i in 0..12 {
        let name = format!("dir-{i}");
        let d = v
            .create(v.root, &name, inode::DIRECTORY)
            .await
            .unwrap()
            .body
            .id;
        let (removed, created) =
            tokio::join!(v.rmdir(v.root, &name), v.create(d, "child", inode::FILE));
        assert_ne!(removed.is_ok(), created.is_ok());
        if created.is_ok() {
            assert!(!v.load(d).await.unwrap().body.deleted);
            v.unlink(d, "child").await.unwrap();
            v.rmdir(v.root, &name).await.unwrap();
        } else {
            assert!(v.load(d).await.unwrap().body.deleted);
        }
    }
    let f = v.create(v.root, "same-path", inode::FILE).await.unwrap();
    assert!(matches!(
        v.rename(v.root, "same-path", v.root, "same-path", true)
            .await,
        Err(Error::Exists)
    ));
    assert_eq!(v.load(f.body.id).await.unwrap().body.nlink, 1);
}

#[tokio::test]
async fn mkdir_commits_parent_and_child_once() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let namespace = v.store.namespace_store().unwrap();
    let before = namespace.metrics().commits;
    let child = v.create(v.root, "parent", inode::DIRECTORY).await.unwrap();
    assert_eq!(namespace.metrics().commits - before, 1);
    let before = namespace.metrics().commits;
    v.create(child.body.id, "nested", inode::DIRECTORY)
        .await
        .unwrap();
    assert_eq!(namespace.metrics().commits - before, 1);
    let (a, b) = tokio::join!(
        v.create(child.body.id, "same", inode::DIRECTORY),
        v.create(child.body.id, "same", inode::DIRECTORY)
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    assert_eq!(v.list(child.body.id).await.unwrap().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_directory_rename_is_atomic_to_snapshot_observers() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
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
    let id = v.create(left, "file", inode::FILE).await.unwrap().body.id;
    let writer = v.clone();
    let task = tokio::spawn(async move {
        for _ in 0..12 {
            writer
                .rename(left, "file", right, "file", false)
                .await
                .unwrap();
            writer
                .rename(right, "file", left, "file", false)
                .await
                .unwrap();
        }
    });
    for _ in 0..80 {
        v.transaction(|view| async move {
            let a = view.lookup(left, "file").await?;
            let b = view.lookup(right, "file").await?;
            assert_eq!(usize::from(a.is_some()) + usize::from(b.is_some()), 1);
            assert_eq!(view.load(id).await?.body.nlink, 1);
            Ok(())
        })
        .await
        .unwrap();
    }
    task.await.unwrap();
}

#[tokio::test]
async fn continuous_namespace_writers_do_not_exhaust_retries_with_a_stale_waiting_snapshot() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let a = v
        .create(v.root, "race-a", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let b = v
        .create(v.root, "race-b", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let mut workers = tokio::task::JoinSet::new();
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    for client in 0..3 {
        let v = Arc::new(v.cold_view());
        let cache = server.cache.clone();
        let barrier = barrier.clone();
        workers.spawn(async move {
            barrier.wait().await;
            for iteration in 0..12 {
                let name = format!("entry-{client}-{iteration}");
                let loaded = v.create(a, &name, inode::FILE).await.unwrap();
                let id = loaded.body.id;
                let mut file = v.file(loaded, &cache).unwrap();
                file.write(0, &[client as u8; 32]).await.unwrap();
                file.commit().await.unwrap();
                let before = v.store.namespace_store().unwrap().metrics();
                v.rename(a, &name, b, &name, false)
                    .await
                    .unwrap_or_else(|e| {
                        panic!(
                            "rename {name}: {e:?}; before={before:?}, after={:?}",
                            v.store.namespace_store().unwrap().metrics()
                        );
                    });
                v.link(id, a, &name).await.unwrap();
                v.unlink(b, &name).await.unwrap();
                v.unlink(a, &name).await.unwrap();
                assert_eq!(v.load(id).await.unwrap().body.nlink, 0);
            }
        });
    }
    tokio::time::timeout(Duration::from_secs(90), async {
        while let Some(result) = workers.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(v.list(a).await.unwrap().is_empty());
    assert!(v.list(b).await.unwrap().is_empty());
    assert_eq!(v.load(a).await.unwrap().body.nlink, 2);
    assert_eq!(v.load(b).await.unwrap().body.nlink, 2);
}
