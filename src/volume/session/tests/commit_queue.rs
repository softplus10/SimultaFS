use super::*;
use crate::volume::commit_queue::{CommitQueue, Mutation as Operation};

async fn formatted(server: &Server) -> Arc<Volume> {
    Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"common queue",
        WriterPolicy::default(),
    )
    .await
    .unwrap()
}
fn create(parent: [u8; 16], name: &str, kind: u8) -> Operation {
    Operation::Create {
        parent,
        name: name.into(),
        kind,
        metadata: Default::default(),
        inherit: false,
    }
}
async fn finish(queue: &Arc<CommitQueue>, worker: tokio::task::JoinHandle<()>) {
    queue.shutdown().await;
    worker.await.unwrap();
}

#[tokio::test]
async fn mixed_namespace_operations_publish_once_and_failures_restore_the_savepoint() {
    let server = Server::new();
    let v = formatted(&server).await;
    let file = v.create(v.root, "old", FILE).await.unwrap();
    let directory = v.create(v.root, "dir", inode::DIRECTORY).await.unwrap();
    let namespace = v.store.namespace_store().unwrap();
    let before = namespace.metrics().commits;
    let q = v.enable_commit_queue().unwrap();
    let a = q.enqueue(create(v.root, "created", FILE)).await.unwrap();
    // Moving dir inside itself must not leave a partial rename in staging.
    let bad = q
        .enqueue(Operation::Rename {
            parent: v.root,
            name: "dir".into(),
            new_parent: directory.body.id,
            new_name: "cycle".into(),
            no_replace: false,
        })
        .await
        .unwrap();
    let rename = q
        .enqueue(Operation::Rename {
            parent: v.root,
            name: "old".into(),
            new_parent: directory.body.id,
            new_name: "moved".into(),
            no_replace: false,
        })
        .await
        .unwrap();
    let link = q
        .enqueue(Operation::Link {
            id: file.body.id,
            parent: v.root,
            name: "alias".into(),
        })
        .await
        .unwrap();
    let unlink = q
        .enqueue(Operation::Unlink {
            parent: v.root,
            name: "alias".into(),
        })
        .await
        .unwrap();
    let worker = tokio::spawn(q.clone().run());
    CommitQueue::receive(a).await.unwrap();
    assert!(CommitQueue::receive(bad).await.is_err());
    CommitQueue::receive(rename).await.unwrap();
    CommitQueue::receive(link).await.unwrap();
    CommitQueue::receive(unlink).await.unwrap();
    assert_eq!(namespace.metrics().commits - before, 1);
    assert!(v.lookup(v.root, "dir").await.unwrap().is_some());
    assert!(v.lookup(v.root, "old").await.unwrap().is_none());
    assert_eq!(
        v.lookup(directory.body.id, "moved")
            .await
            .unwrap()
            .unwrap()
            .id,
        file.body.id
    );
    assert_eq!(v.load(file.body.id).await.unwrap().body.nlink, 1);
    finish(&q, worker).await;
}

#[tokio::test]
async fn no_acknowledgement_or_visibility_before_root_publication() {
    let server = Server::new();
    let v = formatted(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let mut pending = q.enqueue(create(v.root, "pending", FILE)).await.unwrap();
    assert!(matches!(
        pending.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    assert!(v.lookup(v.root, "pending").await.unwrap().is_none());
    let worker = tokio::spawn(q.clone().run());
    CommitQueue::receive(pending).await.unwrap();
    assert!(v.lookup(v.root, "pending").await.unwrap().is_some());
    finish(&q, worker).await;
}

#[tokio::test]
async fn root_failure_does_not_acknowledge_or_publish_any_member() {
    let server = Server::new();
    let v = formatted(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let a = q.enqueue(create(v.root, "a", FILE)).await.unwrap();
    let b = q.enqueue(create(v.root, "b", FILE)).await.unwrap();
    *server.state.deny_put_once.lock().unwrap() = Some(("unit/namespace/root".into(), 1));
    let worker = tokio::spawn(q.clone().run());
    assert!(CommitQueue::receive(a).await.is_err());
    assert!(CommitQueue::receive(b).await.is_err());
    assert!(v.lookup(v.root, "a").await.unwrap().is_none());
    assert!(v.lookup(v.root, "b").await.unwrap().is_none());
    // A later explicit request can still succeed.
    v.create(v.root, "later", FILE).await.unwrap();
    finish(&q, worker).await;
}

#[tokio::test]
async fn independent_mount_queues_preserve_shared_parent_creates() {
    let server = Server::new();
    let a = formatted(&server).await;
    let b = Volume::open(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"common queue",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let qa = a.enable_commit_queue().unwrap();
    let qb = b.enable_commit_queue().unwrap();
    let mut pending = Vec::new();
    for i in 0..16 {
        pending.push(
            qa.enqueue(create(a.root, &format!("a{i}"), FILE))
                .await
                .unwrap(),
        );
        pending.push(
            qb.enqueue(create(b.root, &format!("b{i}"), FILE))
                .await
                .unwrap(),
        );
    }
    let wa = tokio::spawn(qa.clone().run());
    let wb = tokio::spawn(qb.clone().run());
    for p in pending {
        CommitQueue::receive(p).await.unwrap();
    }
    assert_eq!(a.list(a.root).await.unwrap().len(), 32);
    assert_eq!(b.list(b.root).await.unwrap().len(), 32);
    finish(&qa, wa).await;
    finish(&qb, wb).await;
}

#[tokio::test]
async fn file_publication_joins_create_and_keeps_later_link_metadata() {
    let server = Server::new();
    let v = formatted(&server).await;
    let loaded = v.create(v.root, "file", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, b"batched").await.unwrap();
    let body = file.prepare_commit().await.unwrap().unwrap();
    let namespace = v.store.namespace_store().unwrap();
    let before = namespace.metrics().commits;
    let q = v.enable_commit_queue().unwrap();
    let data = q
        .enqueue(Operation::Publish {
            base: Box::new(file.base.clone()),
            body: Box::new(body),
            expected: Some(file.base.etag.clone()),
        })
        .await
        .unwrap();
    let new = q.enqueue(create(v.root, "next", FILE)).await.unwrap();
    let link = q
        .enqueue(Operation::Link {
            id,
            parent: v.root,
            name: "hardlink".into(),
        })
        .await
        .unwrap();
    let worker = tokio::spawn(q.clone().run());
    let committed = CommitQueue::receive(data).await.unwrap().loaded().unwrap();
    assert_eq!(committed.body.nlink, 2);
    file.accept_commit(committed);
    CommitQueue::receive(new).await.unwrap();
    CommitQueue::receive(link).await.unwrap();
    assert_eq!(namespace.metrics().commits - before, 1);
    let mut fresh = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(fresh.read(0, 7).await.unwrap(), b"batched");
    assert!(!file.is_dirty());
    finish(&q, worker).await;
}

#[tokio::test]
async fn shutdown_drains_and_rejects_later_requests() {
    let server = Server::new();
    let v = formatted(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let a = q.enqueue(create(v.root, "drained", FILE)).await.unwrap();
    let worker = tokio::spawn(q.clone().run());
    q.shutdown().await;
    CommitQueue::receive(a).await.unwrap();
    worker.await.unwrap();
    assert!(q.enqueue(create(v.root, "late", FILE)).await.is_err());
    assert!(v.lookup(v.root, "drained").await.unwrap().is_some());
}

#[tokio::test]
async fn coordinated_writeback_batches_use_existing_etags_and_keep_failure_latched() {
    let server = Server::new();
    let v = formatted(&server).await;
    let a = v.create(v.root, "a", FILE).await.unwrap();
    let b = v.create(v.root, "b", FILE).await.unwrap();
    let aid = a.body.id;
    let bid = b.body.id;
    let mut a = v.file(a, &server.cache).unwrap();
    let mut b = v.file(b, &server.cache).unwrap();
    a.write(0, b"first").await.unwrap();
    b.write(0, b"second").await.unwrap();
    let q = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    let key = v.inode_name(&aid).unwrap();
    *server.state.deny_put_once.lock().unwrap() = Some((key, 1));
    let results = FileSession::commit_small_batch(&mut [&mut a, &mut b], &[false, false]).await;
    assert!(results[0].is_err());
    assert!(results[1].is_ok());
    assert!(a.is_dirty());
    assert!(!b.is_dirty());
    assert!(a.commit_background().await.is_err());
    let mut fresh = v.file(v.load(bid).await.unwrap(), &server.cache).unwrap();
    assert_eq!(fresh.read(0, 6).await.unwrap(), b"second");
    a.commit().await.unwrap();
    let mut fresh = v.file(v.load(aid).await.unwrap(), &server.cache).unwrap();
    assert_eq!(fresh.read(0, 5).await.unwrap(), b"first");
    finish(&q, worker).await;
}

#[tokio::test]
async fn frozen_snapshot_cannot_enqueue_a_write_into_the_live_volume() {
    let server = Server::new();
    let v = formatted(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    let snapshot = v
        .create_snapshot("before", Default::default())
        .await
        .unwrap();
    let frozen = v.view(
        v.store
            .namespace_store()
            .unwrap()
            .frozen(snapshot.tree.clone()),
    );
    assert!(frozen.create(frozen.root, "escape", FILE).await.is_err());
    assert!(v.lookup(v.root, "escape").await.unwrap().is_none());
    finish(&q, worker).await;
}

#[tokio::test]
async fn warm_mutation_skips_root_get_but_stale_precondition_errors_retry_fresh() {
    let server = Server::new();
    let a = formatted(&server).await;
    let left = a
        .create(a.root, "left", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    let right = a
        .create(a.root, "right", inode::DIRECTORY)
        .await
        .unwrap()
        .body
        .id;
    a.create(left, "gone", FILE).await.unwrap();
    let b = Volume::open(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"common queue",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    b.unlink(left, "gone").await.unwrap();
    // A's known root still says EEXIST; a fresh guard must reject that error.
    let q = a.enable_commit_queue().unwrap();
    let recreate = q.enqueue(create(left, "gone", FILE)).await.unwrap();
    // The healthy parent is disjoint: its read set alone cannot catch the stale error.
    let healthy = q.enqueue(create(right, "healthy", FILE)).await.unwrap();
    let worker = tokio::spawn(q.clone().run());
    CommitQueue::receive(recreate).await.unwrap();
    CommitQueue::receive(healthy).await.unwrap();
    assert!(a.lookup(left, "gone").await.unwrap().is_some());
    assert!(a.lookup(right, "healthy").await.unwrap().is_some());
    // After the above fresh observations, an uncontended write needs no GET.
    let before = server.state.root_gets.load(Ordering::SeqCst);
    a.create(a.root, "without_read", FILE).await.unwrap();
    assert_eq!(server.state.root_gets.load(Ordering::SeqCst) - before, 0);
    finish(&q, worker).await;
}

#[tokio::test]
async fn cached_missing_error_cannot_hide_a_remote_create() {
    let server = Server::new();
    let a = formatted(&server).await;
    let b = Volume::open(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"common queue",
        None,
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    b.create(b.root, "remote", FILE).await.unwrap();
    let q = a.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    // Cached ENOENT must not be returned: the remote create preceded this call.
    a.unlink(a.root, "remote").await.unwrap();
    assert!(b.lookup(b.root, "remote").await.unwrap().is_none());
    let before = server.state.root_gets.load(Ordering::SeqCst);
    assert!(matches!(
        a.create(a.root, "bad/name", FILE).await,
        Err(Error::Other(_)) | Err(Error::Invalid)
    ));
    // Even an invalid-operation error from the cached path is freshness guarded.
    assert!(server.state.root_gets.load(Ordering::SeqCst) > before);
    finish(&q, worker).await;
}

#[tokio::test]
async fn full_queue_waits_for_space_instead_of_failing() {
    let server = Server::new();
    let v = formatted(&server).await;
    let q = v.enable_commit_queue().unwrap();
    // Eight writeback jobs of 32 files can fill the queue on their own.
    let mut barriers = Vec::new();
    for _ in 0..256 {
        barriers.push(q.enqueue(Operation::Barrier).await.unwrap());
    }
    let waiting = {
        let q = q.clone();
        let root = v.root;
        tokio::spawn(async move { q.submit(create(root, "after_full", FILE)).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "a full queue must wait, not fail");
    let worker = tokio::spawn(q.clone().run());
    waiting.await.unwrap().unwrap().loaded().unwrap();
    for barrier in barriers {
        CommitQueue::receive(barrier).await.unwrap();
    }
    assert!(v.lookup(v.root, "after_full").await.unwrap().is_some());
    finish(&q, worker).await;
}

#[tokio::test]
async fn shutdown_wakes_requests_waiting_for_queue_space() {
    let server = Server::new();
    let v = formatted(&server).await;
    let q = v.enable_commit_queue().unwrap();
    let mut barriers = Vec::new();
    for _ in 0..256 {
        barriers.push(q.enqueue(Operation::Barrier).await.unwrap());
    }
    let waiting = {
        let q = q.clone();
        let root = v.root;
        tokio::spawn(async move { q.enqueue(create(root, "rejected", FILE)).await.is_err() })
    };
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let closing = {
        let q = q.clone();
        tokio::spawn(async move { q.shutdown().await })
    };
    let rejected = tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
        .await
        .expect("closing must wake a waiting enqueue")
        .unwrap();
    assert!(rejected);
    // Already admitted work still drains before the worker stops.
    let worker = tokio::spawn(q.clone().run());
    for barrier in barriers {
        CommitQueue::receive(barrier).await.unwrap();
    }
    closing.await.unwrap();
    worker.await.unwrap();
    assert!(v.lookup(v.root, "rejected").await.unwrap().is_none());
}
