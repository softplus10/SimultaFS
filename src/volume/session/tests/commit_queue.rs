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
        inherit: None,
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
    let publish = v
        .prepare_publish(&file.base, body, Some(&file.base.etag))
        .await
        .unwrap();
    let data = q.enqueue(publish).await.unwrap();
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
    file.accept_commit(committed).await.unwrap();
    CommitQueue::receive(new).await.unwrap();
    CommitQueue::receive(link).await.unwrap();
    assert_eq!(namespace.metrics().commits - before, 1);
    let mut fresh = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(fresh.read(0, 7).await.unwrap(), b"batched");
    assert!(!file.is_dirty());
    finish(&q, worker).await;
}

/// CI regression (check-async-close): a file revision PUT stalled at S3 must
/// not hold the shared lane. It uploads before enqueue, so another file's create
/// commits meanwhile, and the stalled publication still lands once released.
#[tokio::test]
async fn blocked_file_revision_upload_does_not_hold_other_commits() {
    let server = Server::new();
    let v = formatted(&server).await;
    let mut loaded = v.create(v.root, "slow", FILE).await.unwrap();
    loaded.object_extensions.extend(external_extensions());
    let id = loaded.body.id;
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, b"slow data").await.unwrap();
    let body = file.prepare_commit().await.unwrap().unwrap();
    let q = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    *server.state.inode.lock().unwrap() = v.inode_name(&id).unwrap();
    *server.state.block_inode.lock().unwrap() = true;
    let before = server.state.inode_started.load(Ordering::SeqCst);
    let publish = {
        let v = v.clone();
        let base = file.base.clone();
        tokio::spawn(async move { v.publish_file_expected(&base, body, Some(&base.etag)).await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while server.state.inode_started.load(Ordering::SeqCst) == before {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("revision upload never started");
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        v.create(v.root, "other", FILE),
    )
    .await
    .expect("create waited for an unrelated blocked revision upload")
    .unwrap();
    assert!(!publish.is_finished());
    // Nothing of the stalled publication is visible before its root CAS.
    assert_eq!(v.load(id).await.unwrap().etag, file.base.etag);
    server.release();
    let committed = tokio::time::timeout(std::time::Duration::from_secs(5), publish)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    file.accept_commit(committed).await.unwrap();
    let mut fresh = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(fresh.read(0, 9).await.unwrap(), b"slow data");
    assert_eq!(v.list(v.root).await.unwrap().len(), 2);
    finish(&q, worker).await;
}

/// Indexed (large) files prepare their file index pages with the inode: every
/// revision object is uploaded before enqueue, the lane uploads only namespace
/// pages and the root, and retired index pages are unlinked only by that CAS.
#[tokio::test]
async fn indexed_publication_uploads_index_pages_before_the_lane() {
    let server = Server::new();
    let (v, id) = super::scaling::large(&server).await;
    let mut base = v.load(id).await.unwrap();
    v.hydrate_file(&mut base).await.unwrap();
    let old_pages = v.index_page_names(&base).unwrap();
    assert!(!old_pages.is_empty());
    let mut file = v.file(base.clone(), &server.cache).unwrap();
    file.write(128 * 2500, b"middle").await.unwrap();
    let body = file.prepare_commit().await.unwrap().unwrap();
    let publish = v
        .prepare_publish(&base, body, Some(&base.etag))
        .await
        .unwrap();
    let Operation::Publish(prepared) = &publish else {
        unreachable!()
    };
    let puts = prepared
        .writes
        .iter()
        .filter(|w| matches!(w, crate::storage::namespace::PreparedWrite::Put { .. }))
        .count();
    let deletes = prepared.writes.len() - puts;
    assert!(puts > 1, "index pages were not prepared with the inode");
    assert!(deletes > 0, "retired index pages were not recorded");
    // Prepared but unpublished: the committed inode and its pages are unchanged.
    assert_eq!(v.load(id).await.unwrap().etag, base.etag);
    let revisions = |server: &Server| {
        server
            .state
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| crate::storage::namespace::test_key(k).contains("/namespace/objects/"))
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = revisions(&server);
    let q = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    let committed = q.submit(publish).await.unwrap().loaded().unwrap();
    assert_eq!(revisions(&server), before, "the lane uploaded a revision");
    let new_pages = v.index_page_names(&committed).unwrap();
    assert!(new_pages.iter().any(|p| !old_pages.contains(p)));
    file.accept_commit(committed).await.unwrap();
    let mut fresh = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(fresh.read(128 * 2500, 6).await.unwrap(), b"middle");
    finish(&q, worker).await;
}

/// A prepared publication whose base changed before staging conflicts and
/// publishes nothing; its uploaded revision stays unreferenced.
#[tokio::test]
async fn prepared_publication_rechecks_expected_etag_in_the_lane() {
    let server = Server::new();
    let v = formatted(&server).await;
    let loaded = v.create(v.root, "file", FILE).await.unwrap();
    let id = loaded.body.id;
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, b"stale").await.unwrap();
    let body = file.prepare_commit().await.unwrap().unwrap();
    let publish = v
        .prepare_publish(&file.base, body, Some(&file.base.etag))
        .await
        .unwrap();
    // Another writer advances the inode after the revision was uploaded.
    let mut other = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    other.write(0, b"winner").await.unwrap();
    other.commit().await.unwrap();
    let current = v.load(id).await.unwrap().etag;
    let q = v.enable_commit_queue().unwrap();
    let worker = tokio::spawn(q.clone().run());
    assert!(matches!(q.submit(publish).await, Err(Error::Conflict)));
    assert_eq!(v.load(id).await.unwrap().etag, current);
    let mut fresh = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(fresh.read(0, 6).await.unwrap(), b"winner");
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
    a.base.object_extensions.extend(external_extensions());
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

#[tokio::test]
async fn expired_pack_in_the_lane_does_not_fail_an_unrelated_create() {
    let server = Server::new();
    let v = formatted(&server).await;
    let loaded = v.create(v.root, "file", FILE).await.unwrap();
    let mut file = v.file(loaded, &server.cache).unwrap();
    file.write(0, &vec![7; 8192]).await.unwrap();
    let body = file.prepare_commit().await.unwrap().unwrap();
    let q = v.enable_commit_queue().unwrap();
    let publish = v
        .prepare_publish(&file.base, body, Some(&file.base.etag))
        .await
        .unwrap();
    let data = q.enqueue(publish).await.unwrap();
    let other = q.enqueue(create(v.root, "next", FILE)).await.unwrap();
    v.store.namespace_store().unwrap().close_uploads().await;
    let worker = tokio::spawn(q.clone().run());
    let error = CommitQueue::receive(data).await.err().unwrap();
    assert!(file.retry_expired(&error));
    CommitQueue::receive(other).await.unwrap();
    file.commit_background().await.unwrap();
    assert!(v.lookup(v.root, "next").await.unwrap().is_some());
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 2);
    finish(&q, worker).await;
}
