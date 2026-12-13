use super::*;
use crate::storage::ObjectStore;
use crate::volume::{
    commit_queue::apply_local,
    flock::{LockMode, LockSession},
};

#[tokio::test]
async fn flock_heartbeat_renews_the_mount_once_and_takeover_invalidates_a_prepared_write() {
    let server = Server::new();
    let (volume, mut file) = server.file_with_single_record_packs(128 * 1024).await;
    let inode = file.base.body.id;
    let owner = LockSession::new(volume.clone()).unwrap();
    let other = LockSession::new(Arc::new(volume.cold_view())).unwrap();
    let held = owner
        .try_acquire(inode, LockMode::Exclusive)
        .await
        .unwrap()
        .unwrap();
    let second = volume
        .create_inode([91; 16], FILE, Default::default())
        .await
        .unwrap();
    owner
        .try_acquire(second.body.id, LockMode::Exclusive)
        .await
        .unwrap()
        .unwrap();

    let namespace = volume.store.namespace_store().unwrap();
    let (before, etag) = namespace.gc_root().await.unwrap();
    let puts = server.state.root_puts.load(Ordering::SeqCst);
    let pages = server.state.page_puts.load(Ordering::SeqCst);
    owner.heartbeat().await.unwrap();
    assert_eq!(server.state.root_puts.load(Ordering::SeqCst) - puts, 1);
    assert_eq!(server.state.page_puts.load(Ordering::SeqCst), pages);
    let (renewed, new_etag) = namespace.gc_root().await.unwrap();
    assert_ne!(etag, new_etag);
    assert_eq!(renewed.generation, before.generation);
    assert_eq!(renewed.tree, before.tree);
    assert_eq!(renewed.gc.history, before.gc.history);
    assert_eq!(renewed.flock_leases.len(), 1);
    assert!(
        other
            .try_acquire(inode, LockMode::Shared)
            .await
            .unwrap()
            .is_none()
    );
    owner.validate(held).await.unwrap();

    file.write_guarded(0, b"old owner", Some(held.fence))
        .await
        .unwrap();
    let body = file.prepare_commit().await.unwrap().unwrap();
    let publication = volume
        .prepare_publish_guarded(&file.base, body, Some(&file.base.etag), Some(held.fence))
        .await
        .unwrap();
    let tx = namespace.begin().await.unwrap();
    apply_local(&volume.view(tx.clone()), &tx, publication.clone())
        .await
        .unwrap();

    owner.expire_for_test().await.unwrap();
    let replacement = other
        .try_acquire(inode, LockMode::Exclusive)
        .await
        .unwrap()
        .unwrap();
    assert!(!namespace.commit(&tx).await.unwrap());
    assert!(matches!(owner.heartbeat().await, Err(Error::LockLost)));
    let retry = namespace.begin().await.unwrap();
    assert!(matches!(
        apply_local(&volume.view(retry.clone()), &retry, publication).await,
        Err(Error::LockLost),
    ));
    owner.release(held).await.unwrap();
    other.validate(replacement).await.unwrap();
    let (root, _) = namespace.gc_root().await.unwrap();
    assert_eq!(
        root.flock_leases.len(),
        1,
        "acquisition prunes expired sessions"
    );
    let guarded = namespace.begin().await.unwrap();
    volume
        .view(guarded.clone())
        .check_write_fence(inode, Some(replacement.fence))
        .await
        .unwrap();
    guarded.put("unit/fenced", vec![1], None).await.unwrap();
    other.close().await.unwrap();
    let (idle, _) = namespace.gc_root().await.unwrap();
    assert!(idle.flock_leases.is_empty());
    assert_eq!(idle.generation, root.generation);
    assert_eq!(idle.tree, root.tree);
    assert!(!namespace.commit(&guarded).await.unwrap());
    assert!(matches!(other.heartbeat().await, Err(Error::LockLost)));
    assert_eq!(volume.load(inode).await.unwrap().body.size().unwrap(), 0);
}
