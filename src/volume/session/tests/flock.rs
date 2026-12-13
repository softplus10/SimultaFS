use super::*;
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

    let puts = server.state.root_puts.load(Ordering::SeqCst);
    owner.heartbeat().await.unwrap();
    assert_eq!(server.state.root_puts.load(Ordering::SeqCst) - puts, 1);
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
    let namespace = volume.store.namespace_store().unwrap();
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
    assert_eq!(volume.load(inode).await.unwrap().body.size().unwrap(), 0);
}
