use super::*;

#[tokio::test]
async fn directory_lease_blocks_mutations_and_can_be_renewed_and_released() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    let dir = v
        .create_inode([9; 16], inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let id = dir.body.id;
    let mut lease = v.acquire_directory_lease(id).await.unwrap();
    assert!(matches!(
        v.acquire_directory_lease(id).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        v.create(id, "blocked", inode::FILE).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        v.update_metadata(
            id,
            &MetadataUpdate {
                mode: Some(0o700),
                ..Default::default()
            },
            (0, 0)
        )
        .await,
        Err(Error::Conflict)
    ));
    let original = lease.inode().etag.clone();
    v.renew_directory_lease(&mut lease, Duration::from_secs(30))
        .await
        .unwrap();
    assert_ne!(lease.inode().etag, original);
    v.write_leased_directory(&mut lease, &crate::format::directory::Directory::default())
        .await
        .unwrap();
    v.release_directory_lease(lease).await.unwrap();
    v.create(id, "allowed", inode::FILE).await.unwrap();
    assert!(v.load(id).await.unwrap().body.lease.is_none());
}

#[tokio::test]
async fn expired_lease_takeover_fences_stale_holder_without_recovering_its_changes() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    let dir = v
        .create_inode([9; 16], inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let mut old = v.acquire_directory_lease(dir.body.id).await.unwrap();
    // Persist an already expired lease, without waiting for wall-clock expiry.
    // The local old handle still believes its original lease is valid. This
    // exercises fencing independently of the owner's local expiration check.
    let mut expired = old.inode().body.clone();
    expired.lease.as_mut().unwrap().expires_at = Timestamp::default();
    v.publish_raw(old.inode(), &expired, Some(&old.inode().etag))
        .await
        .unwrap();
    let mut next = v.acquire_directory_lease(dir.body.id).await.unwrap();
    assert_ne!(
        old.inode().body.lease.as_ref().unwrap().owner,
        next.inode().body.lease.as_ref().unwrap().owner
    );
    let directory = crate::format::directory::Directory::default();
    assert!(matches!(
        v.write_leased_directory(&mut old, &directory).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        v.renew_directory_lease(&mut old, Duration::from_secs(30))
            .await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        v.release_directory_lease(old).await,
        Err(Error::Conflict)
    ));
    v.write_leased_directory(&mut next, &directory)
        .await
        .unwrap();
    v.release_directory_lease(next).await.unwrap();
}

#[tokio::test]
async fn ordinary_edit_retires_expired_lease_and_acquisition_race_has_one_winner() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    let dir = v
        .create_inode([9; 16], inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let (a, b) = tokio::join!(
        v.acquire_directory_lease(dir.body.id),
        v.acquire_directory_lease(dir.body.id)
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    let lease = a.or(b).unwrap();
    let mut expired = lease.inode().body.clone();
    expired.lease.as_mut().unwrap().expires_at = Timestamp::default();
    v.publish_raw(lease.inode(), &expired, Some(&lease.inode().etag))
        .await
        .unwrap();
    v.create(dir.body.id, "after-expiry", inode::FILE)
        .await
        .unwrap();
    assert!(v.load(dir.body.id).await.unwrap().body.lease.is_none());
    assert!(matches!(
        v.release_directory_lease(lease).await,
        Err(Error::Conflict)
    ));
    assert!(matches!(
        v.acquire_directory_lease([4; 16]).await,
        Err(Error::NotDirectory)
    ));
    assert!(matches!(
        v.acquire_directory_lease_for(dir.body.id, Duration::from_secs(1))
            .await,
        Err(Error::Invalid)
    ));
}

#[tokio::test]
async fn final_directory_edit_releases_atomically_and_fences_old_holders() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let old = v.acquire_directory_lease(v.root).await.unwrap();
    let mut expired = old.inode().body.clone();
    expired.lease.as_mut().unwrap().expires_at = Timestamp::default();
    v.publish_raw(old.inode(), &expired, Some(&old.inode().etag))
        .await
        .unwrap();
    let successor = v.acquire_directory_lease(v.root).await.unwrap();
    let entry = crate::format::directory::Entry {
        name: "successor".into(),
        id: [44; 16],
        kind: inode::FILE,
    };
    assert!(matches!(
        v.finish_directory_edit(old, &[("stale", None, Some(entry.clone()))])
            .await,
        Err(Error::Conflict)
    ));
    assert!(v.list(v.root).await.unwrap().is_empty());
    v.finish_directory_edit(successor, &[("successor", None, Some(entry.clone()))])
        .await
        .unwrap();
    assert!(v.load(v.root).await.unwrap().body.lease.is_none());
    assert_eq!(v.list(v.root).await.unwrap(), vec![entry]);
    // The released inode can immediately be acquired by a different holder.
    let next = v.acquire_directory_lease(v.root).await.unwrap();
    v.release_directory_lease(next).await.unwrap();
}

#[tokio::test]
async fn final_directory_edit_failure_releases_original_lease_without_partial_edit() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let holder = v.acquire_directory_lease(v.root).await.unwrap();
    let entry = crate::format::directory::Entry {
        name: "missing".into(),
        id: [44; 16],
        kind: inode::FILE,
    };
    assert!(matches!(
        v.finish_directory_edit(holder, &[("missing", Some(entry), None)])
            .await,
        Err(Error::Conflict)
    ));
    assert!(v.load(v.root).await.unwrap().body.lease.is_none());
    assert!(v.list(v.root).await.unwrap().is_empty());
}

#[tokio::test]
async fn late_final_directory_reply_reports_conflict_without_undoing_applied_cas() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(128 * 1024).await;
    v.create_inode(v.root, inode::DIRECTORY, Default::default())
        .await
        .unwrap();
    let holder = v
        .acquire_directory_lease_for(v.root, Duration::from_secs(5))
        .await
        .unwrap();
    *server.state.inode.lock().unwrap() = v.inode_name(&v.root).unwrap();
    *server.state.block_inode.lock().unwrap() = true;
    let started = server.state.inode_started.load(Ordering::SeqCst);
    let writer = v.clone();
    let task = tokio::spawn(async move {
        let entry = crate::format::directory::Entry {
            name: "applied".into(),
            id: [44; 16],
            kind: inode::FILE,
        };
        writer
            .finish_directory_edit(holder, &[("applied", None, Some(entry))])
            .await
    });
    wait_for(|| server.state.inode_started.load(Ordering::SeqCst) > started).await;
    tokio::time::sleep(Duration::from_millis(3100)).await;
    server.release();
    assert!(matches!(task.await.unwrap(), Err(Error::Conflict)));
    assert!(v.load(v.root).await.unwrap().body.lease.is_none());
    assert_eq!(v.list(v.root).await.unwrap()[0].name, "applied");
}
