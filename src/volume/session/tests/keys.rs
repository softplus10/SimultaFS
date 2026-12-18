use super::*;
use crate::volume::{GcPolicy, GcPolicyUpdate, HeaderSession, RestoreOptions};

#[tokio::test]
async fn gc_policy_edit_preserves_keys_and_rejects_a_stale_header() {
    let server = Server::new();
    let connection = Connection::test_client(&server.endpoint);
    let prefix = "policy/";
    let writer = WriterPolicy::default();
    let volume = Volume::format(connection.clone(), prefix.into(), b"password", writer)
        .await
        .unwrap();
    let root = volume.root;
    let policy = volume.gc_policy();
    assert_eq!(policy.interval_seconds, 300);
    drop(volume);

    let mut header = HeaderSession::open(connection.clone(), prefix)
        .await
        .unwrap();
    let mut stale = HeaderSession::open(connection.clone(), prefix)
        .await
        .unwrap();
    let prior = header.header().clone();
    let update = GcPolicyUpdate {
        max_objects: Some(5_000_000_000),
        target_objects: Some(37),
        ..Default::default()
    };
    assert!(header.set_gc_policy(None, b"wrong", update).await.is_err());
    assert!(
        header
            .set_gc_policy(
                None,
                b"password",
                GcPolicyUpdate {
                    max_objects: Some(0),
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
    assert_eq!(header.etag(), stale.etag());

    let applied = header
        .set_gc_policy(None, b"password", update)
        .await
        .unwrap();
    assert_eq!(
        applied,
        GcPolicy {
            max_objects: 5_000_000_000,
            target_objects: 37,
            ..policy
        }
    );
    assert_eq!(header.header().keyslots, prior.keyslots);
    assert_eq!(header.header().filesystem_id, prior.filesystem_id);
    assert_ne!(header.header().protected.nonce, prior.protected.nonce);
    assert!(matches!(
        stale
            .set_gc_policy(
                None,
                b"password",
                GcPolicyUpdate {
                    interval_seconds: Some(0),
                    retention_seconds: Some(172_800),
                    ..Default::default()
                }
            )
            .await,
        Err(Error::Conflict)
    ));

    let mut refreshed = HeaderSession::open(connection.clone(), prefix)
        .await
        .unwrap();
    assert_eq!(refreshed.verify(None, b"password").unwrap(), applied);
    let final_policy = refreshed
        .set_gc_policy(
            None,
            b"password",
            GcPolicyUpdate {
                interval_seconds: Some(0),
                retention_seconds: Some(172_800),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        final_policy,
        GcPolicy {
            interval_seconds: 0,
            retention_seconds: 172_800,
            max_objects: 5_000_000_000,
            target_objects: 37,
        }
    );

    let reopened = Volume::open(connection, prefix.into(), b"password", None, writer)
        .await
        .unwrap();
    assert_eq!(reopened.root, root);
    assert_eq!(reopened.gc_policy(), final_policy);
    assert!(reopened.start_background_gc().unwrap().is_none());
}

#[tokio::test]
async fn multiple_keyslots_select_change_remove_and_preserve_existing_data() {
    let server = Server::new();
    let connection = Connection::test_client(&server.endpoint);
    let prefix = "keys/";
    let v = Volume::format(
        connection.clone(),
        prefix.into(),
        b"first",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let loaded = v.create(v.root, "file", inode::FILE).await.unwrap();
    let mut working = v.file(loaded, &server.cache).unwrap();
    working.write(0, b"data").await.unwrap();
    working.commit().await.unwrap();
    let content_before = v
        .store
        .namespace_store()
        .unwrap()
        .gc_root()
        .await
        .unwrap()
        .0;
    let before = server.state.objects.lock().unwrap().clone();
    let mut header = HeaderSession::open(connection.clone(), prefix)
        .await
        .unwrap();
    let first = header.header().keyslots[0].id;
    let second = header.add_key(None, b"first", b"second").await.unwrap();
    assert!(header.verify(None, b"first").is_err());
    assert!(header.verify(Some([0; 16]), b"first").is_err());
    assert!(
        Volume::open(
            connection.clone(),
            prefix.into(),
            b"second",
            None,
            WriterPolicy {
                chunk_size: 128 * 1024,
                parallelism: 2,
                ..WriterPolicy::default()
            }
        )
        .await
        .is_err()
    );
    for (id, password) in [(first, b"first".as_slice()), (second, b"second")] {
        Volume::open(
            connection.clone(),
            prefix.into(),
            password,
            Some(id),
            WriterPolicy {
                chunk_size: 128 * 1024,
                parallelism: 2,
                ..WriterPolicy::default()
            },
        )
        .await
        .unwrap();
    }
    header
        .change_key(Some(second), b"second", b"new")
        .await
        .unwrap();
    assert!(header.verify(Some(second), b"second").is_err());
    header.verify(Some(first), b"first").unwrap();
    header.verify(Some(second), b"new").unwrap();
    let bytes = header.bytes().to_vec();
    assert!(
        header
            .remove_key(Some(first), b"first", first)
            .await
            .is_err()
    );
    assert!(
        header
            .remove_key(Some(second), b"wrong", first)
            .await
            .is_err()
    );
    assert_eq!(header.bytes(), bytes);
    header
        .remove_key(Some(second), b"new", first)
        .await
        .unwrap();
    header.verify(None, b"new").unwrap();
    assert!(header.remove_key(None, b"new", second).await.is_err());
    {
        let mut after =
            fixture::without_reader_registration(server.state.objects.lock().unwrap().clone());
        let mut before = fixture::without_reader_registration(before);
        before.remove("keys/header");
        after.remove("keys/header");
        assert_eq!(before, after);
    }
    let content_after = v
        .store
        .namespace_store()
        .unwrap()
        .gc_root()
        .await
        .unwrap()
        .0;
    assert_eq!(content_before.generation, content_after.generation);
    assert_eq!(content_before.tree, content_after.tree);
    assert_eq!(content_before.recent, content_after.recent);
    assert_eq!(content_before.gc.history, content_after.gc.history);
    let reopened = Volume::open(
        connection,
        prefix.into(),
        b"new",
        None,
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    working.write(0, b"live").await.unwrap();
    working.commit().await.unwrap();
    let mut reader = reopened
        .file(
            reopened.load(working.base.body.id).await.unwrap(),
            &server.cache,
        )
        .unwrap();
    assert_eq!(reader.read(0, 4).await.unwrap(), b"live");
}

#[tokio::test]
async fn concurrent_header_edits_never_rebase_or_overwrite_a_winner() {
    let server = Server::new();
    let c = Connection::test_client(&server.endpoint);
    Volume::format(
        c.clone(),
        "race/".into(),
        b"one",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let mut a = HeaderSession::open(c.clone(), "race/").await.unwrap();
    let mut b = HeaderSession::open(c.clone(), "race/").await.unwrap();
    let second = a.add_key(None, b"one", b"two").await.unwrap();
    assert!(matches!(
        b.change_key(None, b"one", b"lost").await,
        Err(Error::Conflict)
    ));
    let first = a.header().keyslots[0].id;
    let mut stale = HeaderSession::open(c.clone(), "race/").await.unwrap();
    a.remove_key(Some(second), b"two", first).await.unwrap();
    assert!(matches!(
        stale.remove_key(Some(first), b"one", second).await,
        Err(Error::Conflict)
    ));
    let current = HeaderSession::open(c, "race/").await.unwrap();
    current.verify(None, b"two").unwrap();
    assert_eq!(current.header().keyslots.len(), 1);
}

#[tokio::test]
async fn restore_validates_identity_authentication_prefix_and_exact_destination_etag() {
    let server = Server::new();
    let c = Connection::test_client(&server.endpoint);
    let v = Volume::format(
        c.clone(),
        "restore/".into(),
        b"old",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
    let mut h = HeaderSession::open(c.clone(), "restore/").await.unwrap();
    let backup = h.bytes().to_vec();
    let initial_etag = h.etag().to_owned();
    h.change_key(None, b"old", b"new").await.unwrap();
    let saved = server.state.objects.lock().unwrap().clone();
    for (prefix, password, id, etag) in [
        ("restore/", b"old".as_slice(), v.fs_id, None),
        ("restore/", b"old", v.fs_id, Some(initial_etag)),
        ("restore/", b"old", [0; 16], Some(h.etag().to_owned())),
        ("restore/", b"wrong", v.fs_id, Some(h.etag().to_owned())),
        ("other-prefix/", b"old", v.fs_id, None),
    ] {
        assert!(
            HeaderSession::restore(
                c.clone(),
                prefix,
                backup.clone(),
                password,
                RestoreOptions {
                    expected_filesystem_id: id,
                    expected_etag: etag,
                    slot: None,
                }
            )
            .await
            .is_err()
        );
        assert_eq!(*server.state.objects.lock().unwrap(), saved);
    }
    HeaderSession::restore(
        c.clone(),
        "restore/",
        backup.clone(),
        b"old",
        RestoreOptions {
            expected_filesystem_id: v.fs_id,
            expected_etag: Some(h.etag().to_owned()),
            slot: None,
        },
    )
    .await
    .unwrap();
    let restored = HeaderSession::open(c.clone(), "restore/").await.unwrap();
    assert_eq!(restored.bytes(), backup);
    restored.verify(None, b"old").unwrap();
    assert!(restored.verify(None, b"new").is_err());
    c.delete("restore/header").await.unwrap();
    HeaderSession::restore(
        c.clone(),
        "restore/",
        backup.clone(),
        b"old",
        RestoreOptions {
            expected_filesystem_id: v.fs_id,
            expected_etag: None,
            slot: None,
        },
    )
    .await
    .unwrap();
    let h = HeaderSession::open(c.clone(), "restore/").await.unwrap();
    let corrupt_etag = match c
        .put("restore/header", b"broken".to_vec(), Some(h.etag()))
        .await
        .unwrap()
    {
        crate::storage::s3::PutResult::Applied(etag) => etag,
        _ => panic!("uncontested update"),
    };
    HeaderSession::restore(
        c.clone(),
        "restore/",
        backup,
        b"old",
        RestoreOptions {
            expected_filesystem_id: v.fs_id,
            expected_etag: Some(corrupt_etag),
            slot: None,
        },
    )
    .await
    .unwrap();
    Volume::open(
        c,
        "restore/".into(),
        b"old",
        None,
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap();
}
