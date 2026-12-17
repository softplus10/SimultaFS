use super::*;
use crate::format::gc::{Reservation, ReservedObject};
use sha2::{Digest, Sha256};

const PACK: &str = "unit/packs/a1234567890123456789012345678901";
const SPILL: &str = "unit/namespace/objects/file.a1234567890123456789012345678902";
const LOG: &str = "unit/namespace/reservations/a1234567890123456789012345678903";

fn put(server: &Server, key: &str, bytes: &[u8]) {
    let etag = format!(
        "\"{}-\"",
        server.state.serial.fetch_add(1, Ordering::SeqCst)
    );
    server
        .state
        .objects
        .lock()
        .unwrap()
        .insert(key.into(), (bytes.to_vec(), etag));
}

fn exists(server: &Server, key: &str) -> bool {
    server.state.objects.lock().unwrap().contains_key(key)
}

fn reserve(v: &Volume, server: &Server, key: &str, batch: &Reservation) {
    let ns = v.store.namespace_store().unwrap();
    put(
        server,
        key,
        &ns.seal_gc(key, &batch.encode().unwrap()).unwrap(),
    );
}

fn member(key: &str, bytes: &[u8]) -> ReservedObject {
    ReservedObject {
        key: key.into(),
        len: bytes.len() as u64,
        hash: Sha256::digest(bytes).into(),
    }
}

fn abandoned_batch(v: &Volume, server: &Server) {
    reserve(
        v,
        server,
        LOG,
        &Reservation {
            epoch: 1,
            members: vec![member(PACK, b"orphan"), member(SPILL, b"never uploaded")],
        },
    );
    put(server, PACK, b"orphan");
}

#[tokio::test]
async fn partial_upload_report_does_not_fence_and_delete_failure_keeps_the_log() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(64 * 1024).await;
    let ns = v.store.namespace_store().unwrap();
    let before = ns.gc_root().await.unwrap().1;
    let fresh = v.collect_orphans(true).await.unwrap();
    assert_eq!(fresh.expired_logs, 0);
    assert_eq!(before, ns.gc_root().await.unwrap().1);

    abandoned_batch(&v, &server);
    server.state.list_page_size.store(1, Ordering::SeqCst);
    let report = v.collect_orphans(false).await.unwrap();
    assert_eq!((report.expired_logs, report.absent), (1, 1));
    assert_eq!((report.candidate_objects, report.candidate_logs), (1, 1));
    assert_eq!(before, ns.gc_root().await.unwrap().1);
    assert!(exists(&server, LOG) && exists(&server, PACK));

    server.state.deny_delete.store(true, Ordering::SeqCst);
    assert!(v.collect_orphans(true).await.is_err());
    assert!(ns.gc_root().await.unwrap().0.gc.closed_epoch >= 1);
    assert!(exists(&server, LOG) && exists(&server, PACK));
    server.state.deny_delete.store(false, Ordering::SeqCst);
    let retry = v.collect_orphans(true).await.unwrap();
    assert_eq!((retry.deleted_objects, retry.deleted_logs), (1, 1));
    assert!(!exists(&server, PACK) && !exists(&server, LOG));
    assert_eq!(v.collect_orphans(true).await.unwrap().expired_logs, 0);
}

#[tokio::test]
async fn committed_delta_preserves_pages_and_pack_and_keeps_its_own_log() {
    let server = Server::new();
    let (v, mut file) = server.file_with_single_record_packs(64 * 1024).await;
    file.write(0, &[9; 8192]).await.unwrap();
    file.commit().await.unwrap();
    let ns = v.store.namespace_store().unwrap();
    let history = ns.gc_root().await.unwrap().0.gc.history.unwrap();
    let head = ns.gc_key("history", &history);
    let keys: Vec<_> = server
        .state
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|name| name.starts_with("unit/namespace/reservations/"))
        .cloned()
        .collect();
    let mut head_log = None;
    for key in keys {
        let mut batch = ns.get_reservation(&key).await.unwrap();
        // Replace fixture timestamps to avoid waiting out the upload window.
        batch.epoch = 1;
        if batch.members.iter().any(|m| m.key == head) {
            head_log = Some(key.clone());
            batch.members.push(member(SPILL, b"unused"));
            put(&server, SPILL, b"unused");
        }
        reserve(&v, &server, &key, &batch);
    }
    let head_log = head_log.unwrap();
    let report = v.collect_orphans(true).await.unwrap();
    assert!(report.adopted >= 2 && report.marked >= 1);
    assert_eq!(report.deleted_objects, 1);
    assert!(!exists(&server, SPILL));
    assert!(exists(&server, &head) && exists(&server, &head_log));
    let loaded = v.load(file.base.body.id).await.unwrap();
    let mut fresh = v.file(loaded, &server.cache).unwrap();
    assert_eq!(fresh.read(0, 8192).await.unwrap(), vec![9; 8192]);
}

#[tokio::test]
async fn bad_reservations_collision_and_over_budget_inventory_fail_closed() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(64 * 1024).await;
    let ns = v.store.namespace_store().unwrap();
    abandoned_batch(&v, &server);
    let before = ns.gc_root().await.unwrap().1;
    assert!(ns.collect_orphans(true, 1).await.is_err());
    put(&server, LOG, b"invalid envelope");
    assert!(v.collect_orphans(true).await.is_err());
    assert_eq!(ns.gc_root().await.unwrap().1, before);
    abandoned_batch(&v, &server);
    for bytes in [b"others".as_slice(), b"longer ciphertext"] {
        put(&server, PACK, bytes);
        put(&server, SPILL, b"never uploaded");
        let result = v.collect_orphans(true).await.unwrap();
        assert_eq!(
            (
                result.mismatched,
                result.deleted_objects,
                result.deleted_logs
            ),
            (1, 1, 0)
        );
        assert!(exists(&server, LOG) && exists(&server, PACK) && !exists(&server, SPILL));
    }
}

#[tokio::test]
async fn ordinary_commits_during_candidate_reads_do_not_starve_orphan_gc() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"busy",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    abandoned_batch(&v, &server);
    *server.state.block_get.lock().unwrap() = Some(PACK.into());
    let peer = v.clone();
    let sweep = tokio::spawn(async move { peer.collect_orphans(true).await });
    wait_for(|| server.state.get_started.load(Ordering::SeqCst) > 0).await;
    for i in 0..4 {
        v.create(v.root, &format!("ordinary{i}"), FILE)
            .await
            .unwrap();
    }
    server.release();
    let report = sweep.await.unwrap().unwrap();
    assert!(!report.deferred);
    assert_eq!((report.deleted_objects, report.deleted_logs), (1, 1));
    assert!(!exists(&server, LOG) && !exists(&server, PACK));
    for i in 0..4 {
        assert!(
            v.lookup(v.root, &format!("ordinary{i}"))
                .await
                .unwrap()
                .is_some()
        );
    }
}

#[tokio::test]
async fn active_checkpoint_defers_the_sweep() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(64 * 1024).await;
    let ns = v.store.namespace_store().unwrap();
    abandoned_batch(&v, &server);
    *server.state.block_get.lock().unwrap() = Some(PACK.into());
    let peer = v.clone();
    let sweep = tokio::spawn(async move { peer.collect_orphans(true).await });
    wait_for(|| server.state.get_started.load(Ordering::SeqCst) > 0).await;
    // Move the register while the orphan check is reading the candidate.
    let captured = ns.gc_begin().await.unwrap();
    server.release();
    assert!(sweep.await.unwrap().unwrap().deferred);
    let etag = ns.gc_root().await.unwrap().1;
    assert!(v.collect_orphans(true).await.unwrap().deferred);
    assert_eq!(ns.gc_root().await.unwrap().1, etag);
    assert!(exists(&server, LOG) && exists(&server, PACK));
    ns.gc_finish_idle(&captured).await.unwrap();
    assert_eq!(v.collect_orphans(true).await.unwrap().deleted_objects, 1);
}

#[tokio::test]
async fn overlapping_reservation_protects_retry_until_both_deadlines_pass() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(64 * 1024).await;
    abandoned_batch(&v, &server);
    let key = "unit/namespace/reservations/a1234567890123456789012345678904";
    let mut retry = Reservation {
        epoch: u64::MAX,
        members: vec![member(PACK, b"orphan")],
    };
    reserve(&v, &server, key, &retry);
    let report = v.collect_orphans(true).await.unwrap();
    assert_eq!((report.still_reserved, report.deleted_logs), (1, 0));
    assert!(exists(&server, LOG) && exists(&server, key) && exists(&server, PACK));
    retry.epoch = 2;
    reserve(&v, &server, key, &retry);
    let report = v.collect_orphans(true).await.unwrap();
    assert_eq!((report.deleted_objects, report.deleted_logs), (1, 2));
}

#[tokio::test]
async fn active_index_pages_retain_logs_and_replaced_pages_release_them() {
    let server = Server::new();
    let v = Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"orphan",
        WriterPolicy::default(),
    )
    .await
    .unwrap();
    let ns = v.store.namespace_store().unwrap();
    let options = crate::volume::OnlineGcOptions {
        delete: true,
        retention: Duration::ZERO,
        ..Default::default()
    };
    v.collect_garbage_online_with_options(options)
        .await
        .unwrap();
    let gc = ns.gc_register().await.unwrap().0;
    let indexes = [ns.gc_key("rc", gc.rc.as_ref().unwrap())];
    let mut index_logs = BTreeSet::new();
    let keys: Vec<_> = server
        .state
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|name| name.starts_with("unit/namespace/reservations/"))
        .cloned()
        .collect();
    for key in keys {
        let mut batch = ns.get_reservation(&key).await.unwrap();
        if batch.members.iter().any(|m| indexes.contains(&m.key)) {
            batch.epoch = 1;
            reserve(&v, &server, &key, &batch);
            index_logs.insert(key);
        }
    }
    let report = v.collect_orphans(true).await.unwrap();
    assert_eq!(report.marked, 1);
    assert!(
        indexes
            .iter()
            .chain(&index_logs)
            .all(|k| exists(&server, k))
    );
    v.create(v.root, "new", FILE).await.unwrap();
    v.collect_garbage_online_with_options(options)
        .await
        .unwrap();
    let report = v.collect_orphans(true).await.unwrap();
    assert_eq!(report.deleted_logs, index_logs.len());
    assert!(
        indexes
            .iter()
            .chain(&index_logs)
            .all(|k| !exists(&server, k))
    );
}

#[tokio::test]
async fn background_round_finishes_pending_used_gc_before_sweeping_orphans() {
    let server = Server::new();
    let v = Volume::format_with_metadata_and_gc_policy(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"orphan",
        WriterPolicy::default(),
        crate::format::metadata::Metadata::new(0, 0, 0o755),
        crate::volume::GcPolicy {
            interval_seconds: 1,
            retention_seconds: 0,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    abandoned_batch(&v, &server);
    server.state.deny_delete.store(true, Ordering::SeqCst);
    assert!(v.collect_garbage_online(true).await.is_err());
    let ns = v.store.namespace_store().unwrap();
    let (_, etag) = ns.gc_root().await.unwrap();
    assert!(ns.gc_register().await.unwrap().0.pending.is_some());
    assert!(v.collect_orphans(true).await.unwrap().deferred);
    assert_eq!(ns.gc_root().await.unwrap().1, etag);
    assert!(exists(&server, LOG) && exists(&server, PACK));

    server.state.deny_delete.store(false, Ordering::SeqCst);
    let worker = v.start_background_gc().unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while worker.completed_rounds() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(!exists(&server, PACK) && !exists(&server, LOG));
    assert!(ns.gc_register().await.unwrap().0.pending.is_none());
}
