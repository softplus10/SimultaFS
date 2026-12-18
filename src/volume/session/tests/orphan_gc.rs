use super::*;
use crate::format::gc::{Deferral, Reservation, ReservedObject};
use crate::storage::ObjectStore;
use sha2::{Digest, Sha256};

use crate::storage::namespace::Kind;

fn orphan_keys(v: &Volume) -> (String, String, String) {
    let n = v.store.namespace_store().unwrap();
    let mut id = [5u8; 16];
    id[..4].copy_from_slice(&1u32.to_be_bytes());
    (
        n.pack_name(id),
        n.address(Kind::Value, 1, [6; 16]),
        format!(
            "unit/namespace/reservations/{}/{}",
            n.cohort(1),
            "a".repeat(32)
        ),
    )
}
async fn close(v: &Volume) {
    let ns = v.store.namespace_store().unwrap();
    ns.close_uploads().await;
}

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
        rc: None,
        key: key.into(),
        len: bytes.len() as u64,
        hash: Sha256::digest(bytes).into(),
    }
}

async fn expire_mismatch_delay(v: &Volume, server: &Server) {
    let ns = v.store.namespace_store().unwrap();
    let (mut checkpoint, _) = ns.gc_register().await.unwrap();
    let Deferral::Mismatch { retry_at, .. } = &mut checkpoint.deferred_epochs[0].reason else {
        panic!("expected a mismatch");
    };
    *retry_at = 0;
    checkpoint.revision += 1;
    let key = "unit/namespace/gc-root";
    put(
        server,
        key,
        &ns.seal_gc(key, &checkpoint.encode().unwrap()).unwrap(),
    );
}

fn abandoned_batch(v: &Volume, server: &Server) {
    let (pack, spill, log) = orphan_keys(v);
    let (pack, spill, log) = (pack.as_str(), spill.as_str(), log.as_str());
    reserve(
        v,
        server,
        log,
        &Reservation {
            epoch: 1,
            members: vec![member(pack, b"orphan"), member(spill, b"never uploaded")],
        },
    );
    put(server, pack, b"orphan");
}

#[tokio::test]
async fn partial_upload_report_does_not_fence_and_delete_failure_keeps_the_log() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(64 * 1024).await;
    let ns = v.store.namespace_store().unwrap();
    // Setup can batch its page and history into a single log. Supply two
    // independent open batches explicitly to exceed the one-member budget.
    let epoch = ns.current_epoch();
    for id in [[7; 16], [8; 16]] {
        let log = format!(
            "unit/namespace/reservations/{}/{}",
            ns.cohort(epoch),
            uuid::Uuid::from_bytes(id).simple()
        );
        let key = ns.address(Kind::Value, epoch, id);
        reserve(
            &v,
            &server,
            &log,
            &Reservation {
                epoch,
                members: vec![member(&key, b"pending")],
            },
        );
    }
    let before = ns.gc_root().await.unwrap().1;
    let fresh = v.collect_orphans(true).await.unwrap();
    assert_eq!(fresh.expired_logs, 0);
    assert!(fresh.logs > 1);
    assert_eq!(ns.collect_orphans(false, 1).await.unwrap().logs, fresh.logs);
    assert_eq!(before, ns.gc_root().await.unwrap().1);

    let (pack, _spill, log) = orphan_keys(&v);
    let (pack, log) = (pack.as_str(), log.as_str());
    if v.store.namespace_store().unwrap().current_epoch() == 1 {
        close(&v).await;
        v.collect_orphans(true).await.unwrap();
    }
    let before = ns.gc_root().await.unwrap().1;
    abandoned_batch(&v, &server);
    server.state.list_page_size.store(1, Ordering::SeqCst);
    let report = v.collect_orphans(false).await.unwrap();
    assert_eq!((report.expired_logs, report.absent), (1, 1));
    assert_eq!((report.candidate_objects, report.candidate_logs), (1, 1));
    assert_eq!(before, ns.gc_root().await.unwrap().1);
    assert!(exists(&server, log) && exists(&server, pack));

    server.state.deny_delete.store(true, Ordering::SeqCst);
    assert!(v.collect_orphans(true).await.is_err());
    assert!(ns.gc_root().await.unwrap().0.gc.current_epoch > 1);
    assert!(exists(&server, log) && exists(&server, pack));
    server.state.deny_delete.store(false, Ordering::SeqCst);
    let retry = v.collect_orphans(true).await.unwrap();
    assert_eq!((retry.deleted_objects, retry.deleted_logs), (1, 1));
    assert!(!exists(&server, pack) && !exists(&server, log));
    assert_eq!(v.collect_orphans(true).await.unwrap().expired_logs, 0);
}

#[tokio::test]
async fn committed_delta_preserves_pages_and_pack_and_hands_off_its_log() {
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
    let (_, spill, _) = orphan_keys(&v);
    let spill = spill.as_str();
    let mut head_log = None;
    for key in keys {
        let mut batch = ns.get_reservation(&key).await.unwrap();
        // Replace fixture timestamps to avoid waiting out the upload window.
        batch.epoch = 1;
        if batch.members.iter().any(|m| m.key == head) {
            head_log = Some(key.clone());
            batch.members.push(member(spill, b"unused"));
            put(&server, spill, b"unused");
        }
        reserve(&v, &server, &key, &batch);
    }
    let head_log = head_log.unwrap();
    close(&v).await;
    let report = v.collect_orphans(true).await.unwrap();
    assert!(report.adopted >= 2 && report.marked >= 1);
    assert_eq!(report.deleted_objects, 1);
    assert!(!exists(&server, spill));
    assert!(exists(&server, &head) && !exists(&server, &head_log));
    let loaded = v.load(file.base.body.id).await.unwrap();
    let mut fresh = v.file(loaded, &server.cache).unwrap();
    assert_eq!(fresh.read(0, 8192).await.unwrap(), vec![9; 8192]);
}

#[tokio::test]
async fn bad_reservations_collision_and_over_budget_inventory_fail_closed() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(64 * 1024).await;
    let ns = v.store.namespace_store().unwrap();
    let (pack, spill, log) = orphan_keys(&v);
    let (pack, spill, log) = (pack.as_str(), spill.as_str(), log.as_str());
    close(&v).await;
    v.collect_orphans(true).await.unwrap();
    abandoned_batch(&v, &server);
    let before = ns.gc_root().await.unwrap().1;
    let paused = ns.collect_orphans(true, 1).await.unwrap();
    assert_eq!(paused.budget_min_members, Some(2));
    assert!(exists(&server, pack) && exists(&server, log));
    assert_eq!(ns.collect_orphans(true, 1).await.unwrap().epoch, None);
    put(&server, log, b"invalid envelope");
    assert!(v.collect_orphans(true).await.is_err());
    assert_eq!(ns.gc_root().await.unwrap().1, before);
    abandoned_batch(&v, &server);
    for bytes in [b"others".as_slice(), b"longer ciphertext"] {
        put(&server, pack, bytes);
        put(&server, spill, b"never uploaded");
        let result = v.collect_orphans(true).await.unwrap();
        assert_eq!(
            (
                result.mismatched,
                result.deleted_objects,
                result.deleted_logs
            ),
            (1, 1, 0)
        );
        assert!(exists(&server, log) && exists(&server, pack) && !exists(&server, spill));
        expire_mismatch_delay(&v, &server).await;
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
    let (pack, _spill, log) = orphan_keys(&v);
    let (pack, log) = (pack.as_str(), log.as_str());
    if v.store.namespace_store().unwrap().current_epoch() == 1 {
        close(&v).await;
        v.collect_orphans(true).await.unwrap();
    }
    abandoned_batch(&v, &server);
    *server.state.block_get.lock().unwrap() = Some(pack.into());
    let peer = v.clone();
    let sweep = tokio::spawn(async move { peer.collect_orphans(true).await });
    wait_for(|| server.state.get_started.load(Ordering::SeqCst) > 0).await;
    for i in 0..4 {
        v.create(v.root, &format!("ordinary{i}"), FILE)
            .await
            .unwrap();
    }
    // A concurrent probe can also close a newer epoch while marking.
    v.store.namespace_store().unwrap().tick_epoch().await;
    server.release();
    let report = sweep.await.unwrap().unwrap();
    assert!(!report.deferred);
    assert_eq!((report.deleted_objects, report.deleted_logs), (1, 1));
    assert!(!exists(&server, log) && !exists(&server, pack));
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
    let (pack, _spill, log) = orphan_keys(&v);
    let (pack, log) = (pack.as_str(), log.as_str());
    if v.store.namespace_store().unwrap().current_epoch() == 1 {
        close(&v).await;
        v.collect_orphans(true).await.unwrap();
    }
    abandoned_batch(&v, &server);
    *server.state.block_get.lock().unwrap() = Some(pack.into());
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
    assert!(exists(&server, log) && exists(&server, pack));
    ns.gc_finish_idle(&captured).await.unwrap();
    assert_eq!(v.collect_orphans(true).await.unwrap().deleted_objects, 1);
}

#[tokio::test]
async fn reservation_cannot_extend_an_epoch_by_relogging_an_old_key() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(64 * 1024).await;
    let ns = v.store.namespace_store().unwrap();
    let (pack, _, _) = orphan_keys(&v);
    let key = format!(
        "unit/namespace/reservations/{}/{}",
        ns.cohort(2),
        "b".repeat(32)
    );
    reserve(
        &v,
        &server,
        &key,
        &Reservation {
            epoch: 2,
            members: vec![member(&pack, b"x")],
        },
    );
    assert!(ns.get_reservation(&key).await.is_err());
}

#[tokio::test]
async fn active_index_pages_handoff_to_gc_then_retire() {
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
    close(&v).await;
    let report = v.collect_orphans(true).await.unwrap();
    assert!(report.marked >= 1);
    assert!(exists(&server, &indexes[0]));
    v.create(v.root, "new", FILE).await.unwrap();
    v.collect_garbage_online_with_options(options)
        .await
        .unwrap();
    close(&v).await;
    let report = v.collect_orphans(true).await.unwrap();
    assert!(report.deleted_logs > 0);
    assert!(!exists(&server, &indexes[0]));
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
    let (pack, _spill, log) = orphan_keys(&v);
    let (pack, log) = (pack.as_str(), log.as_str());
    if v.store.namespace_store().unwrap().current_epoch() == 1 {
        close(&v).await;
        v.collect_orphans(true).await.unwrap();
    }
    abandoned_batch(&v, &server);
    server.state.deny_delete.store(true, Ordering::SeqCst);
    assert!(v.collect_garbage_online(true).await.is_err());
    let ns = v.store.namespace_store().unwrap();
    let (_, etag) = ns.gc_root().await.unwrap();
    assert!(ns.gc_register().await.unwrap().0.pending.is_some());
    assert!(v.collect_orphans(true).await.unwrap().deferred);
    assert_eq!(ns.gc_root().await.unwrap().1, etag);
    assert!(exists(&server, log) && exists(&server, pack));

    server.state.deny_delete.store(false, Ordering::SeqCst);
    let worker = v.start_background_gc().unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(20), async {
        while worker.completed_rounds() == 0 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    assert!(!exists(&server, pack) && !exists(&server, log));
    assert!(ns.gc_register().await.unwrap().0.pending.is_none());
}

#[tokio::test]
async fn mismatch_preserves_evidence_without_blocking_subsequent_epochs() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(65536).await;
    let ns = v.store.namespace_store().unwrap();
    abandoned_batch(&v, &server);
    let (pack, _, log) = orphan_keys(&v);
    put(&server, &pack, b"different");
    ns.tick_epoch().await;
    let newer = ns.new_pack_id(false).unwrap();
    let key = ns.pack_name(newer);
    ns.put_data(&key, vec![1], None).await.unwrap();
    ns.close_uploads().await;
    let preview = v.collect_orphans(false).await.unwrap();
    assert!(preview.more_epochs);
    assert_eq!(preview.mismatched, 1);
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 0);
    let first = v.collect_orphans(true).await.unwrap();
    assert_eq!(
        (first.epoch, first.cleaned_epoch, first.more_epochs),
        (Some(1), 1, true)
    );
    assert_eq!(first.deferred_epochs.len(), 1);
    assert_eq!(first.deferred_epochs[0].epoch, 1);
    assert!(matches!(
        first.deferred_epochs[0].reason,
        Deferral::Mismatch { failures: 1, .. }
    ));
    assert!(exists(&server, &pack) && exists(&server, &log));
    let peer = ns.with_empty_caches();
    let next = peer.collect_orphans(true, 1000).await.unwrap();
    assert_eq!((next.epoch, next.cleaned_epoch), (Some(2), 2));
    assert_eq!(next.deferred_epochs, first.deferred_epochs);
    assert!(!exists(&server, &key));
    assert!(exists(&server, &pack) && exists(&server, &log));
    // A fresh collector sees the persisted delay and reads no body, even
    // when the retained log temporarily cannot be authenticated.
    let saved = server.state.objects.lock().unwrap()[&log].clone();
    put(&server, &log, b"unreadable");
    let waiting = peer.collect_orphans(true, 1000).await.unwrap();
    assert_eq!(waiting.epoch, None);
    assert_eq!(waiting.deferred_epochs, first.deferred_epochs);
    server
        .state
        .objects
        .lock()
        .unwrap()
        .insert(log.clone(), saved);
    expire_mismatch_delay(&v, &server).await;
    let again = peer.collect_orphans(true, 1000).await.unwrap();
    assert!(matches!(
        again.deferred_epochs[0].reason,
        Deferral::Mismatch { failures: 2, .. }
    ));
    expire_mismatch_delay(&v, &server).await;
    // Once the original bytes are restored, retry that epoch and clear G.
    put(&server, &pack, b"orphan");
    let retry = peer.collect_orphans(true, 1000).await.unwrap();
    assert_eq!(retry.epoch, Some(1));
    assert!(retry.deferred_epochs.is_empty());
    let g = ns.gc_register().await.unwrap().0;
    assert!(g.deferred_epochs.is_empty());
    assert_eq!(g.cleaned_epoch, 2);
    assert!(!exists(&server, &pack) && !exists(&server, &log));
}

#[tokio::test]
async fn orphan_backlog_requests_another_burst_and_accepts_already_deleted_members() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(65536).await;
    let ns = v.store.namespace_store().unwrap();
    let mut keys = vec![];
    for _ in 0..10 {
        let key = ns.pack_name(ns.new_pack_id(false).unwrap());
        ns.put_data(&key, vec![1], None).await.unwrap();
        keys.push(key);
        ns.tick_epoch().await;
    }
    ns.tick_epoch().await;
    // Model a completed deletion queue beating the orphan sweep.
    server.state.objects.lock().unwrap().remove(&keys[0]);
    assert!(v.background_orphans().await.unwrap());
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 8);
    assert!(exists(&server, &keys[8]));
    assert!(!v.background_orphans().await.unwrap());
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 10);
    assert!(keys.iter().all(|key| !exists(&server, key)));
}

#[tokio::test]
async fn mounted_probe_wakes_on_reservations_and_coalesces_writes() {
    let server = Server::new();
    let (v, _) = server.file_with_single_record_packs(65536).await;
    let ns = v.store.namespace_store().unwrap();
    let reads = || server.state.root_gets.load(Ordering::SeqCst);
    let before = reads();
    let _worker = v.start_background_gc().unwrap().unwrap();
    for _ in 0..3 {
        let key = ns.pack_name(ns.new_pack_id(false).unwrap());
        ns.put_data(&key, vec![1], None).await.unwrap();
    }
    wait_for(|| reads() > before).await;
    assert_eq!(reads() - before, 1);
}
