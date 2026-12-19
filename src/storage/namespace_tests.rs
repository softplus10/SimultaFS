use super::namespace::*;
use super::{
    BoxFuture, ObjectStore,
    s3::{ConnectionError, ListedObject, ObjectPage, PutResult, StoredObject},
};
use crate::{
    crypto::{SecretKey, encryption},
    format::namespace as wire,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
type Result<T> = std::result::Result<T, ConnectionError>;
#[derive(Default)]
struct Memory {
    objects: Mutex<BTreeMap<String, StoredObject>>,
    serial: AtomicU64,
    gets: AtomicU64,
    history_gets: AtomicU64,
    page_read_delay_ms: AtomicU64,
    lists: AtomicU64,
    virtual_objects: AtomicU64,
    virtual_hidden: AtomicBool,
    virtual_deletes: AtomicU64,
    root_replacement: Mutex<Option<Vec<u8>>>,
    reject_root: AtomicBool,
    lose_root: AtomicBool,
    root_gate: Mutex<Option<(Arc<tokio::sync::Barrier>, usize)>>,
    page_gate: Mutex<Option<(Arc<tokio::sync::Barrier>, usize)>>,
    reject_page: AtomicBool,
    value_gate: Mutex<Option<Arc<tokio::sync::Barrier>>>,
    reject_value: AtomicBool,
    reject_reservation: AtomicBool,
    collide_history: AtomicBool,
    ambiguous_conflict: AtomicBool,
    forced_root_conflicts: AtomicU64,
    root_reads: AtomicU64,
    fence_on_root_read: Mutex<Option<(u64, NamespaceStore)>>,
}
impl ObjectStore for Memory {
    fn root_cas_conflicts_are_definitive(&self) -> bool {
        !self.ambiguous_conflict.load(Ordering::SeqCst)
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        Box::pin(async move {
            self.gets.fetch_add(1, Ordering::SeqCst);
            if key.ends_with("/namespace/root") {
                let n = self.root_reads.fetch_add(1, Ordering::SeqCst) + 1;
                let fence = {
                    let mut gate = self.fence_on_root_read.lock().unwrap();
                    if gate.as_ref().is_some_and(|(target, _)| *target == n) {
                        gate.take().map(|(_, ns)| ns)
                    } else {
                        None
                    }
                };
                if let Some(ns) = fence {
                    ns.gc_begin().await?;
                }
            }
            let label = test_key(key);
            if label.contains("/namespace/history/") {
                self.history_gets.fetch_add(1, Ordering::Relaxed);
            }
            if label.contains("/namespace/pages/") {
                let delay = self.page_read_delay_ms.load(Ordering::SeqCst);
                if delay > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                }
            }
            let value = self.objects.lock().unwrap().get(key).cloned();
            if value.as_ref().is_some_and(|v| v.bytes.len() > limit) {
                return Err("read limit".into());
            }
            Ok(value)
        })
    }
    fn put<'a>(
        &'a self,
        key: &'a str,
        bytes: Vec<u8>,
        expected: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult>> {
        Box::pin(async move {
            let root = key.ends_with("namespace/root");
            if key.contains("/namespace/reservations/")
                && self.reject_reservation.load(Ordering::SeqCst)
            {
                return Err("injected reservation failure".into());
            }
            if test_key(key).contains("/namespace/objects/") {
                if self.reject_value.swap(false, Ordering::SeqCst) {
                    return Err("injected revision failure".into());
                }
                let gate = self.value_gate.lock().unwrap().take();
                if let Some(gate) = gate {
                    gate.wait().await;
                }
            }
            if test_key(key).contains("/namespace/pages/") {
                if self.reject_page.swap(false, Ordering::SeqCst) {
                    return Err("injected page failure".into());
                }
                let gate = {
                    let mut gate = self.page_gate.lock().unwrap();
                    gate.as_mut().and_then(|(barrier, left)| {
                        if *left == 0 {
                            None
                        } else {
                            *left -= 1;
                            Some(barrier.clone())
                        }
                    })
                };
                if let Some(gate) = gate {
                    gate.wait().await;
                }
            }

            let gate = if root {
                let mut gate = self.root_gate.lock().unwrap();
                gate.as_mut().and_then(|(barrier, left)| {
                    if *left == 0 {
                        None
                    } else {
                        *left -= 1;
                        Some(barrier.clone())
                    }
                })
            } else {
                None
            };
            if let Some(gate) = gate {
                gate.wait().await;
            }
            if root && self.reject_root.swap(false, Ordering::SeqCst) {
                return Err("injected root failure".into());
            }
            let mut objects = self.objects.lock().unwrap();
            if test_key(key).contains("/namespace/history/")
                && self.collide_history.swap(false, Ordering::SeqCst)
            {
                objects.insert(
                    key.to_owned(),
                    StoredObject {
                        bytes: vec![17],
                        etag: "existing".into(),
                    },
                );
            }
            if objects.get(key).map(|v| v.etag.as_str()) != expected {
                return Ok(PutResult::Conflict);
            }
            let etag = format!("\"{}\"", self.serial.fetch_add(1, Ordering::SeqCst));
            if root && self.forced_root_conflicts.load(Ordering::SeqCst) > 0 {
                self.forced_root_conflicts.fetch_sub(1, Ordering::SeqCst);
                objects.get_mut(key).unwrap().etag = etag;
                return Ok(PutResult::Conflict);
            }
            if root && let Some(replacement) = self.root_replacement.lock().unwrap().take() {
                objects.insert(
                    key.into(),
                    StoredObject {
                        bytes: replacement,
                        etag,
                    },
                );
                return Ok(PutResult::Conflict);
            }
            objects.insert(
                key.into(),
                StoredObject {
                    bytes,
                    etag: etag.clone(),
                },
            );
            if root && self.lose_root.swap(false, Ordering::SeqCst) {
                return Err("injected lost response".into());
            }
            Ok(PutResult::Applied(etag))
        })
    }
    fn get_data_range<'a>(
        &'a self,
        _: &'a str,
        _: u64,
        _: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        Box::pin(async { Err("unused".into()) })
    }
    fn head_etag<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            self.objects
                .lock()
                .unwrap()
                .get(key)
                .map(|o| o.etag.clone())
                .ok_or_else(|| "missing".into())
        })
    }
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.objects.lock().unwrap().remove(key);
            Ok(())
        })
    }
    fn delete_checked<'a>(&'a self, key: &'a str, etag: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if self.virtual_hidden.load(Ordering::SeqCst)
                && key.starts_with("unit/namespace/old")
                && etag == "tag"
            {
                self.virtual_deletes.fetch_add(1, Ordering::SeqCst);
                // Offset pagination would now shorten subsequent pages.
                self.virtual_objects.fetch_sub(1, Ordering::SeqCst);
                return Ok(());
            }
            let mut objects = self.objects.lock().unwrap();
            if objects.get(key).is_some_and(|o| o.etag != etag) {
                return Err("delete conflict".into());
            }
            objects.remove(key);
            Ok(())
        })
    }
    fn list_page<'a>(
        &'a self,
        prefix: &'a str,
        continuation: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        Box::pin(async move {
            self.lists.fetch_add(1, Ordering::SeqCst);
            let count = self.virtual_objects.load(Ordering::SeqCst) as usize;
            if count != 0 {
                let start = continuation.map_or(0, |s| s.parse::<usize>().unwrap());
                let end = (start + 1000).min(count);
                let folder = if self.virtual_hidden.load(Ordering::SeqCst) {
                    "namespace/old"
                } else {
                    "packs/old"
                };
                return Ok(ObjectPage {
                    objects: (start..end)
                        .map(|i| ListedObject {
                            key: if prefix.contains("/reservations/") {
                                format!("{prefix}{i:032x}")
                            } else {
                                format!("unit/{folder}{i}")
                            },
                            etag: "tag".into(),
                            size: 1,
                        })
                        .collect(),
                    next: (end < count).then(|| end.to_string()),
                });
            }
            Ok(ObjectPage {
                objects: self
                    .objects
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(k, _)| k.starts_with(prefix))
                    .map(|(k, v)| ListedObject {
                        key: k.clone(),
                        etag: v.etag.clone(),
                        size: v.bytes.len() as u64,
                    })
                    .collect(),
                next: None,
            })
        })
    }
}
async fn setup() -> (Arc<Memory>, NamespaceStore) {
    let m = Arc::new(Memory::default());
    let n = NamespaceStore::new(
        m.clone(),
        "unit/".into(),
        [1; 16],
        SecretKey::from_bytes([2; 32]),
        encryption::algorithm(1).unwrap(),
    );
    n.initialize().await.unwrap();
    (m, n)
}
async fn bytes(store: &dyn ObjectStore, key: &str) -> Option<Vec<u8>> {
    store
        .get(key, wire::MAX_PAGE)
        .await
        .unwrap()
        .map(|o| o.bytes)
}

#[tokio::test]
async fn multiple_objects_publish_together_and_old_snapshots_remain_coherent() {
    let (_, n) = setup().await;
    let old = n.begin().await.unwrap();
    let t = n.begin().await.unwrap();
    t.put("unit/parent", vec![1], None).await.unwrap();
    t.put("unit/child", vec![2], None).await.unwrap();
    assert!(bytes(&n, "unit/parent").await.is_none());
    assert!(bytes(&n, "unit/child").await.is_none());
    assert!(n.commit(&t).await.unwrap());
    assert_eq!(bytes(&n, "unit/parent").await, Some(vec![1]));
    assert_eq!(bytes(&n, "unit/child").await, Some(vec![2]));
    assert!(bytes(old.as_ref(), "unit/parent").await.is_none());
    assert!(bytes(old.as_ref(), "unit/child").await.is_none());
    assert_eq!(n.metrics().commits, 1);
}
#[tokio::test]
async fn failed_root_publish_leaves_no_partial_metadata_and_offline_sweep_reclaims_preparations() {
    let (m, n) = setup().await;
    let t = n.begin().await.unwrap();
    t.put("unit/parent", vec![1], None).await.unwrap();
    t.put("unit/child", vec![2], None).await.unwrap();
    m.reject_root.store(true, Ordering::SeqCst);
    assert!(n.commit(&t).await.is_err());
    assert!(bytes(&n, "unit/parent").await.is_none());
    assert!(bytes(&n, "unit/child").await.is_none());
    let logs = reservation_keys(&m);
    assert!(!logs.is_empty());
    assert_eq!(
        n.sweep_versions(&[], None, 100_000).await.unwrap(),
        2 + logs.len()
    );
    let objects = m.objects.lock().unwrap();
    assert_eq!(objects.len(), 2);
    assert!(objects.contains_key("unit/namespace/gc-root"));
    assert!(objects.contains_key("unit/namespace/root"));
}
#[tokio::test]
async fn lost_root_response_resolves_via_authenticated_commit_receipt() {
    let (m, n) = setup().await;
    let t = n.begin().await.unwrap();
    t.put("unit/a", vec![1], None).await.unwrap();
    m.lose_root.store(true, Ordering::SeqCst);
    assert!(n.commit(&t).await.unwrap());
    assert_eq!(bytes(&n, "unit/a").await, Some(vec![1]));
}
#[tokio::test]
async fn unrelated_root_winner_rebases_but_negative_reads_and_aba_invalidate_transaction() {
    let (_, n) = setup().await;
    let a = n.begin().await.unwrap();
    let b = n.begin().await.unwrap();
    a.put("unit/a", vec![1], None).await.unwrap();
    b.put("unit/b", vec![2], None).await.unwrap();
    assert!(n.commit(&a).await.unwrap());
    assert!(n.commit(&b).await.unwrap());
    assert_eq!(n.metrics().rebases, 1);
    let negative = n.begin().await.unwrap();
    assert!(bytes(negative.as_ref(), "unit/missing").await.is_none());
    negative.put("unit/c", vec![3], None).await.unwrap();
    n.put("unit/missing", vec![4], None).await.unwrap();
    assert!(!n.commit(&negative).await.unwrap());
    assert!(bytes(&n, "unit/c").await.is_none());
    let stale = n.begin().await.unwrap();
    let first = stale.get("unit/a", 1024).await.unwrap().unwrap();
    stale.put("unit/c", vec![3], None).await.unwrap();
    n.put("unit/a", vec![1], Some(&first.etag)).await.unwrap();
    assert!(!n.commit(&stale).await.unwrap());
}
#[tokio::test]
async fn btree_splits_path_copies_and_deletes_preserve_all_other_values() {
    let (_, n) = setup().await;
    let t = n.begin().await.unwrap();
    for i in 0..180 {
        t.put(&format!("unit/k{i:04}"), vec![(i % 256) as u8], None)
            .await
            .unwrap();
    }
    assert!(n.commit(&t).await.unwrap());
    let old = n.begin().await.unwrap();
    let t = n.begin().await.unwrap();
    for i in 0..90 {
        t.delete(&format!("unit/k{i:04}")).await.unwrap();
    }
    assert!(n.commit(&t).await.unwrap());
    for i in 0..180 {
        let k = format!("unit/k{i:04}");
        assert_eq!(
            bytes(&n, &k).await,
            if i < 90 {
                None
            } else {
                Some(vec![(i % 256) as u8])
            }
        );
        assert!(bytes(old.as_ref(), &k).await.is_some());
    }
    assert!(n.sweep_versions(&[], None, 100_000).await.unwrap() > 0);
    for i in 90..180 {
        assert!(bytes(&n, &format!("unit/k{i:04}")).await.is_some());
    }
}
#[tokio::test]
async fn root_and_page_encryption_bind_filesystem_key_and_physical_name() {
    let (m, n) = setup().await;
    n.put("unit/a", vec![1], None).await.unwrap();
    let wrong = NamespaceStore::new(
        m.clone(),
        "unit/".into(),
        [9; 16],
        SecretKey::from_bytes([2; 32]),
        encryption::algorithm(1).unwrap(),
    );
    assert!(wrong.begin().await.is_err());
    {
        let mut objects = m.objects.lock().unwrap();
        let root = objects.get_mut("unit/namespace/root").unwrap();
        let last = root.bytes.len() - 1;
        root.bytes[last] ^= 1;
    }
    assert!(n.begin().await.is_err());
}

#[tokio::test]
async fn a_stale_first_cas_rebases_disjoint_work_and_reuses_preparations() {
    let (m, n) = setup().await;
    let seed = n.begin().await.unwrap();
    for i in 0..160 {
        seed.put(&format!("unit/k{i:04}"), vec![0], None)
            .await
            .unwrap();
    }
    assert!(n.commit(&seed).await.unwrap());
    let first = "k0000";
    let second = "k0159".to_owned();
    let a = n.begin().await.unwrap();
    let b = n.begin().await.unwrap();
    let ka = format!("unit/{first}");
    let kb = format!("unit/{second}");
    let ea = a.head_etag(&ka).await.unwrap();
    let eb = b.head_etag(&kb).await.unwrap();
    a.put(&ka, vec![1], Some(&ea)).await.unwrap();
    b.put(&kb, vec![2], Some(&eb)).await.unwrap();
    assert!(n.commit(&a).await.unwrap());
    let pages = || {
        m.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| test_key(k).contains("/namespace/pages/"))
            .count()
    };
    let before = pages();
    assert!(n.commit(&b).await.unwrap());
    // The stale attempt uploads a leaf/root pair; rebase reuses the private
    // leaf and uploads just the new root page. Its revision is also reused.
    assert_eq!(pages() - before, 3);
    assert_eq!(bytes(&n, &ka).await, Some(vec![1]));
    assert_eq!(bytes(&n, &kb).await, Some(vec![2]));
    assert_eq!(n.metrics().rebases, 1);

    // Force both clients past preparation before either root PUT.
    // A real CAS loser must reuse its revision and unchanged private leaf.
    let a = n.begin().await.unwrap();
    let b = n.begin().await.unwrap();
    let ea = a.head_etag(&ka).await.unwrap();
    let eb = b.head_etag(&kb).await.unwrap();
    a.put(&ka, vec![3], Some(&ea)).await.unwrap();
    b.put(&kb, vec![4], Some(&eb)).await.unwrap();
    *m.root_gate.lock().unwrap() = Some((Arc::new(tokio::sync::Barrier::new(2)), 2));
    let before = pages();
    let revisions = || {
        m.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| test_key(k).contains("/namespace/objects/"))
            .count()
    };
    let before_revisions = revisions();
    let (ra, rb) = tokio::join!(n.commit(&a), n.commit(&b));
    assert!(ra.unwrap() && rb.unwrap());
    assert_eq!(
        pages() - before,
        5,
        "two leaf/root pairs plus one rebased root"
    );
    assert_eq!(
        revisions() - before_revisions,
        0,
        "embedded revisions never upload external duplicates, including after CAS failure"
    );
    assert_eq!(n.metrics().cas_conflicts, 2);
    assert_eq!(bytes(&n, &ka).await, Some(vec![3]));
    assert_eq!(bytes(&n, &kb).await, Some(vec![4]));
}

#[tokio::test]
async fn immutable_cache_reuses_ciphertext_but_refreshes_root_and_honors_limits() {
    let (m, n) = setup().await;
    n.put("unit/a", vec![1, 2], None).await.unwrap();
    let reader = n.with_empty_caches();
    assert_eq!(bytes(&reader, "unit/a").await, Some(vec![1, 2]));
    let before = m.gets.load(Ordering::SeqCst);
    assert_eq!(bytes(&reader, "unit/a").await, Some(vec![1, 2]));
    assert_eq!(m.gets.load(Ordering::SeqCst) - before, 1, "only root GET");
    assert!(reader.get("unit/a", 1).await.is_err());
    let pinned = reader.begin().await.unwrap();
    let etag = n.head_etag("unit/a").await.unwrap();
    n.put("unit/a", vec![3], Some(&etag)).await.unwrap();
    assert_eq!(bytes(&reader, "unit/a").await, Some(vec![3]));
    assert_eq!(bytes(pinned.as_ref(), "unit/a").await, Some(vec![1, 2]));
}

#[tokio::test]
async fn a_stale_read_set_cannot_publish_its_preparations() {
    let (m, n) = setup().await;
    n.put("unit/parent", vec![0], None).await.unwrap();
    let stale = n.begin().await.unwrap();
    let parent = stale.get("unit/parent", 1024).await.unwrap().unwrap();
    stale
        .put("unit/parent", vec![1], Some(&parent.etag))
        .await
        .unwrap();
    stale.put("unit/child", vec![2], None).await.unwrap();
    n.put("unit/parent", vec![3], Some(&parent.etag))
        .await
        .unwrap();
    let before = m.serial.load(Ordering::SeqCst);
    assert!(!n.commit(&stale).await.unwrap());
    assert!(m.serial.load(Ordering::SeqCst) > before);
    assert!(bytes(&n, "unit/child").await.is_none());
    assert_eq!(bytes(&n, "unit/parent").await, Some(vec![3]));
    assert_eq!(n.metrics().cas_conflicts, 1);
    assert_eq!(n.metrics().read_conflicts, 1);
}

#[tokio::test]
async fn long_preparation_does_not_spend_receipt_history_before_the_first_put() {
    let (m, n) = setup().await;
    let long = n.begin().await.unwrap();
    long.put("unit/long", vec![1], None).await.unwrap();
    for i in 0..300 {
        n.put(&format!("unit/unrelated-{i}"), vec![0], None)
            .await
            .unwrap();
    }
    let winner = n.begin().await.unwrap();
    winner.put("unit/winner", vec![2], None).await.unwrap();
    *m.root_gate.lock().unwrap() = Some((Arc::new(tokio::sync::Barrier::new(2)), 2));
    let (a, b) = tokio::join!(n.commit(&long), n.commit(&winner));
    assert!(a.unwrap() && b.unwrap());
    // The old transaction always loses its first CAS. Its rebased retry can
    // also race with the other publisher, depending on task scheduling.
    assert!((1..=2).contains(&n.metrics().cas_conflicts));
    assert_eq!(bytes(&n, "unit/long").await, Some(vec![1]));
    assert_eq!(bytes(&n, "unit/winner").await, Some(vec![2]));
}

#[tokio::test]
async fn an_unresolved_put_still_fails_closed_after_its_receipt_window_expires() {
    let (m, n) = setup().await;
    let t = n.begin().await.unwrap();
    t.put("unit/a", vec![1], None).await.unwrap();
    // Observations match either 257 competing commits, or an applied request
    // followed by 256 commits that removed its receipt. Automatic replay is unsafe.
    let root = crate::format::namespace::Root {
        generation: 257,
        tree: None,
        recent: (1u128..=256).map(|v| (1, v.to_le_bytes())).collect(),
        gc: n.gc_root().await.unwrap().0.gc,
        flock_leases: Vec::new(),
    };
    let bytes = crate::format::namespace::seal(
        &SecretKey::from_bytes([2; 32]),
        &[1; 16],
        "unit/namespace/root",
        &encryption::algorithm(1).unwrap(),
        &root.encode().unwrap(),
        true,
    )
    .unwrap();
    m.ambiguous_conflict.store(true, Ordering::SeqCst);
    *m.root_replacement.lock().unwrap() = Some(bytes);
    let error = n.commit(&t).await.unwrap_err();
    assert!(error.to_string().contains("exceeds retained history"));
    assert_eq!(n.metrics().cas_conflicts, 1);
    assert_eq!(n.metrics().commits, 0);
}

#[tokio::test]
async fn cancelled_temporary_keys_free_write_slots_but_retain_negative_reads() {
    let (_, n) = setup().await;
    let t = n.begin().await.unwrap();
    for i in 0..1500 {
        let key = format!("unit/temp-{i}");
        t.put(&key, vec![1], None).await.unwrap();
        t.delete(&key).await.unwrap();
    }
    t.put("unit/result", vec![2], None).await.unwrap();
    n.put("unit/temp-0", vec![3], None).await.unwrap();
    assert!(!n.commit(&t).await.unwrap());
    assert!(bytes(&n, "unit/result").await.is_none());
    let empty = n.begin().await.unwrap();
    empty.delete("unit/absent").await.unwrap();
    let before = n.metrics().commits;
    assert!(n.commit(&empty).await.unwrap());
    assert_eq!(
        n.metrics().commits,
        before,
        "a pure no-op does not publish a new root"
    );
}

#[tokio::test]
async fn virtual_inventory_enforces_the_caller_budget_before_reading_all_backend_pages() {
    let (m, n) = setup().await;
    m.virtual_objects.store(10_000, Ordering::SeqCst);
    let t = n.begin().await.unwrap();
    assert!(t.list_page_limited("unit/", None, 3).await.is_err());
    assert_eq!(m.lists.load(Ordering::SeqCst), 1);
    assert!(n.list_page_limited("unit/", None, 3).await.is_err());
    assert_eq!(m.lists.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn retired_physical_revisions_do_not_consume_the_logical_inventory_budget() {
    let (m, n) = setup().await;
    m.virtual_objects.store(101_000, Ordering::SeqCst);
    m.virtual_hidden.store(true, Ordering::SeqCst);
    let t = n.begin().await.unwrap();
    assert!(
        t.list_page_limited("unit/", None, 3)
            .await
            .unwrap()
            .objects
            .is_empty()
    );
    // This fixture is a flat-only provider. Native S3 prunes the subtree outright.
    assert_eq!(m.lists.load(Ordering::SeqCst), 101);
}

#[tokio::test]
async fn staged_replacements_apply_deletions_before_checking_the_inventory_budget() {
    let (_, n) = setup().await;
    n.put("unit/z", vec![1], None).await.unwrap();
    let t = n.begin().await.unwrap();
    t.delete("unit/z").await.unwrap();
    t.put("unit/a", vec![2], None).await.unwrap();
    let page = t.list_page_limited("unit/", None, 1).await.unwrap();
    assert_eq!(page.objects.len(), 1);
    assert_eq!(page.objects[0].key, "unit/a");
}

#[tokio::test]
async fn sweep_rejects_a_shared_page_before_listing_or_deleting_candidates() {
    let (m, n) = setup().await;
    let key = "a".to_owned();
    let leaf = wire::Page::Leaf(vec![wire::Entry {
        key,
        inline: Vec::new(),
        value: wire::Reference {
            attempt: None,
            epoch: 1,
            id: [9; 16],
            len: 1,
        },
    }]);
    let mut references = Vec::new();
    for (id, page) in [([3; 16], leaf)] {
        let plain = page.encode().unwrap();
        let reference = wire::Reference {
            attempt: None,
            epoch: 1,
            id,
            len: plain.len() as u32,
        };
        let name = n.page_key(&reference);
        let sealed = wire::seal(
            &SecretKey::from_bytes([2; 32]),
            &[1; 16],
            &name,
            &encryption::algorithm(1).unwrap(),
            &plain,
            false,
        )
        .unwrap();
        m.put(&name, sealed, None).await.unwrap();
        references.push(reference);
    }
    let branch = wire::Page::Branch(vec![
        wire::Child {
            first: "a".into(),
            last: "a".into(),
            height: 0,
            page: references[0].clone(),
        },
        wire::Child {
            first: "c".into(),
            last: "c".into(),
            height: 0,
            page: references[0].clone(),
        },
    ]);
    let plain = branch.encode().unwrap();
    let reference = wire::Reference {
        attempt: None,
        epoch: 1,
        id: [4; 16],
        len: plain.len() as u32,
    };
    let name = n.page_key(&reference);
    let sealed = wire::seal(
        &SecretKey::from_bytes([2; 32]),
        &[1; 16],
        &name,
        &encryption::algorithm(1).unwrap(),
        &plain,
        false,
    )
    .unwrap();
    m.put(&name, sealed, None).await.unwrap();
    let root = wire::Root {
        generation: 0,
        tree: Some(reference),
        recent: vec![],
        gc: Default::default(),
        flock_leases: Vec::new(),
    };
    let bytes = wire::seal(
        &SecretKey::from_bytes([2; 32]),
        &[1; 16],
        "unit/namespace/root",
        &encryption::algorithm(1).unwrap(),
        &root.encode().unwrap(),
        true,
    )
    .unwrap();
    let etag = m.head_etag("unit/namespace/root").await.unwrap();
    m.put("unit/namespace/root", bytes, Some(&etag))
        .await
        .unwrap();
    let before = m.objects.lock().unwrap().len();
    let error = n.sweep_versions(&[], None, 100_000).await.unwrap_err();
    assert!(
        error.to_string().contains("repeated page") || error.to_string().contains("range mismatch")
    );
    assert_eq!(m.lists.load(Ordering::SeqCst), 0);
    assert_eq!(m.objects.lock().unwrap().len(), before);
}

#[tokio::test]
async fn sweep_validates_shared_root_references_and_catalog_root_guard_before_deletion() {
    let (memory, namespace) = setup().await;
    namespace.put("unit/key", vec![1], None).await.unwrap();
    let transaction = namespace.begin().await.unwrap();
    let mut reference = transaction.capture_tree().unwrap();
    reference.len += 1;
    let before = memory.objects.lock().unwrap().len();
    let error = namespace
        .sweep_versions(&[reference], None, 100_000)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("reference mismatch"));
    assert_eq!(memory.objects.lock().unwrap().len(), before);
    let etag = transaction.root_etag().unwrap();
    namespace
        .put(
            "unit/key",
            vec![2],
            Some(&namespace.head_etag("unit/key").await.unwrap()),
        )
        .await
        .unwrap();
    let before = memory.objects.lock().unwrap().len();
    let error = namespace
        .sweep_versions(&[], Some(&etag), 100_000)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("changed before offline sweep"));
    assert_eq!(memory.objects.lock().unwrap().len(), before);
}

#[tokio::test]
async fn sweep_spools_more_than_100k_retired_objects_before_deleting() {
    let (memory, namespace) = setup().await;
    namespace.put("unit/live", vec![7], None).await.unwrap();
    memory.virtual_objects.store(101_005, Ordering::SeqCst);
    memory.virtual_hidden.store(true, Ordering::SeqCst);
    assert_eq!(
        namespace.sweep_versions(&[], None, 100_000).await.unwrap(),
        101_005
    );
    assert_eq!(memory.virtual_deletes.load(Ordering::SeqCst), 101_005);
    assert_eq!(memory.virtual_objects.load(Ordering::SeqCst), 0);
    assert_eq!(bytes(&namespace, "unit/live").await, Some(vec![7]));
}

#[tokio::test]
async fn full_root_scan_reads_beyond_4096_keys_but_rejects_a_changed_root() {
    let (_, namespace) = setup().await;
    for batch in 0..10 {
        let transaction = namespace.begin().await.unwrap();
        for index in 0..500 {
            transaction
                .put(&format!("unit/key{}", batch * 500 + index), vec![1], None)
                .await
                .unwrap();
        }
        assert!(namespace.commit(&transaction).await.unwrap());
    }
    let transaction = namespace.begin().await.unwrap();
    transaction.require_unchanged_root();
    for index in 0..5000 {
        assert!(
            transaction
                .get(&format!("unit/key{index}"), 1)
                .await
                .unwrap()
                .is_some()
        );
    }
    transaction.put("unit/result", vec![2], None).await.unwrap();
    namespace
        .put("unit/concurrent", vec![3], None)
        .await
        .unwrap();
    assert!(!namespace.commit(&transaction).await.unwrap());
    assert_eq!(bytes(&namespace, "unit/result").await, None);
    let readonly = namespace.begin().await.unwrap();
    readonly.require_unchanged_root();
    namespace
        .put("unit/second-concurrent", vec![4], None)
        .await
        .unwrap();
    assert!(
        !namespace.commit(&readonly).await.unwrap(),
        "even a read-only scan must reject a changed root"
    );
    let ordinary = namespace.begin().await.unwrap();
    for index in 0..4096 {
        ordinary.get(&format!("unit/key{index}"), 1).await.unwrap();
    }
    assert!(
        ordinary.get("unit/key4096", 1).await.is_err(),
        "ordinary transactions retain their read-set limit"
    );
    for index in 0..1024 {
        ordinary.delete(&format!("unit/key{index}")).await.unwrap();
    }
    assert!(
        ordinary
            .delete("unit/key1024")
            .await
            .unwrap_err()
            .to_string()
            .contains("write-set limit")
    );
    let prune = namespace.begin().await.unwrap();
    prune
        .list_page_limited("unit/", None, 10_000)
        .await
        .unwrap();
    for index in 0..5000 {
        prune.delete(&format!("unit/key{index}")).await.unwrap();
    }
    assert!(namespace.commit(&prune).await.unwrap());
    assert_eq!(bytes(&namespace, "unit/key4999").await, None);
    assert_eq!(bytes(&namespace, "unit/concurrent").await, Some(vec![3]));
    let small = namespace.begin().await.unwrap();
    small
        .list_page_limited("unit/no-match", None, 1)
        .await
        .unwrap();
    small.delete("unit/concurrent").await.unwrap();
    assert!(
        small
            .delete("unit/second-concurrent")
            .await
            .unwrap_err()
            .to_string()
            .contains("write-set limit"),
        "inventory-guarded deletions must respect even a caller budget below 1024"
    );
    assert!(namespace.commit(&small).await.unwrap());
    assert_eq!(
        bytes(&namespace, "unit/second-concurrent").await,
        Some(vec![4])
    );
}

#[tokio::test]
async fn page_uploads_overlap_but_root_waits_for_all_children() {
    let (m, n) = setup().await;
    let transaction = n.begin().await.unwrap();
    for i in 0..600 {
        transaction
            .put(&format!("unit/p{i:04}"), vec![i as u8], None)
            .await
            .unwrap();
    }
    let root_before = m.objects.lock().unwrap()["unit/namespace/root"]
        .bytes
        .clone();
    let gate = Arc::new(tokio::sync::Barrier::new(5));
    *m.page_gate.lock().unwrap() = Some((gate.clone(), 4));
    let owner = n.clone();
    let commit = tokio::spawn(async move { owner.commit(&transaction).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if m.page_gate.lock().unwrap().as_ref().unwrap().1 == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("four page uploads must be in flight");
    assert_eq!(
        m.objects.lock().unwrap()["unit/namespace/root"].bytes,
        root_before
    );
    gate.wait().await;
    assert!(commit.await.unwrap().unwrap());
    for i in 0..600 {
        assert_eq!(
            bytes(&n, &format!("unit/p{i:04}")).await,
            Some(vec![i as u8])
        );
    }
}

#[tokio::test]
async fn failed_page_upload_never_publishes_a_dangling_root() {
    let (m, n) = setup().await;
    let transaction = n.begin().await.unwrap();
    transaction
        .put("unit/failure", vec![1], None)
        .await
        .unwrap();
    let root_before = m.objects.lock().unwrap()["unit/namespace/root"]
        .bytes
        .clone();
    m.reject_page.store(true, Ordering::SeqCst);
    assert!(n.commit(&transaction).await.is_err());
    assert_eq!(
        m.objects.lock().unwrap()["unit/namespace/root"].bytes,
        root_before
    );
    assert_eq!(bytes(&n, "unit/failure").await, None);
}

#[tokio::test]
async fn revision_and_page_uploads_overlap_before_root_publication() {
    let (m, n) = setup().await;
    let transaction = n.begin().await.unwrap();
    transaction
        .put("unit/small", vec![7; wire::MAX_INLINE + 1], None)
        .await
        .unwrap();
    let root_before = m.objects.lock().unwrap()["unit/namespace/root"]
        .bytes
        .clone();
    let gate = Arc::new(tokio::sync::Barrier::new(3));
    *m.value_gate.lock().unwrap() = Some(gate.clone());
    *m.page_gate.lock().unwrap() = Some((gate.clone(), 1));
    let owner = n.clone();
    let commit = tokio::spawn(async move { owner.commit(&transaction).await });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if m.value_gate.lock().unwrap().is_none()
                && m.page_gate.lock().unwrap().as_ref().unwrap().1 == 0
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("revision and page must upload concurrently");
    assert_eq!(
        m.objects.lock().unwrap()["unit/namespace/root"].bytes,
        root_before
    );
    gate.wait().await;
    assert!(commit.await.unwrap().unwrap());
    assert_eq!(
        n.get("unit/small", wire::MAX_INLINE + 1)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        vec![7; wire::MAX_INLINE + 1]
    );
}

#[tokio::test]
async fn failed_revision_upload_never_publishes_a_dangling_root() {
    let (m, n) = setup().await;
    let transaction = n.begin().await.unwrap();
    transaction
        .put("unit/failure", vec![1; wire::MAX_INLINE + 1], None)
        .await
        .unwrap();
    let root_before = m.objects.lock().unwrap()["unit/namespace/root"]
        .bytes
        .clone();
    m.reject_value.store(true, Ordering::SeqCst);
    assert!(n.commit(&transaction).await.is_err());
    assert_eq!(
        m.objects.lock().unwrap()["unit/namespace/root"].bytes,
        root_before
    );
    assert_eq!(bytes(&n, "unit/failure").await, None);
}

#[tokio::test]
async fn uncontended_commit_uses_no_preflight_get() {
    let (m, n) = setup().await;
    let t = n.begin().await.unwrap();
    t.put("unit/fast", vec![1], None).await.unwrap();
    let before = m.gets.load(Ordering::SeqCst);
    assert!(n.commit(&t).await.unwrap());
    assert_eq!(m.gets.load(Ordering::SeqCst), before);
    assert_eq!(bytes(&n, "unit/fast").await, Some(vec![1]));
}

#[tokio::test]
async fn bundled_leaf_reads_small_revisions_and_external_spills_without_changing_etags() {
    let (m, n) = setup().await;
    let tx = n.begin().await.unwrap();
    for i in 0..24 {
        tx.put(&format!("unit/inode-{i:03}"), vec![i as u8; 256], None)
            .await
            .unwrap();
    }
    tx.put("unit/large", vec![9; wire::MAX_INLINE + 1], None)
        .await
        .unwrap();
    assert!(n.commit(&tx).await.unwrap());
    let cold = n.with_empty_caches();
    let view = cold.read_view().await.unwrap();
    let before = m.gets.load(Ordering::SeqCst);
    for i in 0..24 {
        let key = format!("unit/inode-{i:03}");
        let object = view.get(&key, 256).await.unwrap().unwrap();
        assert_eq!(object.bytes, vec![i as u8; 256]);
        assert_eq!(object.etag, view.head_etag(&key).await.unwrap());
    }
    // All 25 keys fit in one leaf: only one page GET for 24 inode reads.
    assert_eq!(
        m.gets.load(Ordering::SeqCst) - before,
        1,
        "one bundled leaf for all 24 inodes"
    );
    let before = m.gets.load(Ordering::SeqCst);
    assert_eq!(
        view.get("unit/large", wire::MAX_INLINE + 1)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        vec![9; wire::MAX_INLINE + 1]
    );
    assert_eq!(
        m.gets.load(Ordering::SeqCst) - before,
        1,
        "large value spills externally"
    );
}

#[tokio::test]
async fn embedded_limit_survives_cold_reads_replacement_and_snapshot_sweep() {
    let (m, n) = setup().await;
    let t = n.begin().await.unwrap();
    let embedded = vec![7; wire::MAX_INLINE];
    let spill = vec![8; wire::MAX_INLINE + 1];
    t.put("unit/boundary", embedded.clone(), None)
        .await
        .unwrap();
    t.put("unit/spill", spill.clone(), None).await.unwrap();
    t.put("unit/empty", Vec::new(), None).await.unwrap();
    assert!(n.commit(&t).await.unwrap());
    let external = || {
        m.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|key| test_key(key).contains("/namespace/objects/"))
            .count()
    };
    assert_eq!(external(), 2, "only the spill and empty value are external");
    let tree = n.committed_tree().await.unwrap().unwrap();
    let cold = n.with_empty_caches();
    let old = cold.read_view().await.unwrap();
    let saved = old
        .get("unit/boundary", wire::MAX_INLINE)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.bytes, embedded);
    assert_eq!(
        old.get("unit/spill", spill.len())
            .await
            .unwrap()
            .unwrap()
            .bytes,
        spill
    );
    assert!(
        old.get("unit/empty", 0)
            .await
            .unwrap()
            .unwrap()
            .bytes
            .is_empty()
    );
    n.put(
        "unit/boundary",
        vec![9; wire::MAX_INLINE],
        Some(&saved.etag),
    )
    .await
    .unwrap();
    assert_eq!(external(), 2, "replacement has no duplicate external copy");
    n.sweep_versions(std::slice::from_ref(&tree), None, 10000)
        .await
        .unwrap();
    let pinned = n.with_empty_caches().frozen(tree);
    assert_eq!(
        pinned
            .get("unit/boundary", wire::MAX_INLINE)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        embedded
    );
    assert_eq!(
        n.with_empty_caches()
            .get("unit/boundary", wire::MAX_INLINE)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        vec![9; wire::MAX_INLINE]
    );
}

#[tokio::test]
async fn disjoint_updates_in_one_bundled_leaf_rebase_without_losing_a_neighbor() {
    let (_, n) = setup().await;
    n.put("unit/a", vec![1], None).await.unwrap();
    n.put("unit/b", vec![2], None).await.unwrap();
    let old = n.read_view().await.unwrap();
    let a = n.begin().await.unwrap();
    let b = n.begin().await.unwrap();
    let first = a.get("unit/a", 16).await.unwrap().unwrap();
    let second = b.get("unit/b", 16).await.unwrap().unwrap();
    a.put("unit/a", vec![3], Some(&first.etag)).await.unwrap();
    b.put("unit/b", vec![4], Some(&second.etag)).await.unwrap();
    assert!(n.commit(&a).await.unwrap());
    assert!(n.commit(&b).await.unwrap());
    assert_eq!(bytes(&n, "unit/a").await, Some(vec![3]));
    assert_eq!(bytes(&n, "unit/b").await, Some(vec![4]));
    assert_eq!(bytes(old.as_ref(), "unit/a").await, Some(vec![1]));
    assert_eq!(bytes(old.as_ref(), "unit/b").await, Some(vec![2]));
    assert!(n.metrics().rebases > 0);
}

#[tokio::test]
async fn concurrent_cold_inode_reads_share_one_bundled_page_download() {
    let (m, n) = setup().await;
    n.put("unit/inode", vec![7; 256], None).await.unwrap();
    let cold = n.with_empty_caches();
    let view = cold.read_view().await.unwrap();
    m.page_read_delay_ms.store(20, Ordering::SeqCst);
    let before = m.gets.load(Ordering::SeqCst);
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let view = view.clone();
        jobs.spawn(async move { view.get("unit/inode", 256).await.unwrap().unwrap().bytes });
    }
    while let Some(result) = jobs.join_next().await {
        assert_eq!(result.unwrap(), vec![7; 256]);
    }
    assert_eq!(m.gets.load(Ordering::SeqCst) - before, 1);
}

#[tokio::test]
async fn btree_root_collapse_and_shared_snapshot_child_survive_sweep() {
    let (memory, n) = setup().await;
    let seed = n.begin().await.unwrap();
    for i in 0..256 {
        seed.put(&format!("unit/k{i:04}"), vec![7; 8], None)
            .await
            .unwrap();
    }
    assert!(n.commit(&seed).await.unwrap());
    let old = n.begin().await.unwrap().capture_tree().unwrap();
    let view = n.frozen(old.clone());
    let delete = n.begin().await.unwrap();
    for i in 0..128 {
        delete.delete(&format!("unit/k{i:04}")).await.unwrap();
    }
    assert!(n.commit(&delete).await.unwrap());
    let current = n.begin().await.unwrap().capture_tree().unwrap();
    let name = n.page_key(&current);
    let ciphertext = memory.get(&name, 65536 + 256).await.unwrap().unwrap();
    let plain = crate::format::namespace::open(
        &SecretKey::from_bytes([2; 32]),
        &[1; 16],
        &name,
        &ciphertext.bytes,
        false,
    )
    .unwrap();
    assert_eq!(
        crate::format::namespace::Page::decode(&plain, &[])
            .unwrap()
            .bounds()
            .2,
        0
    );
    n.sweep_versions(&[old], None, 10000).await.unwrap();
    assert_eq!(bytes(view.as_ref(), "unit/k0000").await, Some(vec![7; 8]));
    assert_eq!(bytes(&n, "unit/k0000").await, None);
    assert_eq!(bytes(&n, "unit/k0255").await, Some(vec![7; 8]));
}

#[tokio::test]
async fn btree_multilevel_mixed_insert_delete_matches_map_and_pinned_snapshot() {
    let (_, n) = setup().await;
    let mut expected = BTreeMap::new();
    // Random-looking insertion order, enough byte-bounded leaves for three levels.
    for batch in 0..6 {
        let t = n.begin().await.unwrap();
        for index in batch * 500..(batch + 1) * 500 {
            let index = index * 997 % 3001;
            let key = format!("unit/k{index:04}");
            let value = vec![(index % 251) as u8; 400];
            expected.insert(key.clone(), value.clone());
            t.put(&key, value, None).await.unwrap();
        }
        assert!(n.commit(&t).await.unwrap());
    }
    let old_tree = n.begin().await.unwrap().capture_tree().unwrap();
    let old = n.frozen(old_tree.clone());
    let all = expected.clone();
    for batch in 0..6 {
        let t = n.begin().await.unwrap();
        for key in all.keys().skip(batch * 500).take(500) {
            if batch == 5 && key.ends_with('7') {
                continue;
            }
            t.delete(key).await.unwrap();
            expected.remove(key);
        }
        assert!(n.commit(&t).await.unwrap());
    }
    n.sweep_versions(&[old_tree], None, 10000).await.unwrap();
    for (key, value) in all {
        assert_eq!(bytes(&n, &key).await, expected.get(&key).cloned());
        assert_eq!(bytes(old.as_ref(), &key).await, Some(value));
    }
}

#[tokio::test]
async fn embedded_values_survive_value_cache_eviction_without_any_external_object() {
    let (m, n) = setup().await;
    let tx = n.begin().await.unwrap();
    for i in 0..20 {
        tx.put(&format!("unit/e{i:02}"), vec![i as u8; 128], None)
            .await
            .unwrap();
    }
    tx.put("unit/empty", Vec::new(), None).await.unwrap();
    assert!(n.commit(&tx).await.unwrap());
    // Empty values use the explicit external representation; nonempty small
    // values are canonical in a leaf and never have a duplicate object.
    assert_eq!(
        m.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| test_key(k).contains("/namespace/objects/"))
            .count(),
        1
    );
    let old_tree = n.begin().await.unwrap().capture_tree().unwrap();
    let frozen = n.frozen(old_tree.clone());
    let first = frozen.get("unit/e00", 128).await.unwrap().unwrap();
    let old = first.etag.clone();
    n.put("unit/e00", vec![99; 128], Some(&old)).await.unwrap();
    n.evict_value_cache();
    let before = m.gets.load(Ordering::SeqCst);
    assert_eq!(
        frozen.get("unit/e00", 128).await.unwrap().unwrap().bytes,
        vec![0; 128]
    );
    assert_eq!(
        m.gets.load(Ordering::SeqCst),
        before,
        "cache miss must use the pinned leaf, not a nonexistent duplicate"
    );
    assert!(frozen.get("unit/e00", 127).await.is_err());
    n.evict_value_cache();
    assert_eq!(
        frozen.get("unit/e19", 128).await.unwrap().unwrap().bytes,
        vec![19; 128]
    );
    let duplicate = format!("unit/namespace/objects/e00.{}", old.trim_matches('"'));
    m.put(&duplicate, vec![0; 128], None).await.unwrap();
    let logs = reservation_keys(&m);
    assert!(
        n.sweep_versions(&[old_tree], None, 100000).await.unwrap()
            >= 1 + n.metrics().commits as usize + logs.len()
    );
    assert!(
        logs.iter()
            .all(|k| !m.objects.lock().unwrap().contains_key(k))
    );
    assert!(!m.objects.lock().unwrap().contains_key(&duplicate));
    n.evict_value_cache();
    assert_eq!(
        frozen.get("unit/e00", 128).await.unwrap().unwrap().bytes,
        vec![0; 128]
    );
    assert_eq!(
        n.with_empty_caches()
            .get("unit/e00", 128)
            .await
            .unwrap()
            .unwrap()
            .bytes,
        vec![99; 128]
    );
}
#[tokio::test]
async fn prepared_embedded_replacements_publish_only_the_final_value() {
    let (m, n) = setup().await;
    let recorder = n.preupload();
    let PutResult::Applied(first) = recorder.put("unit/key", vec![1; 128], None).await.unwrap()
    else {
        panic!()
    };
    recorder
        .put("unit/key", vec![2; 128], Some(&first))
        .await
        .unwrap();
    let writes = recorder.finish().await.unwrap();
    assert_eq!(
        m.objects.lock().unwrap().len(),
        2,
        "recording compact values has no physical PUT"
    );
    let tx = n.begin().await.unwrap();
    assert!(tx.stage_prepared(&writes).await.unwrap());
    assert!(n.commit(&tx).await.unwrap());
    let logs = reservation_keys(&m);
    assert!(!logs.is_empty());
    assert_eq!(
        m.objects.lock().unwrap().len(),
        4 + logs.len(),
        "only the leaf, root registers, delta and reservations persist"
    );
    assert_eq!(
        bytes(&n.with_empty_caches(), "unit/key").await,
        Some(vec![2; 128])
    );
}
async fn sparse_tree(groups: &[(usize, usize)]) -> (Arc<Memory>, NamespaceStore, Vec<String>) {
    let (m, n) = setup().await;
    let mut children = Vec::new();
    let mut keys = Vec::new();
    let mut index = 0;
    for (g, &(count, size)) in groups.iter().enumerate() {
        let mut entries = Vec::new();
        for _ in 0..count {
            let key = format!("k{index:05}");
            let mut id = [1; 16];
            id[..8].copy_from_slice(&(index as u64 + 1).to_le_bytes());
            entries.push(wire::Entry {
                key: key.clone(),
                value: wire::Reference {
                    attempt: None,
                    epoch: 1,
                    id,
                    len: size as u32,
                },
                inline: vec![42; size],
            });
            keys.push(format!("unit/{key}"));
            index += 1;
        }
        let page = wire::Page::Leaf(entries);
        let plain = page.encode().unwrap();
        let (first, last, height) = page.bounds();
        let r = wire::Reference {
            attempt: None,
            epoch: 1,
            id: [g as u8 + 10; 16],
            len: plain.len() as u32,
        };
        let name = n.page_key(&r);
        let ciphertext = wire::seal(
            &SecretKey::from_bytes([2; 32]),
            &[1; 16],
            &name,
            &encryption::algorithm(1).unwrap(),
            &plain,
            false,
        )
        .unwrap();
        m.put(&name, ciphertext, None).await.unwrap();
        children.push(wire::Child {
            first: first.into(),
            last: last.into(),
            height,
            page: r,
        });
    }
    let page = wire::Page::Branch(children);
    let plain = page.encode().unwrap();
    let r = wire::Reference {
        attempt: None,
        epoch: 1,
        id: [200; 16],
        len: plain.len() as u32,
    };
    let name = n.page_key(&r);
    m.put(
        &name,
        wire::seal(
            &SecretKey::from_bytes([2; 32]),
            &[1; 16],
            &name,
            &encryption::algorithm(1).unwrap(),
            &plain,
            false,
        )
        .unwrap(),
        None,
    )
    .await
    .unwrap();
    let root = wire::Root {
        generation: 0,
        tree: Some(r),
        recent: vec![],
        gc: Default::default(),
        flock_leases: Vec::new(),
    };
    let etag = m.head_etag("unit/namespace/root").await.unwrap();
    m.put(
        "unit/namespace/root",
        wire::seal(
            &SecretKey::from_bytes([2; 32]),
            &[1; 16],
            "unit/namespace/root",
            &encryption::algorithm(1).unwrap(),
            &root.encode().unwrap(),
            true,
        )
        .unwrap(),
        Some(&etag),
    )
    .await
    .unwrap();
    (m, n, keys)
}
#[tokio::test]
async fn deleting_one_key_does_not_compact_unrelated_sparse_siblings() {
    let (m, n, keys) = sparse_tree(&[
        (20, crate::format::namespace::TARGET_PAGE / 20 - 16),
        (2, 500),
        (2, 500),
        (2, 500),
    ])
    .await;
    let pages = || {
        m.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| test_key(k).contains("/namespace/pages/"))
            .count()
    };
    let before = pages();
    n.delete(&keys[0]).await.unwrap();
    assert_eq!(
        pages() - before,
        2,
        "only the changed leaf and its parent, no unrelated merges"
    );
    for key in &keys[1..] {
        assert!(bytes(&n, key).await.is_some());
    }
}
#[tokio::test]
async fn merged_drafts_and_collapsed_root_are_never_uploaded() {
    let (m, n, keys) = sparse_tree(&[(3, 100), (3, 100), (3, 100)]).await;
    let pages = || {
        m.objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| test_key(k).contains("/namespace/pages/"))
            .count()
    };
    let before = pages();
    n.delete(&keys[0]).await.unwrap();
    assert_eq!(
        pages() - before,
        1,
        "only the surviving merged leaf, no intermediate merges/wrappers"
    );
    for key in &keys[1..] {
        assert_eq!(bytes(&n, key).await, Some(vec![42; 100]));
    }
}

#[tokio::test]
async fn rebase_reuses_a_prepared_leaf_when_a_winner_collapses_the_root() {
    let (m, n) = setup().await;
    let tx = n.begin().await.unwrap();
    for i in 0..256 {
        tx.put(&format!("unit/k{i:04}"), vec![42; 8], None)
            .await
            .unwrap();
    }
    assert!(n.commit(&tx).await.unwrap());
    let writer = n.begin().await.unwrap();
    let etag = writer.head_etag("unit/k0255").await.unwrap();
    writer
        .put("unit/k0255", vec![99; 8], Some(&etag))
        .await
        .unwrap();
    let winner = n.begin().await.unwrap();
    for i in 0..128 {
        winner.delete(&format!("unit/k{i:04}")).await.unwrap();
    }
    assert!(n.commit(&winner).await.unwrap());
    let before = m
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| test_key(k).contains("/namespace/pages/"))
        .count();
    assert!(n.commit(&writer).await.unwrap());
    let after = m
        .objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| test_key(k).contains("/namespace/pages/"))
        .count();
    assert_eq!(
        after - before,
        2,
        "initial leaf/parent prepare only; rebase publishes the same leaf as root without reupload"
    );
    assert_eq!(bytes(&n, "unit/k0000").await, None);
    assert_eq!(bytes(&n, "unit/k0255").await, Some(vec![99; 8]));
    assert_eq!(bytes(&n, "unit/k0254").await, Some(vec![42; 8]));
    assert_eq!(n.metrics().rebases, 1);
}

#[tokio::test]
async fn online_gc_prepared_segment_survives_new_content_commits() {
    let (_, ns) = setup().await;
    ns.put("unit/a", vec![1], None).await.unwrap();
    let captured = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&captured, 100).await.unwrap();
    let records = ns.gc_fold(&captured, &history, 100).await.unwrap();
    ns.put("unit/new", vec![2], None).await.unwrap();
    let active = ns.gc_root().await.unwrap().0.gc.history;
    let keys = history
        .iter()
        .map(|(r, _)| ns.gc_key("history", r))
        .collect();
    assert!(ns.gc_install(&captured, &records, &keys).await.unwrap());
    assert_eq!(ns.gc_root().await.unwrap().0.gc.history, active);
    ns.gc_resume(100).await.unwrap();
    assert_eq!(bytes(&ns, "unit/new").await, Some(vec![2]));
    assert_eq!(
        ns.gc_history(&ns.gc_root().await.unwrap().0, 100)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn deletion_batch_validates_the_tail_and_resumes_inside_a_manifest_page() {
    let (m, ns) = setup().await;
    ns.put("unit/a", vec![1], None).await.unwrap();
    let mut keys = BTreeSet::new();
    for _ in 0..259 {
        let reference = ns.put_gc("history", vec![1]).await.unwrap();
        keys.insert(ns.gc_key("history", &reference));
    }
    ns.close_uploads().await;
    let scan = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&scan, 1000).await.unwrap();
    let index = ns.gc_fold(&scan, &history, 1000).await.unwrap();
    assert!(ns.gc_install(&scan, &index, &keys).await.unwrap());
    let before = ns.gc_register().await.unwrap().0;
    let head = before.pending.unwrap();
    let manifest =
        crate::format::gc::Deletions::decode(&ns.get_gc("deletions", &head).await.unwrap())
            .unwrap();
    let tail = ns.gc_key("deletions", &manifest.next.unwrap());
    let saved = m.objects.lock().unwrap().remove(&tail).unwrap();
    assert!(ns.gc_resume_batch(1000, 1).await.is_err());
    assert!(
        keys.iter()
            .all(|k| m.objects.lock().unwrap().contains_key(k))
    );
    m.objects.lock().unwrap().insert(tail.clone(), saved);
    assert_eq!(ns.gc_resume_batch(1000, 1).await.unwrap(), (1, true));
    let peer = ns.with_empty_caches();
    // The validated suffix still counts towards a new caller's hard limit.
    assert!(peer.gc_resume_batch(257, 1).await.is_err());
    // A cold one-key resume must not fetch the already verified tail.
    let saved = m.objects.lock().unwrap().remove(&tail).unwrap();
    assert_eq!(peer.gc_resume_batch(1000, 1).await.unwrap(), (1, true));
    let pending = peer.gc_register().await.unwrap().0.pending;
    assert!(peer.gc_resume_batch(1000, 257).await.is_err());
    assert_eq!(peer.gc_register().await.unwrap().0.pending, pending);
    m.objects.lock().unwrap().insert(tail, saved);
    for (count, more) in [(254, true), (3, false)] {
        let peer = ns.with_empty_caches();
        assert_eq!(
            peer.gc_resume_batch(1000, count).await.unwrap(),
            (count, more)
        );
        let after = peer.gc_register().await.unwrap().0;
        assert_eq!(after.pending.is_some(), more);
        assert_eq!(
            after.cleaned,
            if more { before.cleaned } else { before.applied }
        );
    }
    assert!(
        keys.iter()
            .all(|k| !m.objects.lock().unwrap().contains_key(k))
    );
}

#[tokio::test]
async fn online_gc_backoff_refresh_rechecks_the_publication_floor() {
    let (memory, ns) = setup().await;
    let tx = ns.begin().await.unwrap();
    tx.put("unit/pending", vec![8], None).await.unwrap();
    ns.put("unit/unrelated", vec![1], None).await.unwrap();
    memory.root_reads.store(0, Ordering::SeqCst);
    // The unrelated commit defeats CAS #1. Force the rebase and the
    // independent online collector to conflict, so both reload the register.
    memory.forced_root_conflicts.store(2, Ordering::SeqCst);
    *memory.fence_on_root_read.lock().unwrap() = Some((3, ns.with_empty_caches()));
    assert!(!ns.commit(&tx).await.unwrap());
    assert_eq!(bytes(&ns.with_empty_caches(), "unit/pending").await, None);
}

#[tokio::test]
async fn committed_reads_do_not_register_or_write_to_the_root() {
    let (memory, ns) = setup().await;
    ns.put("unit/file", vec![7], None).await.unwrap();
    let etag = ns.gc_root().await.unwrap().1;
    let other = ns.with_empty_caches();
    let view = other.read_view().await.unwrap();
    assert_eq!(bytes(view.as_ref(), "unit/file").await, Some(vec![7]));
    assert_eq!(other.gc_root().await.unwrap().1, etag);
    assert!(
        memory
            .objects
            .lock()
            .unwrap()
            .keys()
            .all(|key| !key.contains("/pins/"))
    );
}

fn reservation_keys(m: &Memory) -> Vec<String> {
    m.objects
        .lock()
        .unwrap()
        .keys()
        .filter(|k| k.starts_with("unit/namespace/reservations/"))
        .cloned()
        .collect()
}

#[tokio::test]
async fn rejected_batch_log_prevents_all_member_puts() {
    let (m, n) = setup().await;
    m.reject_reservation.store(true, Ordering::SeqCst);
    let transaction = n.begin().await.unwrap();
    transaction
        .put("unit/spill", vec![5; wire::MAX_INLINE + 1], None)
        .await
        .unwrap();
    assert!(n.commit(&transaction).await.is_err());
    let name = &n.pack_name(n.new_pack_id(false).unwrap());
    assert!(n.put_data(name, vec![1], None).await.is_err());
    assert!(n.put_gc("history", vec![2]).await.is_err());
    assert_eq!(
        m.objects.lock().unwrap().len(),
        2,
        "only the initial registers exist"
    );
}

#[tokio::test]
async fn reservation_covers_each_immutable_put_and_batches_ready_members() {
    let (m, n) = setup().await;
    let tx = n.begin().await.unwrap();
    for id in 0..4 {
        tx.put(
            &format!("unit/spill{id}"),
            vec![id; wire::MAX_INLINE + 1],
            None,
        )
        .await
        .unwrap();
    }
    assert!(n.commit(&tx).await.unwrap());
    n.put_data(&n.pack_name(n.new_pack_id(false).unwrap()), vec![8], None)
        .await
        .unwrap();
    let mut covered = std::collections::BTreeSet::new();
    let mut batched = false;
    for key in reservation_keys(&m) {
        let log = n.get_reservation(&key).await.unwrap();
        batched |= log.members.len() > 1;
        for member in log.members {
            assert!(n.matches_reservation(&member).await.unwrap());
            assert!(covered.insert(member.key));
        }
    }
    assert!(batched);
    let objects = m.objects.lock().unwrap();
    assert_eq!(
        covered,
        objects
            .keys()
            .filter(|k| !k.contains("/namespace/reservations/")
                && *k != "unit/namespace/root"
                && *k != "unit/namespace/gc-root")
            .cloned()
            .collect()
    );
}

#[tokio::test]
async fn losing_cas_cannot_rebase_a_pack_across_its_closed_epoch() {
    let (m, n) = setup().await;
    let id = n.new_pack_id(false).unwrap();
    let key = n.pack_name(id);
    n.put_data(&key, vec![42], None).await.unwrap();
    let epoch = n
        .get_reservation(&reservation_keys(&m)[0])
        .await
        .unwrap()
        .epoch;
    let tx = n.begin().await.unwrap();
    tx.put("unit/publish", vec![3], None).await.unwrap();
    tx.rc_pack(id, 1, true).unwrap();
    let mut root = n.gc_root().await.unwrap().0;
    root.gc.current_epoch = epoch + 2;
    root.gc.closed_epoch = epoch;
    root.gc.retired_at = vec![root.gc.epoch_started];
    root.gc.control += 1;
    *m.root_replacement.lock().unwrap() = Some(
        wire::seal(
            &SecretKey::from_bytes([2; 32]),
            &[1; 16],
            "unit/namespace/root",
            &encryption::algorithm(1).unwrap(),
            &root.encode().unwrap(),
            true,
        )
        .unwrap(),
    );
    let err = n.commit(&tx).await.unwrap_err();
    assert_eq!(
        err.downcast_ref::<UploadEpochExpired>()
            .unwrap()
            .closed_epoch,
        epoch
    );
    assert_eq!(n.metrics().cas_conflicts, 1);
    assert_eq!(bytes(&n, "unit/publish").await, None);
}

#[tokio::test]
async fn pack_birth_requires_an_unused_receipt_from_a_successful_create() {
    let (_, n) = setup().await;
    let id = n.new_pack_id(false).unwrap();
    for (index, expected) in [false, true, false].into_iter().enumerate() {
        if index == 1 {
            let key = n.pack_name(id);
            n.put_data(&key, vec![42], None).await.unwrap();
        }
        let tx = n.begin().await.unwrap();
        tx.rc_pack(id, 1, true).unwrap();
        tx.put(&format!("unit/publish{index}"), vec![3], None)
            .await
            .unwrap();
        assert_eq!(matches!(n.commit(&tx).await, Ok(true)), expected);
    }
}

#[tokio::test]
async fn gc_record_collision_reallocates_reserves_and_reseals() {
    let (m, n) = setup().await;
    m.collide_history.store(true, Ordering::SeqCst);
    let reference = n.put_gc("history", vec![1, 2, 3]).await.unwrap();
    let winner = n.gc_key("history", &reference);
    assert_eq!(
        &**n.get_gc("history", &reference).await.unwrap(),
        &[1, 2, 3]
    );
    let logs = reservation_keys(&m);
    assert_eq!(logs.len(), 2);
    let mut found = false;
    for log in logs {
        let reservation = n.get_reservation(&log).await.unwrap();
        let member = &reservation.members[0];
        if member.key == winner {
            assert!(n.matches_reservation(member).await.unwrap());
        } else {
            assert!(n.matches_reservation(member).await.is_err());
            assert_eq!(m.objects.lock().unwrap()[&member.key].bytes, vec![17]);
            found = true;
        }
    }
    assert!(found);
}

#[tokio::test]
async fn rc_compaction_requires_exact_delta_coverage_and_a_matching_floor() {
    let (_, ns) = setup().await;
    ns.put("unit/a", vec![1], None).await.unwrap();
    ns.put("unit/b", vec![2], None).await.unwrap();
    let cut = ns.gc_begin().await.unwrap();
    let deltas = ns.gc_history(&cut, 100).await.unwrap();
    assert_eq!(deltas.len(), 2);
    assert!(ns.gc_fold(&cut, &deltas[1..], 100).await.is_err());
    assert!(ns.gc_fold(&cut, &deltas[..1], 100).await.is_err());
    let index = ns.gc_fold(&cut, &deltas, 100).await.unwrap();
    let keys = deltas
        .iter()
        .map(|(r, _)| ns.gc_key("history", r))
        .collect();
    assert!(ns.gc_install(&cut, &index, &keys).await.unwrap());
    ns.gc_resume(100).await.unwrap();
    let first = ns.gc_root().await.unwrap().0;
    assert_eq!(ns.gc_register().await.unwrap().0.applied, cut.generation);
    assert!(ns.gc_fold(&first, &[], 100).await.is_ok());
    ns.put("unit/c", vec![3], None).await.unwrap();
    let next = ns.gc_begin().await.unwrap();
    let deltas = ns.gc_history(&next, 100).await.unwrap();
    let index = ns.gc_fold(&next, &deltas, 100).await.unwrap();
    assert!(
        ns.gc_install(&next, &index, &Default::default())
            .await
            .unwrap()
    );
    let mut mixed = ns.gc_root().await.unwrap().0;
    mixed.gc.floor = first.gc.floor;
    assert!(ns.gc_fold(&mixed, &[], 100).await.is_err());
}

#[tokio::test]
async fn history_limits_are_checked_before_publication() {
    let (_, ns) = setup().await;
    for packs in [true, false] {
        let tx = ns.begin().await.unwrap();
        tx.put("unit/sentinel", vec![1], None).await.unwrap();
        if packs {
            for n in 1..=crate::format::gc::MAX_PACK_DELTAS + 1 {
                tx.rc_pack((n as u128).to_be_bytes(), -1, false).unwrap();
            }
        } else {
            for n in 1..=crate::format::gc::MAX_ITEMS + 1 {
                tx.rc_inode((n as u128).to_be_bytes(), 1).unwrap();
            }
        }
        let error = ns.commit(&tx).await.unwrap_err();
        assert!(
            error.to_string().contains("GC delta entry limit"),
            "{error}"
        );
        assert_eq!(bytes(&ns, "unit/sentinel").await, None);
    }
}

#[tokio::test]
async fn standalone_sweep_preserves_snapshot_retirements_and_release_jobs() {
    use crate::format::gc::{Identity, ReleaseJob};
    let (_, ns) = setup().await;
    let job = ns
        .put_gc(
            "releases",
            ReleaseJob {
                inode: [1; 16],
                next: None,
                packs: vec![],
                keys: vec!["unit/private".into()],
            }
            .encode()
            .unwrap(),
        )
        .await
        .unwrap();
    let tx = ns.begin().await.unwrap();
    tx.put("unit/k", vec![1], None).await.unwrap();
    tx.retire_pack_refs(job.clone()).unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    let saved = ns.gc_root().await.unwrap().0.tree.unwrap();
    let etag = ns.get("unit/k", 1).await.unwrap().unwrap().etag;
    ns.put("unit/k", vec![2], Some(&etag)).await.unwrap();
    ns.sweep_versions(&[saved], None, 1000).await.unwrap();
    let root = ns.gc_root().await.unwrap().0;
    let history = ns.gc_history(&root, 1000).await.unwrap();
    let index = ns.gc_fold(&root, &history, 1000).await.unwrap();
    assert!(
        index
            .counts
            .iter()
            .any(|(id, c)| matches!(id, Identity::Metadata(_)) && c.refs == 0)
    );
    assert!(history.iter().any(|(_, h)| h.releases.contains(&job)));
    ns.get_gc("releases", &job).await.unwrap();
}

#[tokio::test]
async fn failed_import_does_not_grant_any_partial_pack_birth() {
    let (m, ns) = setup().await;
    let id = ns.new_pack_id(false).unwrap();
    let first = ns.pack_name(id);
    let second = ns.pack_name(ns.new_pack_id(false).unwrap());
    m.put(&second, vec![99], None).await.unwrap();
    let result = ns
        .put_import_batch(vec![(first.clone(), vec![1]), (second.clone(), vec![2])], 1)
        .await;
    assert!(result.is_err());
    assert_eq!(m.objects.lock().unwrap()[&first].bytes, vec![1]);
    assert_eq!(m.objects.lock().unwrap()[&second].bytes, vec![99]);
    let tx = ns.begin().await.unwrap();
    tx.put("unit/sentinel", vec![1], None).await.unwrap();
    tx.rc_pack(id, 1, true).unwrap();
    let err = ns.commit(&tx).await.unwrap_err();
    assert_eq!(
        err.downcast_ref::<std::io::Error>().unwrap().raw_os_error(),
        Some(libc::ESTALE)
    );
    assert_eq!(bytes(&ns, "unit/sentinel").await, None);
}

#[tokio::test]
async fn split_gc_recovers_after_g_install_before_r_close_and_preserves_appends() {
    let (m, ns) = setup().await;
    ns.put("unit/a", vec![1], None).await.unwrap();
    ns.close_uploads().await;
    let scan = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&scan, 100).await.unwrap();
    let index = ns.gc_fold(&scan, &history, 100).await.unwrap();
    let old = ns.gc_key("history", &history[0].0);
    let keys = BTreeSet::from([
        old.clone(),
        ns.gc_key("scans", scan.gc.scanning.as_ref().unwrap()),
    ]);
    m.reject_root.store(true, Ordering::SeqCst);
    assert!(ns.gc_install(&scan, &index, &keys).await.is_err());
    let peer = ns.with_empty_caches();
    let gc = peer.gc_register().await.unwrap().0;
    assert_eq!((gc.applied, gc.cleaned), (1, 0));
    assert!(gc.pending.is_some());
    assert!(peer.gc_root().await.unwrap().0.gc.scanning.is_some());
    assert!(m.objects.lock().unwrap().contains_key(&old));
    peer.put("unit/b", vec![2], None).await.unwrap();
    assert_eq!(peer.gc_resume(100).await.unwrap(), 1); // open scan remains reserved
    assert!(!m.objects.lock().unwrap().contains_key(&old));
    let root = peer.gc_root().await.unwrap().0;
    assert!(root.gc.scanning.is_none());
    assert_eq!(peer.gc_register().await.unwrap().0.cleaned, 1);
    let suffix = peer.gc_history(&root, 100).await.unwrap();
    assert_eq!(suffix.len(), 1);
    assert_eq!(suffix[0].1.generation, 1);
    peer.gc_fold(&root, &suffix, 100).await.unwrap();
    assert!(!ns.gc_install(&scan, &index, &keys).await.unwrap());
}

#[tokio::test]
async fn rc_path_copy_keeps_unread_siblings_and_queues_only_replaced_pages() {
    use crate::format::gc::Identity;
    let (m, ns) = setup().await;
    let tx = ns.begin().await.unwrap();
    tx.put("unit/a", vec![1], None).await.unwrap();
    for i in 1_u128..=2048 {
        tx.rc_inode(i.to_be_bytes(), 1).unwrap();
    }
    assert!(ns.commit(&tx).await.unwrap());
    let scan = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&scan, 1000).await.unwrap();
    let index = ns.gc_fold(&scan, &history, 3000).await.unwrap();
    let work = BTreeSet::from([ns.gc_key("history", &history[0].0)]);
    assert!(ns.gc_install(&scan, &index, &work).await.unwrap());
    ns.gc_resume(1000).await.unwrap();
    let before = ns
        .gc_fold(&ns.gc_root().await.unwrap().0, &[], 1000)
        .await
        .unwrap();
    let tx = ns.begin().await.unwrap();
    tx.put("unit/b", vec![2], None).await.unwrap();
    tx.rc_inode(2_u128.to_be_bytes(), 2).unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    ns.close_uploads().await;
    let scan = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&scan, 1000).await.unwrap();
    // A fold with no new deltas fits in one root read. An insertion
    // before the first range must still pay for its destination leaf.
    let mut tight = ns
        .gc_fold_prefix(&scan, &history, scan.generation - 1, 1, false)
        .await
        .unwrap();
    assert_eq!(tight.pages.len(), 1);
    tight.counts.insert(
        Identity::Inode([0; 16]),
        crate::format::gc::Count {
            refs: 1,
            ..Default::default()
        },
    );
    let err = ns
        .gc_install(&scan, &tight, &BTreeSet::new())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("GC index read limit"), "{err}");
    let index = ns
        .gc_fold_prefix(&scan, &history, scan.generation, 1000, false)
        .await
        .unwrap();
    assert!(index.pages.len() < before.pages.len());
    let work = BTreeSet::from([ns.gc_key("history", &history[0].0)]);
    assert!(ns.gc_install(&scan, &index, &work).await.unwrap());
    ns.gc_resume(1000).await.unwrap();
    let after = ns
        .gc_fold(&ns.gc_root().await.unwrap().0, &[], 1000)
        .await
        .unwrap();
    assert_eq!(after.counts[&Identity::Inode(2_u128.to_be_bytes())].refs, 2);
    assert!(before.pages.intersection(&after.pages).count() >= 12);
    let objects = m.objects.lock().unwrap();
    for key in before.pages {
        assert_eq!(objects.contains_key(&key), after.pages.contains(&key));
    }
}

#[tokio::test]
async fn snapshot_drop_walk_skips_unrelated_live_paths_even_above_the_row_budget() {
    use crate::format::gc::Identity;
    let (_, ns) = setup().await;
    let tx = ns.begin().await.unwrap();
    tx.put("unit/a", vec![1], None).await.unwrap();
    for i in 1_u128..=300 {
        tx.rc_inode(i.to_be_bytes(), 1).unwrap();
    }
    assert!(ns.commit(&tx).await.unwrap());
    let tx = ns.begin().await.unwrap();
    tx.put("unit/b", vec![2], None).await.unwrap();
    tx.rc_inode(1_u128.to_be_bytes(), 0).unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    let scan = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&scan, 1000).await.unwrap();
    let mut index = ns.gc_fold(&scan, &history, 1000).await.unwrap();
    let id = Identity::Inode(1_u128.to_be_bytes());
    index.counts.get_mut(&id).unwrap().snapshot_rc = 1;
    let work = history
        .iter()
        .map(|(r, _)| ns.gc_key("history", r))
        .collect();
    assert!(ns.gc_install(&scan, &index, &work).await.unwrap());
    ns.gc_resume(1000).await.unwrap();
    let g = ns.gc_register().await.unwrap().0;
    assert!(g.pinned.is_some() && g.pinned != g.rc);
    let tx = ns.begin().await.unwrap();
    tx.retire_snapshot_tree(1).unwrap();
    tx.put("unit/c", vec![3], None).await.unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    let scan = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&scan, 64).await.unwrap();
    let index = ns
        .gc_fold_prefix(&scan, &history, scan.generation, 64, false)
        .await
        .unwrap();
    assert_eq!(index.counts[&id].snapshot_rc, 1);
    assert!(index.pages.len() <= 4);
    let all = ns.gc_fold(&scan, &history, 64).await.unwrap();
    assert!(all.counts.len() > 300 && all.pages.len() < 64);
}

#[tokio::test]
async fn wal_spill_rebinds_after_failed_root_cas_and_rotation() {
    let (m, ns) = setup().await;
    let key = "unit/large";
    let bytes = vec![9; wire::MAX_INLINE + 1];
    let reference = wire::Reference {
        attempt: None,
        epoch: 1,
        id: [42; 16],
        len: bytes.len() as u32,
    };
    let writes = [PreparedWrite::Put {
        key: key.into(),
        reference: reference.clone(),
        bytes: bytes.clone(),
        expected: None,
    }];
    let tx = ns.begin().await.unwrap();
    assert!(tx.stage_journaled(&writes).await.unwrap());
    m.reject_root.store(true, Ordering::SeqCst);
    assert!(ns.commit(&tx).await.is_err());
    let old = reservation_keys(&m);
    ns.close_uploads().await;
    let retry = ns.with_empty_caches();
    let tx = retry.begin().await.unwrap();
    assert!(tx.stage_journaled(&writes).await.unwrap());
    assert!(retry.commit(&tx).await.unwrap());
    ns.collect_orphans(true, 100).await.unwrap();
    assert!(
        old.iter()
            .all(|k| !m.objects.lock().unwrap().contains_key(k))
    );
    assert_eq!(
        retry
            .with_empty_caches()
            .get(key, bytes.len())
            .await
            .unwrap()
            .unwrap()
            .bytes,
        bytes
    );
}

#[tokio::test]
async fn colliding_pack_writers_cannot_adopt_or_overwrite_the_winner() {
    let (memory, first) = setup().await;
    let second = first.with_empty_caches();
    let id = first.new_pack_id(false).unwrap();
    let name = first.pack_name(id);
    assert!(matches!(
        first.put_data(&name, vec![11], None).await.unwrap(),
        PutResult::Applied(_)
    ));
    for bytes in [vec![22], vec![11]] {
        assert!(matches!(
            second.put_data(&name, bytes, None).await.unwrap(),
            PutResult::Conflict
        ));
        let tx = second.begin().await.unwrap();
        tx.put("unit/loser", vec![5], None).await.unwrap();
        tx.rc_pack(id, 1, true).unwrap();
        assert!(second.commit(&tx).await.is_err());
    }
    let tx = first.begin().await.unwrap();
    tx.rc_pack(id, 1, true).unwrap();
    tx.put("unit/winner", vec![1], None).await.unwrap();
    assert!(first.commit(&tx).await.unwrap());
    first.close_uploads().await;
    first.collect_orphans(true, 100).await.unwrap();
    assert_eq!(memory.objects.lock().unwrap()[&name].bytes, vec![11]);
    assert_eq!(bytes(&first, "unit/loser").await, None);
}

#[tokio::test]
async fn old_epoch_delete_never_targets_reused_uuid_and_keys_are_canonical() {
    let (memory, ns) = setup().await;
    let id = crate::crypto::random_uuid().unwrap();
    let old = ns.address(Kind::Value, 1, id);
    let current = ns.address(Kind::Value, 2, id);
    assert_ne!(old, current);
    assert_ne!(current, ns.address(Kind::Page, 2, id));
    assert!(!current.contains(&uuid::Uuid::from_bytes(id).simple().to_string()));
    assert_eq!(ns.parse_address(&current), Some((Kind::Value, 2, id)));
    assert_eq!(ns.parse_address(&current.to_uppercase()), None);
    let mut broken = current.clone();
    let last = broken.pop().unwrap();
    broken.push(if last == 'a' { 'b' } else { 'a' });
    assert_eq!(ns.parse_address(&broken), None);
    let mut first = ns.new_pack_id(false).unwrap();
    let old_pack = ns.pack_name(first);
    ns.put_data(&old_pack, vec![1], None).await.unwrap();
    ns.close_uploads().await;
    first[..4].copy_from_slice(&3u32.to_be_bytes());
    let new_pack = ns.pack_name(first);
    ns.put_data(&new_pack, vec![2], None).await.unwrap();
    let tx = ns.begin().await.unwrap();
    tx.put("unit/live", vec![1], None).await.unwrap();
    tx.rc_pack(first, 1, true).unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    ns.collect_orphans(true, 100).await.unwrap();
    assert!(!memory.objects.lock().unwrap().contains_key(&old_pack));
    memory.delete(&old_pack).await.unwrap();
    assert_eq!(memory.objects.lock().unwrap()[&new_pack].bytes, vec![2]);
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 1);
}

#[tokio::test]
async fn epoch_switch_after_preparation_retries_metadata_without_publishing_stale_tree() {
    let (_, ns) = setup().await;
    let writer = ns.begin().await.unwrap();
    writer.put("unit/late", vec![8; 8192], None).await.unwrap();
    let other = ns.with_empty_caches();
    other.close_uploads().await;
    assert!(!ns.commit(&writer).await.unwrap());
    assert_eq!(bytes(&other, "unit/late").await, None);
    let retry = ns.begin().await.unwrap();
    retry.put("unit/late", vec![9; 8192], None).await.unwrap();
    assert!(ns.commit(&retry).await.unwrap());
    other.collect_orphans(true, 100).await.unwrap();
    assert_eq!(bytes(&other, "unit/late").await, Some(vec![9; 8192]));
}

#[tokio::test]
async fn losing_cas_rebases_a_pack_across_rotation_while_still_open() {
    let (_, ns) = setup().await;
    let id = ns.new_pack_id(false).unwrap();
    ns.put_data(&ns.pack_name(id), vec![7], None).await.unwrap();
    let tx = ns.begin().await.unwrap();
    tx.put("unit/late", vec![1; 8192], None).await.unwrap();
    tx.rc_pack(id, 1, true).unwrap();
    let peer = ns.with_empty_caches();
    peer.tick_epoch().await;
    assert!(ns.commit(&tx).await.unwrap());
    assert_eq!(ns.metrics().cas_conflicts, 1);
    peer.tick_epoch().await;
    peer.collect_orphans(true, 100).await.unwrap();
    assert!(peer.get_data(&ns.pack_name(id), 1).await.unwrap().is_some());
    assert_eq!(bytes(&peer, "unit/late").await, Some(vec![1; 8192]));
}

#[tokio::test]
async fn orphan_batches_resume_by_epoch_and_rediscover_late_uploads() {
    let (memory, ns) = setup().await;
    let mut keys = vec![];
    for epoch in 1..=3 {
        let id = ns.new_pack_id(false).unwrap();
        let pack = ns.pack_name(id);
        ns.put_data(&pack, vec![epoch], None).await.unwrap();
        keys.push(pack);
        ns.tick_epoch().await;
    }
    ns.tick_epoch().await;
    let late = reservation_keys(&memory)
        .into_iter()
        .find(|key| key.contains(&ns.cohort(1)))
        .unwrap();
    let saved = memory.objects.lock().unwrap()[&late].clone();
    let preview = ns.collect_orphans(false, 1).await.unwrap();
    assert_eq!(
        (preview.epoch, preview.logs, preview.more_epochs),
        (Some(1), 1, true)
    );
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 0);
    for epoch in 1..=3 {
        let current = ns.with_empty_caches();
        let report = current.collect_orphans(true, 1).await.unwrap();
        assert_eq!(report.epoch, Some(epoch));
        assert_eq!(report.more_epochs, epoch != 3);
        assert_eq!(current.gc_register().await.unwrap().0.cleaned_epoch, epoch);
        for (i, k) in keys.iter().enumerate() {
            assert_eq!(
                memory.objects.lock().unwrap().contains_key(k),
                i >= epoch as usize
            );
        }
    }
    memory.objects.lock().unwrap().insert(late.clone(), saved);
    let retry = ns.collect_orphans(true, 1).await.unwrap();
    assert_eq!(
        (retry.epoch, retry.absent, retry.deleted_logs),
        (Some(1), 1, 1)
    );
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 3);
}

#[tokio::test]
async fn orphan_watermark_cannot_jump_past_unexamined_empty_cohorts() {
    let (_, ns) = setup().await;
    for _ in 0..12 {
        ns.tick_epoch().await;
    }
    let first = ns.collect_orphans(true, 1).await.unwrap();
    assert_eq!((first.epoch, first.more_epochs), (Some(8), true));
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 8);
    let preview = ns.collect_orphans(false, 1).await.unwrap();
    assert_eq!(preview.epoch, Some(11));
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 8);
    ns.collect_orphans(true, 1).await.unwrap();
    assert_eq!(ns.gc_register().await.unwrap().0.cleaned_epoch, 11);
}

#[tokio::test]
async fn epoch_count_uses_only_list_and_concurrent_probes_rotate_once() {
    let (m, ns) = setup().await;
    let start = ns.gc_root().await.unwrap().0.gc.epoch_started;
    // Synthetic pages model 50,000 logs. No log body exists to GET.
    m.virtual_objects.store(50_000, Ordering::Relaxed);
    let lists = || m.lists.load(Ordering::Relaxed);
    let before = lists();
    ns.probe_epoch(start + 59).await.unwrap();
    assert_eq!(lists(), before);
    ns.probe_epoch(start + 60).await.unwrap();
    assert_eq!(lists() - before, 4);
    let root = ns.gc_root().await.unwrap().0;
    assert_eq!((root.gc.current_epoch, root.gc.closed_epoch), (2, 0));
    let peer = ns.with_empty_caches();
    let (a, b) = tokio::join!(ns.probe_epoch(start + 120), peer.probe_epoch(start + 120));
    a.unwrap();
    b.unwrap();
    let root = ns.gc_root().await.unwrap().0;
    assert_eq!((root.gc.current_epoch, root.gc.closed_epoch), (3, 0));
    assert_eq!(root.gc.retired_at, [start + 60, start + 120]);
    m.virtual_objects.store(0, Ordering::Relaxed);
    ns.probe_epoch(start + 7260).await.unwrap();
    let root = ns.gc_root().await.unwrap().0;
    assert_eq!((root.gc.current_epoch, root.gc.closed_epoch), (4, 1));
    ns.probe_epoch(start + 7320).await.unwrap();
    let root = ns.gc_root().await.unwrap().0;
    assert_eq!((root.gc.current_epoch, root.gc.closed_epoch), (4, 2));
}

#[tokio::test]
async fn pack_can_publish_across_many_rotations_until_its_own_grace_expires() {
    let (_, ns) = setup().await;
    let ns = ns.with_epoch_target(1);
    let start = ns.gc_root().await.unwrap().0.gc.epoch_started;
    let pack = ns.new_pack_id(false).unwrap();
    ns.put_data(&ns.pack_name(pack), vec![5], None)
        .await
        .unwrap();
    for i in 1..=5 {
        if i > 1 {
            ns.put_gc("history", vec![1]).await.unwrap();
        }
        ns.probe_epoch(start + i * 60).await.unwrap();
    }
    let gc = ns.gc_root().await.unwrap().0.gc;
    assert_eq!((gc.current_epoch, gc.closed_epoch), (6, 0));
    let tx = ns.begin().await.unwrap();
    tx.put("unit/live", vec![1], None).await.unwrap();
    tx.rc_pack(pack, 1, true).unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    ns.probe_epoch(start + 7260).await.unwrap();
    ns.collect_orphans(true, 100).await.unwrap();
    assert!(ns.get_data(&ns.pack_name(pack), 1).await.unwrap().is_some());
}

#[test]
fn a_full_two_hour_window_stays_bounded_and_roundtrips() {
    let mut state = crate::format::gc::State::default();
    for n in 1..=240 {
        assert!(state.maintain(n * 60, true).unwrap());
        assert_eq!(state.closed_epoch, n.saturating_sub(120));
        state.validate(0).unwrap();
    }
    assert_eq!(state.retired_at.len(), 120);
    let root = wire::Root {
        generation: 0,
        tree: None,
        recent: vec![],
        gc: state,
        flock_leases: vec![],
    };
    let mut saved = wire::Root::decode(&root.encode().unwrap()).unwrap();
    assert_eq!(saved.gc.retired_at, root.gc.retired_at);
    saved.gc.close_all_epochs(20_000).unwrap();
    assert!(saved.gc.retired_at.is_empty());
    saved.gc.validate(0).unwrap();
}

#[test]
fn epoch_rotation_does_not_skip_grace_after_long_idle() {
    let mut state = crate::format::gc::State {
        epoch_started: 100,
        ..Default::default()
    };
    assert!(!state.maintain(99, false).unwrap());
    assert!(!state.maintain(3699, false).unwrap());
    assert!(state.maintain(100_000, false).unwrap());
    assert_eq!((state.current_epoch, state.closed_epoch), (2, 0));
    assert!(!state.maintain(103_599, false).unwrap());
    assert!(state.maintain(107_200, false).unwrap());
    assert_eq!((state.current_epoch, state.closed_epoch), (3, 1));
}

#[tokio::test]
async fn disk_rebuild_preserves_owners_and_subtrees_across_online_edits() {
    use crate::format::gc::{Identity, PackStamp};
    let (_, ns) = setup().await;
    let tx = ns.begin().await.unwrap();
    tx.put("unit/a", vec![1], None).await.unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    let (root, etag) = ns.gc_root().await.unwrap();
    let started = std::time::Instant::now();
    let n = if std::env::var_os("SIMULTAFS_TEST_LARGE_CENSUS").is_some() {
        100_000u128
    } else {
        4096
    };
    let census = Rebuild::new().unwrap();
    ns.mark_rebuild_tree(root.tree.as_ref().unwrap(), &census, 10_000, None)
        .await
        .unwrap();
    for i in 1_u128..=n {
        census.live(Identity::Inode(i.to_be_bytes()), 1).unwrap();
    }
    let stamp = PackStamp {
        owner: 1_u128.to_be_bytes(),
        birth: 1,
    };
    let pack = [42; 16];
    for inode in [1u128, 2, 1] {
        census.own(pack, &stamp, inode.to_be_bytes()).unwrap();
    }
    assert_eq!(census.owners(pack).unwrap().len(), 2);
    let mut cursor = vec![];
    loop {
        let rows = census.batch(&mut cursor).unwrap();
        if rows.is_empty() {
            break;
        }
        assert!(rows.len() <= 128);
        for row in rows {
            census.stage(row, root.generation, None).unwrap();
        }
    }
    ns.reset_checkpoint(root, etag, Census::Disk(&census))
        .await
        .unwrap();
    let rebuilt = started.elapsed();
    let before = ns
        .gc_fold(&ns.gc_root().await.unwrap().0, &[], 10_000)
        .await
        .unwrap();
    assert_eq!(before.counts[&Identity::Pack(pack)].refs, 2);
    assert!(before.pages.len() > 16);
    for i in 1_u128..=n {
        assert_eq!(before.counts[&Identity::Inode(i.to_be_bytes())].refs, 1);
    }
    let tx = ns.begin().await.unwrap();
    tx.put("unit/b", vec![2], None).await.unwrap();
    tx.rc_inode(2_u128.to_be_bytes(), 2).unwrap();
    assert!(ns.commit(&tx).await.unwrap());
    let scan = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&scan, 10_000).await.unwrap();
    let index = ns
        .gc_fold_prefix(&scan, &history, scan.generation, 10_000, false)
        .await
        .unwrap();
    eprintln!(
        "Rebuilt {n} inode rows in {rebuilt:?}, {} RC pages, {} pages loaded for a single edit",
        before.pages.len(),
        index.pages.len()
    );
    assert!(index.pages.len() < before.pages.len());
    assert_eq!(index.counts[&Identity::Inode(2_u128.to_be_bytes())].refs, 2);
}

#[tokio::test]
async fn orphan_gc_routes_a_late_rc_reservation_and_rejects_a_false_locator() {
    use crate::format::gc::{Identity, IndexPage, Rows};
    let (m, ns) = setup().await;
    let tx = ns.begin().await.unwrap();
    tx.put("unit/a", vec![1], None).await.unwrap();
    for i in 1u128..=2048 {
        tx.rc_inode(i.to_be_bytes(), 1).unwrap();
    }
    assert!(ns.commit(&tx).await.unwrap());
    let root = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&root, 3000).await.unwrap();
    let index = ns.gc_fold(&root, &history, 3000).await.unwrap();
    let retired = history
        .iter()
        .map(|(r, _)| ns.gc_key("history", r))
        .collect();
    assert!(ns.gc_install(&root, &index, &retired).await.unwrap());
    ns.gc_resume(3000).await.unwrap();
    let g = ns.gc_register().await.unwrap().0;
    let head = g.rc.unwrap();
    let root = IndexPage::decode(&ns.get_gc("rc", &head).await.unwrap()).unwrap();
    let Rows::Branch(children) = root.rows else {
        panic!("expected a real branch")
    };
    assert!(children.len() >= 16);
    let key = ns.gc_key("rc", &children[1].page);
    let mut target = None;
    for k in reservation_keys(&m) {
        let mut log = ns.get_reservation(&k).await.unwrap();
        log.members.retain(|v| v.key == key);
        if !log.members.is_empty() {
            target = Some((k, log));
            break;
        }
    }
    let (log_key, mut log) = target.unwrap();
    assert_eq!(
        log.members[0].rc.as_ref().unwrap().first.as_ref(),
        Some(&children[1].first)
    );
    ns.close_uploads().await;
    ns.collect_orphans(true, 3000).await.unwrap();
    assert!(m.objects.lock().unwrap().contains_key(&key));
    // A late log can arrive after this cohort was drained. Keep the
    // workload isolated from the other reservations of the initial build.
    let restore = |log: &crate::format::gc::Reservation| {
        let bytes = ns.seal_gc(&log_key, &log.encode().unwrap()).unwrap();
        m.objects.lock().unwrap().insert(
            log_key.clone(),
            StoredObject {
                bytes,
                etag: "late".into(),
            },
        );
    };
    restore(&log);
    let start = m.gets.load(Ordering::SeqCst);
    let report = ns.collect_orphans(false, 3).await.unwrap();
    assert_eq!(report.marked, 1);
    let partial = m.gets.load(Ordering::SeqCst) - start;
    let first = log.members[0].rc.as_mut().unwrap();
    first.first = Some(Identity::Inode([0xff; 16]));
    restore(&log);
    let err = ns.collect_orphans(true, 100).await.unwrap_err();
    assert!(err.to_string().contains("locator mismatch"), "{err}");
    assert!(m.objects.lock().unwrap().contains_key(&key));
    // V1 reservations have no locator. They must still protect the page.
    log.members[0].rc = None;
    restore(&log);
    assert!(ns.collect_orphans(false, 3).await.is_err());
    let start = m.gets.load(Ordering::SeqCst);
    assert_eq!(ns.collect_orphans(false, 100).await.unwrap().marked, 1);
    let legacy = m.gets.load(Ordering::SeqCst) - start;
    assert_eq!(legacy - partial, children.len() as u64 - 1);
    eprintln!("Orphan pass with one RC reservation: {partial} GETs vs {legacy} without location");
}

#[tokio::test]
async fn rc_legacy_checkpoint_requires_rebuild_before_online_deletion() {
    let (m, ns) = setup().await;
    ns.put("unit/a", vec![7], None).await.unwrap();
    let scan = ns.gc_begin().await.unwrap();
    let history = ns.gc_history(&scan, 100).await.unwrap();
    let index = ns.gc_fold(&scan, &history, 100).await.unwrap();
    assert!(
        ns.gc_install(&scan, &index, &BTreeSet::new())
            .await
            .unwrap()
    );
    ns.gc_resume(100).await.unwrap();
    let head = ns.gc_register().await.unwrap().0.rc.unwrap();
    let key = ns.gc_key("rc", &head);
    let mut legacy = ns.get_gc("rc", &head).await.unwrap();
    // V1 and V2 leaves share the same row layout.
    legacy[8..10].copy_from_slice(&1u16.to_le_bytes());
    m.objects.lock().unwrap().get_mut(&key).unwrap().bytes = ns.seal_gc(&key, &legacy).unwrap();
    ns.close_uploads().await;
    let cause = ns.collect_orphans(true, 100).await.unwrap_err();
    assert!(cause.to_string().contains("legacy radix"), "{cause}");
    assert!(m.objects.lock().unwrap().contains_key(&key));
    let (root, etag) = ns.gc_root().await.unwrap();
    let census = Rebuild::new().unwrap();
    ns.mark_rebuild_tree(root.tree.as_ref().unwrap(), &census, 100, None)
        .await
        .unwrap();
    let mut cursor = vec![];
    for row in census.batch(&mut cursor).unwrap() {
        census.stage(row, root.generation, None).unwrap();
    }
    ns.reset_checkpoint(root, etag, Census::Disk(&census))
        .await
        .unwrap();
    ns.gc_fold(&ns.gc_root().await.unwrap().0, &[], 100)
        .await
        .unwrap();
}

#[tokio::test]
async fn rc_pinned_child_becomes_root_without_changing_its_reservation() {
    use crate::format::gc::{Count, Identity, IndexPage, Rows};
    let (m, ns) = setup().await;
    ns.put("unit/a", vec![1], None).await.unwrap();
    let (root, etag) = ns.gc_root().await.unwrap();
    let history = ns.gc_history(&root, 1000).await.unwrap();
    let mut index = ns.gc_fold(&root, &history, 1000).await.unwrap();
    for i in 1u128..=300 {
        index.counts.insert(
            Identity::Inode(i.to_be_bytes()),
            Count {
                death: Some(root.generation),
                snapshot_rc: 1,
                ..Default::default()
            },
        );
    }
    ns.reset_checkpoint(root, etag, Census::Memory(&index))
        .await
        .unwrap();
    let old = ns.gc_register().await.unwrap().0.pinned.unwrap();
    let page = IndexPage::decode(&ns.get_gc("rc", &old).await.unwrap()).unwrap();
    let Rows::Branch(children) = page.rows else {
        panic!("expected a branch")
    };
    let keep = &children[0];
    let key = ns.gc_key("rc", &keep.page);
    let (root, etag) = ns.gc_root().await.unwrap();
    let mut index = ns.gc_fold(&root, &[], 1000).await.unwrap();
    index.counts.retain(|id, c| c.refs > 0 || *id <= keep.last);
    ns.reset_checkpoint(root, etag, Census::Memory(&index))
        .await
        .unwrap();
    assert_eq!(
        ns.gc_register().await.unwrap().0.pinned.as_ref(),
        Some(&keep.page)
    );
    ns.close_uploads().await;
    let report = ns.collect_orphans(true, 1000).await.unwrap();
    assert!(report.marked >= 2);
    let objects = m.objects.lock().unwrap();
    assert!(objects.contains_key(&key));
    assert!(!objects.contains_key(&ns.gc_key("rc", &old)));
}

#[tokio::test]
async fn delta_index_retires_all_pages_with_only_branch_reads() {
    use crate::format::{codec, gc::DeltaPage};

    let (memory, ns) = setup().await;
    for i in 0..140 {
        ns.put(&format!("unit/k{i}"), vec![1], None).await.unwrap();
    }
    let capture = ns.gc_begin().await.unwrap();
    let window = ns
        .gc_window(&capture, 1000, 0, 1, usize::MAX, u64::MAX)
        .await
        .unwrap();
    ns.gc_finish_indexed(&capture, &window.additions, 1000)
        .await
        .unwrap();
    let root = ns.gc_register().await.unwrap().0.delta.unwrap();
    assert_eq!(root.height, 1);
    let bytes = ns.get_gc("history", &root.page).await.unwrap();
    let DeltaPage::Branch(leaves) =
        codec::unframe(b"SMTFSDIX", 1, crate::btree::MAX_BYTES, &bytes).unwrap()
    else {
        panic!("expected a branch")
    };
    assert!(leaves.len() > 1);

    ns.close_uploads().await;
    let capture = ns.gc_begin().await.unwrap();
    let all = ns
        .gc_window(&capture, 1000, u64::MAX, 0, usize::MAX, u64::MAX)
        .await
        .unwrap();
    let index = ns.gc_fold(&capture, &all.prefix, 1000).await.unwrap();
    let before = memory.history_gets.load(Ordering::Relaxed);
    assert!(
        ns.gc_install(&capture, &index, &Default::default())
            .await
            .unwrap()
    );
    assert_eq!(memory.history_gets.load(Ordering::Relaxed) - before, 1);
    ns.gc_resume(1000).await.unwrap();
    let objects = memory.objects.lock().unwrap();
    for child in std::iter::once(&root).chain(&leaves) {
        assert!(!objects.contains_key(&ns.gc_key("history", &child.page)));
    }
}

#[tokio::test]
async fn delta_index_skips_retained_history_and_joins_a_new_winning_tail() {
    let (memory, ns) = setup().await;
    for i in 0..140 {
        ns.put(&format!("unit/k{i}"), vec![1], None).await.unwrap();
    }
    let capture = ns.gc_begin().await.unwrap();
    let window = ns
        .gc_window(&capture, 1000, 0, 1, usize::MAX, u64::MAX)
        .await
        .unwrap();
    assert_eq!(window.additions.len(), 140);
    assert!(window.prefix.is_empty());
    ns.gc_finish_indexed(&capture, &window.additions, 1000)
        .await
        .unwrap();
    let first = ns.gc_register().await.unwrap().0.delta.unwrap();
    assert!(first.height > 0);
    ns.put("unit/tail", vec![2], None).await.unwrap();
    let capture = ns.gc_begin().await.unwrap();
    let before = memory.gets.load(Ordering::Relaxed);
    let window = ns
        .gc_window(&capture, 1000, 0, 1, usize::MAX, u64::MAX)
        .await
        .unwrap();
    assert_eq!(window.total, 141);
    assert_eq!(window.additions.len(), 1);
    assert!(memory.gets.load(Ordering::Relaxed) - before <= 4);
    assert!(
        ns.gc_window(&capture, 140, 0, 1, usize::MAX, u64::MAX)
            .await
            .is_err()
    );
    let history = ns.gc_history(&capture, 1000).await.unwrap();
    let mut partial = ns
        .gc_fold_prefix(&capture, &history, 75, 1000, false)
        .await
        .unwrap();
    partial.delta_additions = window.additions;
    assert!(
        ns.gc_install(&capture, &partial, &Default::default())
            .await
            .unwrap()
    );
    ns.gc_resume(1000).await.unwrap();
    let remaining = ns.gc_register().await.unwrap().0.delta.unwrap();
    assert_eq!((remaining.first, remaining.last), (75, 140));
    let capture = ns.gc_begin().await.unwrap();
    let all = ns
        .gc_window(&capture, 1000, u64::MAX, 0, usize::MAX, u64::MAX)
        .await
        .unwrap();
    let linked = ns.gc_history(&capture, 1000).await.unwrap();
    assert!(
        all.prefix
            .iter()
            .map(|p| &p.0)
            .eq(linked.iter().map(|p| &p.0))
    );
    let index = ns.gc_fold(&capture, &all.prefix, 1000).await.unwrap();
    assert!(
        ns.gc_install(&capture, &index, &Default::default())
            .await
            .unwrap()
    );
    assert!(ns.gc_register().await.unwrap().0.delta.is_none());
}

#[tokio::test]
async fn reservation_writes_signal_one_async_probe_without_waiting_for_list() {
    let (memory, ns) = setup().await;
    let mut probes = ns.reservation_probes();
    let lists = memory.lists.load(Ordering::SeqCst);
    assert!(!probes.has_changed().unwrap());
    for i in 0..3 {
        let key = ns.pack_name(ns.new_pack_id(false).unwrap());
        ns.put_data(&key, vec![i], None).await.unwrap();
        assert_eq!(probes.has_changed().unwrap(), i == 0);
        probes.borrow_and_update();
    }
    assert_eq!(memory.lists.load(Ordering::SeqCst), lists);
}

#[tokio::test]
async fn oversized_epoch_is_preserved_and_retried_after_budget_increase() {
    use crate::format::gc::Deferral;
    let (m, ns) = setup().await;
    let mut keys = vec![];
    for epoch in 1..=2 {
        for _ in 0..(3 - epoch) {
            let key = ns.pack_name(ns.new_pack_id(false).unwrap());
            ns.put_data(&key, vec![1], None).await.unwrap();
            keys.push(key);
        }
        ns.tick_epoch().await;
    }
    ns.tick_epoch().await;
    let before = reservation_keys(&m);
    let preview = ns.collect_orphans(false, 1).await.unwrap();
    assert_eq!(preview.budget_min_members, Some(2));
    assert!(preview.more_epochs);
    let g = ns.gc_register().await.unwrap().0;
    assert_eq!(g.cleaned_epoch, 0);
    assert!(g.deferred_epochs.is_empty());
    let first = ns.collect_orphans(true, 1).await.unwrap();
    assert_eq!(first.cleaned_epoch, 1);
    assert!(first.more_epochs);
    assert_eq!(first.deleted_objects + first.deleted_logs, 0);
    assert_eq!(reservation_keys(&m), before);
    assert_eq!(
        first.deferred_epochs[0].reason,
        Deferral::BudgetExceeded { min_members: 2 }
    );
    let peer = ns.with_empty_caches();
    let second = peer.collect_orphans(true, 1).await.unwrap();
    assert_eq!(second.cleaned_epoch, 2);
    assert_eq!(second.deleted_objects, 1);
    assert_eq!(second.deferred_epochs, first.deferred_epochs);
    assert!(
        keys[..2]
            .iter()
            .all(|k| m.objects.lock().unwrap().contains_key(k))
    );
    assert!(!m.objects.lock().unwrap().contains_key(&keys[2]));
    let waiting = peer.collect_orphans(true, 1).await.unwrap();
    assert_eq!(waiting.epoch, None);
    let retry = peer.collect_orphans(true, 2).await.unwrap();
    assert_eq!(
        (retry.epoch, retry.deleted_objects, retry.deleted_logs),
        (Some(1), 2, 2)
    );
    assert_eq!(retry.cleaned_epoch, 2);
    assert!(retry.deferred_epochs.is_empty());
    assert!(reservation_keys(&m).is_empty());
}

#[tokio::test]
async fn cold_batch_reads_only_the_index_path_and_selected_history() {
    let (memory, ns) = setup().await;
    for i in 0..150 {
        ns.put(&format!("unit/entry{i}"), vec![1], None)
            .await
            .unwrap();
    }
    let root = ns.gc_begin().await.unwrap();
    let first = ns.gc_window(&root, 1000, u64::MAX, 0, 5, 1).await.unwrap();
    assert!(first.more);
    assert_eq!(first.prefix.len(), 1);
    assert_eq!(first.boundary.generation, 1);
    let mut index = ns
        .gc_fold_prefix(&first.boundary, &first.prefix, 1, 1000, false)
        .await
        .unwrap();
    index.delta_additions = first.additions.into_iter().skip(1).collect();
    assert!(
        ns.gc_install(&root, &index, &Default::default())
            .await
            .unwrap()
    );
    ns.gc_resume(1000).await.unwrap();
    let peer = ns.with_empty_caches();
    let root = peer.gc_begin().await.unwrap();
    let before = memory.history_gets.load(Ordering::Relaxed);
    let second = peer
        .gc_window(&root, 1000, u64::MAX, 0, 2, u64::MAX)
        .await
        .unwrap();
    let reads = memory.history_gets.load(Ordering::Relaxed) - before;
    assert!(reads <= 4, "two histories and a two-page path, got {reads}");
    assert_eq!(second.total, 149);
    assert!(second.more && second.additions.is_empty());
    assert_eq!(second.boundary.generation, 3);
    assert_eq!(
        second
            .prefix
            .iter()
            .map(|(_, h)| h.generation)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    let full = peer.gc_history(&root, 1000).await.unwrap();
    assert_eq!(second.boundary.tree, full[full.len() - 3].1.tree);
}
