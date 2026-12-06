use super::namespace::*;
use super::{
    BoxFuture, ObjectStore,
    s3::{ConnectionError, ListedObject, ObjectPage, PutResult, StoredObject},
};
use crate::crypto::{SecretKey, encryption};
use std::{
    collections::BTreeMap,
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
    reject_root: AtomicBool,
    lose_root: AtomicBool,
    root_gate: Mutex<Option<(Arc<tokio::sync::Barrier>, usize)>>,
}
impl ObjectStore for Memory {
    fn get<'a>(
        &'a self,
        key: &'a str,
        limit: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>>> {
        Box::pin(async move {
            self.gets.fetch_add(1, Ordering::SeqCst);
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
            if objects.get(key).map(|v| v.etag.as_str()) != expected {
                return Ok(PutResult::Conflict);
            }
            let etag = format!("\"{}\"", self.serial.fetch_add(1, Ordering::SeqCst));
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
        _: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage>> {
        Box::pin(async move {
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
    store.get(key, 1024).await.unwrap().map(|o| o.bytes)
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
    assert!(n.sweep_versions().await.unwrap() >= 3);
    assert_eq!(m.objects.lock().unwrap().len(), 1);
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
async fn radix_splits_path_copies_and_deletes_preserve_all_other_values() {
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
    assert!(n.sweep_versions().await.unwrap() > 90);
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
async fn preflight_rebases_disjoint_work_before_uploading_pages() {
    let (m, n) = setup().await;
    let seed = n.begin().await.unwrap();
    for i in 0..160 {
        seed.put(&format!("unit/k{i:04}"), vec![0], None)
            .await
            .unwrap();
    }
    assert!(n.commit(&seed).await.unwrap());
    let first = "k0000";
    let second = (1..160)
        .map(|i| format!("k{i:04}"))
        .find(|key| {
            crate::format::namespace::slot(&crate::format::namespace::hash(key), 0)
                != crate::format::namespace::slot(&crate::format::namespace::hash(first), 0)
        })
        .unwrap();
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
            .filter(|k| k.contains("/namespace/pages/"))
            .count()
    };
    let before = pages();
    assert!(n.commit(&b).await.unwrap());
    // Preflight skips the obsolete root: only the private leaf + current root page.
    assert_eq!(pages() - before, 2);
    assert_eq!(bytes(&n, &ka).await, Some(vec![1]));
    assert_eq!(bytes(&n, &kb).await, Some(vec![2]));
    assert_eq!(n.metrics().rebases, 1);

    // Force both clients past preflight and preparation before either root PUT.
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
            .filter(|k| k.contains("/namespace/objects/"))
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
        2,
        "no revision reupload after CAS failure"
    );
    assert_eq!(n.metrics().cas_conflicts, 1);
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
async fn obsolete_read_set_does_not_upload_any_preparations() {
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
    assert_eq!(m.serial.load(Ordering::SeqCst), before);
    assert!(bytes(&n, "unit/child").await.is_none());
}
