use super::*;
use crate::storage::s3::ConnectionError;
use serde::{Deserialize, Serialize};
use std::sync::{Mutex, atomic::AtomicBool};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Entry {
    key: u64,
    value: Vec<u8>,
}
#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct Child {
    first: u64,
    last: u64,
    count: u64,
    id: [u8; 16],
    len: u32,
}
#[derive(Serialize, Deserialize)]
enum Page {
    Leaf(Vec<Entry>),
    Branch(Vec<Child>),
}
#[derive(Clone)]
struct TestTree;
impl Spec for TestTree {
    type Key = u64;
    type Entry = Entry;
    type Child = Child;
    type Page = Page;
    fn key(entry: &Entry) -> &u64 {
        &entry.key
    }
    fn last(c: &Child) -> Option<&u64> {
        Some(&c.last)
    }
    fn first(child: &Child) -> &u64 {
        &child.first
    }
    fn address(child: &Child) -> Address {
        Address {
            epoch: 0,
            id: child.id,
            len: child.len,
        }
    }
    fn view(page: &Page) -> View<'_, Entry, Child> {
        match page {
            Page::Leaf(v) => View::Leaf(v),
            Page::Branch(v) => View::Branch(v),
        }
    }
    fn leaf(v: Vec<Entry>) -> Page {
        Page::Leaf(v)
    }
    fn branch(v: Vec<Child>) -> Page {
        Page::Branch(v)
    }
    fn encode(page: &Page) -> Result<Vec<u8>, FormatError> {
        Ok(postcard::to_allocvec(page)?)
    }
    fn summarize(page: &Page, address: Address, _: u8) -> Result<Child, FormatError> {
        let (first, last, count) = match page {
            Page::Leaf(v) => (
                v.first().unwrap().key,
                v.last().unwrap().key,
                v.len() as u64,
            ),
            Page::Branch(v) => (
                v.first().unwrap().first,
                v.last().unwrap().last,
                v.iter().map(|c| c.count).sum(),
            ),
        };
        Ok(Child {
            first,
            last,
            count,
            id: address.id,
            len: address.len,
        })
    }
}
#[derive(Default)]
struct Memory {
    pages: Mutex<BTreeMap<[u8; 16], Loaded<TestTree>>>,
    fail: AtomicBool,
}
impl Store<TestTree> for Memory {
    type Error = ConnectionError;
    type Writes = Vec<Address>;
    fn invalid(&self, reason: &'static str) -> ConnectionError {
        reason.into()
    }
    fn too_large(&self) -> ConnectionError {
        "too large".into()
    }
    fn conflict(&self) -> ConnectionError {
        "precondition".into()
    }
    fn load<'a>(
        &'a self,
        input: &'a Input<TestTree>,
    ) -> BoxFuture<'a, Result<(Arc<Page>, u8), ConnectionError>> {
        Box::pin(async move {
            let (page, height) = self
                .pages
                .lock()
                .unwrap()
                .get(&input.address.id)
                .cloned()
                .ok_or("missing page")?;
            if let Some((child, expected_height)) = &input.expected
                && (*expected_height != height
                    || TestTree::summarize(&page, input.address, height)?.ne(child))
            {
                return Err("bad child summary".into());
            }
            Ok((page, height))
        })
    }
    fn stage<'a>(
        &'a self,
        node: &'a Node<TestTree>,
        writes: &'a mut Vec<Address>,
    ) -> BoxFuture<'a, Result<(), ConnectionError>> {
        Box::pin(async move {
            if self.fail.load(Ordering::Relaxed) {
                return Err("injected upload failure".into());
            }
            let address = TestTree::address(&node.child);
            self.pages.lock().unwrap().insert(
                address.id,
                (node.page.as_ref().unwrap().clone(), node.height),
            );
            writes.push(address);
            Ok(())
        })
    }
}
fn entries(count: u64) -> Vec<Entry> {
    (0..count)
        .map(|key| Entry {
            key,
            value: vec![(key % 251) as u8; 2048],
        })
        .collect()
}
fn contents(store: &Memory, root: &Root<TestTree>) -> BTreeMap<u64, Vec<u8>> {
    let mut stack = vec![(root.child.clone(), root.height)];
    let mut out = BTreeMap::new();
    while let Some((child, height)) = stack.pop() {
        let (page, actual) = store.pages.lock().unwrap().get(&child.id).cloned().unwrap();
        assert_eq!(height, actual);
        assert_eq!(TestTree::encode(&page).unwrap().len(), child.len as usize);
        match page.as_ref() {
            Page::Leaf(v) => {
                assert_eq!(height, 0);
                assert!(v.len() <= MAX_ITEMS);
                for e in v {
                    assert!(out.insert(e.key, e.value.clone()).is_none());
                }
            }
            Page::Branch(v) => {
                assert!(height > 0);
                assert!(v.len() <= MAX_ITEMS);
                stack.extend(v.iter().cloned().map(|c| (c, height - 1)));
            }
        }
    }
    out
}

#[test]
fn packing_respects_variable_bytes_and_rebalances_the_tail() {
    for packing in [
        DEFAULT_PACKING,
        Packing::new(64, 4096 - 64),
        Packing::new(96, 4096 - 64),
    ] {
        for value_size in [1, 256] {
            let values = vec![vec![0u8; value_size]; MAX_ITEMS + 1];
            let dense = groups(values.clone(), packing, false, encoded_size).unwrap();
            let balanced = groups(values, packing, true, encoded_size).unwrap();
            assert_eq!(dense.iter().map(Vec::len).sum::<usize>(), MAX_ITEMS + 1);
            assert_eq!(balanced.iter().map(Vec::len).sum::<usize>(), MAX_ITEMS + 1);
            for group in &balanced {
                assert!(group.len() <= packing.max_items);
                assert!(
                    group
                        .iter()
                        .map(|e| encoded_size(e).unwrap())
                        .sum::<usize>()
                        <= packing.target_bytes - FRAME_RESERVE
                );
            }
            let tail = &balanced[balanced.len() - 2..];
            assert!(tail[0].len().abs_diff(tail[1].len()) <= 1);
        }
        assert!(groups(vec![vec![0u8; MAX_BYTES]], packing, true, encoded_size).is_err());
    }
}

#[tokio::test]
async fn multi_level_edits_merge_and_collapse_without_changing_a_pinned_root() {
    let memory = Memory::default();
    let engine = Engine::<TestTree, _>::new(&memory);
    // Keep more than one branch of leaves even when the byte target changes.
    let count = ((MAX_ITEMS + 1) * (TARGET_BYTES / 2048)) as u64;
    let cut = count - 80;
    let original = entries(count);
    let mut expected: BTreeMap<_, _> = original.iter().map(|e| (e.key, e.value.clone())).collect();
    let root = engine
        .build(original, &mut Vec::new())
        .await
        .unwrap()
        .root
        .unwrap();
    assert!(root.height >= 2);
    let pinned = contents(&memory, &root);
    let mut changes = BTreeMap::new();
    for key in 0..cut {
        changes.insert(key, Change::any(None));
        expected.remove(&key);
    }
    for key in cut..count {
        let e = Entry {
            key,
            value: vec![255; 50],
        };
        expected.insert(key, e.value.clone());
        changes.insert(key, Change::any(Some(e)));
    }
    let edit = engine
        .apply(
            Some(Input::child(root.child.clone(), root.height)),
            changes,
            &mut Prepared::new(),
            &mut Vec::new(),
        )
        .await
        .unwrap();
    let finished = engine.finish(edit, &mut Vec::new()).await.unwrap();
    let next = finished.root.unwrap();
    assert!(next.height < root.height);
    assert_eq!(contents(&memory, &next), expected);
    assert_eq!(contents(&memory, &root), pinned);
    let changes = expected
        .keys()
        .map(|&key| (key, Change::any(None)))
        .collect();
    let edit = engine
        .apply(
            Some(Input::child(next.child, next.height)),
            changes,
            &mut Prepared::new(),
            &mut Vec::new(),
        )
        .await
        .unwrap();
    assert!(
        engine
            .finish(edit, &mut Vec::new())
            .await
            .unwrap()
            .root
            .is_none()
    );
    assert_eq!(contents(&memory, &root), pinned);
}

#[tokio::test]
async fn failed_preconditions_and_uploads_preserve_the_old_tree_and_noops_reuse_pages() {
    let memory = Memory::default();
    let engine = Engine::<TestTree, _>::new(&memory);
    let root = engine
        .build(entries(4), &mut Vec::new())
        .await
        .unwrap()
        .root
        .unwrap();
    let pinned = contents(&memory, &root);
    let input = Input::child(root.child.clone(), root.height);
    let mut writes = Vec::new();
    let changes = BTreeMap::from([(0, Change::exact(None, None))]);
    assert!(
        engine
            .apply(
                Some(input.clone()),
                changes,
                &mut Prepared::new(),
                &mut writes
            )
            .await
            .is_err()
    );
    assert!(writes.is_empty());
    let changes = BTreeMap::from([(
        0,
        Change::any(Some(Entry {
            key: 0,
            value: pinned[&0].clone(),
        })),
    )]);
    let edit = engine
        .apply(
            Some(input.clone()),
            changes,
            &mut Prepared::new(),
            &mut writes,
        )
        .await
        .unwrap();
    let unchanged = engine
        .finish(edit, &mut writes)
        .await
        .unwrap()
        .root
        .unwrap();
    assert_eq!(unchanged.child.id, root.child.id);
    assert!(writes.is_empty());
    let changes = BTreeMap::from([(
        0,
        Change::any(Some(Entry {
            key: 0,
            value: vec![9; 2048],
        })),
    )]);
    let mut prepared = Prepared::new();
    let edit = engine
        .apply(
            Some(input.clone()),
            changes.clone(),
            &mut prepared,
            &mut writes,
        )
        .await
        .unwrap();
    let mut wrong = input;
    wrong.expected.as_mut().unwrap().0.last += 1;
    assert!(
        engine
            .apply(Some(wrong), changes, &mut prepared, &mut writes)
            .await
            .is_err()
    );
    memory.fail.store(true, Ordering::Relaxed);
    assert!(engine.finish(edit, &mut writes).await.is_err());
    assert_eq!(contents(&memory, &root), pinned);
}

#[tokio::test]
async fn streaming_build_consumes_a_fallible_cursor_in_order() {
    let store = Memory::default();
    let engine = Engine::<TestTree, _>::new(&store);
    let mut writes = vec![];
    assert!(
        engine
            .build_sorted(std::iter::empty(), &mut writes)
            .await
            .unwrap()
            .root
            .is_none()
    );
    let source = (0..3000).map(|key| {
        if key == 100 {
            assert!(!store.pages.lock().unwrap().is_empty());
        }
        Ok(Entry {
            key,
            value: vec![1; 2048],
        })
    });
    let root = engine
        .build_sorted(source, &mut writes)
        .await
        .unwrap()
        .root
        .unwrap();
    assert!(root.height >= 2);
    assert_eq!(contents(&store, &root).len(), 3000);
    let duplicate = entries(50)
        .into_iter()
        .map(Ok)
        .chain([Ok(entries(50).pop().unwrap())]);
    assert!(engine.build_sorted(duplicate, &mut writes).await.is_err());
    let failed = entries(50)
        .into_iter()
        .map(Ok)
        .chain([Err("cursor failed".into())]);
    assert!(engine.build_sorted(failed, &mut writes).await.is_err());
}

#[tokio::test]
async fn sparse_reads_and_range_removal_do_not_fetch_a_covered_branch() {
    let store = Memory::default();
    let engine = Engine::<TestTree, _>::new(&store);
    let mut writes = vec![];
    let root = engine
        .build(entries(5000), &mut writes)
        .await
        .unwrap()
        .root
        .unwrap();
    let input = Input::child(root.child.clone(), root.height);
    let page = store.load(&input).await.unwrap().0;
    let Page::Branch(children) = page.as_ref() else {
        panic!()
    };
    let middle = children[1].clone();
    let missing = store.pages.lock().unwrap().remove(&middle.id).unwrap();
    let keys = std::collections::BTreeSet::from([0, 10, 4999, 5000]);
    let found = engine.get_many(input.clone(), &keys).await.unwrap();
    assert_eq!(found.keys().copied().collect::<Vec<_>>(), vec![0, 10, 4999]);
    assert_eq!(
        engine.get(input.clone(), 4999).await.unwrap().unwrap().key,
        4999
    );
    let mut cursor = engine.range(input, 5..27);
    let mut keys = vec![];
    while let Some(rows) = cursor.next_batch(|_| Ok(true)).await.unwrap() {
        keys.extend(rows.into_iter().map(|e| e.key));
    }
    assert_eq!(keys, (5..27).collect::<Vec<_>>());
    let cut = middle.first - 3..middle.last + 5;
    let out = engine
        .remove_range(root, cut.clone(), &mut writes)
        .await
        .unwrap();
    assert!(out.detached.iter().any(|r| r.child == middle));
    assert!(out.finished.retired.iter().all(|a| a.id != middle.id));
    let kept = out.finished.root.unwrap();
    assert_eq!(
        contents(&store, &kept).into_keys().collect::<Vec<_>>(),
        (0..5000).filter(|k| !cut.contains(k)).collect::<Vec<_>>()
    );
    store.pages.lock().unwrap().insert(middle.id, missing);
    writes.clear();
    let out = engine
        .remove_range(kept, 0..5000, &mut writes)
        .await
        .unwrap();
    assert!(out.finished.root.is_none() && out.detached.len() == 1 && writes.is_empty());
}
