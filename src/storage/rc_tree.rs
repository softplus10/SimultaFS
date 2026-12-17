//! Shared B+Tree adapter for live and snapshot-only reference counts.
//! The checkpoint CAS is the only publication point, even for a bulk load.
use super::*;
use crate::{
    btree::{self, Address, Change, Engine, Input, Node, Spec, Store, View},
    format::{
        gc::{Count, Identity, IndexPage, RcChild, ReservedObject, Rows},
        header::FormatError,
    },
};
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicUsize;
use tokio::task::JoinSet;

pub(super) fn address(r: &Reference) -> Address {
    Address {
        epoch: r.epoch,
        id: r.id,
        len: r.len,
    }
}
pub(super) fn reference(a: Address) -> Reference {
    Reference {
        epoch: a.epoch,
        id: a.id,
        len: a.len,
        attempt: None,
    }
}
#[derive(Clone)]
struct Tree;
impl Spec for Tree {
    type Key = Identity;
    type Entry = (Identity, Count);
    type Page = IndexPage;
    type Child = RcChild;
    fn key(entry: &Self::Entry) -> &Identity {
        &entry.0
    }
    fn first(child: &RcChild) -> &Identity {
        &child.first
    }
    fn address(child: &RcChild) -> Address {
        address(&child.page)
    }
    fn view(page: &IndexPage) -> View<'_, Self::Entry, RcChild> {
        match &page.rows {
            Rows::Counts(rows) => View::Leaf(rows),
            Rows::Branch(children) => View::Branch(children),
        }
    }
    fn leaf(rows: Vec<Self::Entry>) -> IndexPage {
        IndexPage {
            rows: Rows::Counts(rows),
        }
    }
    fn branch(children: Vec<RcChild>) -> IndexPage {
        IndexPage {
            rows: Rows::Branch(children),
        }
    }
    fn encode(page: &IndexPage) -> std::result::Result<Vec<u8>, FormatError> {
        page.encode()
    }
    fn summarize(
        page: &IndexPage,
        addr: Address,
        height: u8,
    ) -> std::result::Result<RcChild, FormatError> {
        let (first, last) = page
            .bounds()
            .ok_or(FormatError::Invalid("empty RC child"))?;
        if height != page.height() {
            return Err(FormatError::Invalid("RC height"));
        }
        Ok(RcChild {
            first: first.clone(),
            last: last.clone(),
            page: reference(addr),
            height,
            pinned: page.location().pinned,
        })
    }
}

pub(super) fn check_page(
    page: &IndexPage,
    addr: Address,
    expected: Option<&RcChild>,
    pinned: bool,
    applied: u64,
) -> Result<()> {
    if page.location().pinned != pinned
        || (page.bounds().is_none() && (pinned || expected.is_some()))
    {
        return Err("invalid RC partition or empty child".into());
    }
    if let Some(child) = expected
        && &Tree::summarize(page, addr, child.height)? != child
    {
        return Err("RC child summary mismatch".into());
    }
    if let Rows::Counts(rows) = &page.rows
        && rows.iter().any(|(_, c)| {
            c.birth > applied || c.last_loss > applied || c.death.is_some_and(|d| d > applied)
        })
    {
        return Err("RC generation beyond checkpoint".into());
    }
    Ok(())
}

struct Adapter<'a> {
    owner: &'a NamespaceStore,
    pinned: bool,
    applied: u64,
    remaining_reads: &'a AtomicUsize,
    loaded: &'a BTreeMap<Address, Arc<IndexPage>>,
}
type Uploads = JoinSet<Result<()>>;
impl Store<Tree> for Adapter<'_> {
    type Error = ConnectionError;
    type Writes = Uploads;
    fn epoch(&self) -> u64 {
        self.owner.current_epoch()
    }
    fn invalid(&self, reason: &'static str) -> ConnectionError {
        reason.into()
    }
    fn too_large(&self) -> ConnectionError {
        "RC page too large".into()
    }
    fn conflict(&self) -> ConnectionError {
        "RC precondition failed".into()
    }
    fn load<'a>(&'a self, input: &'a Input<Tree>) -> BoxFuture<'a, Result<btree::Loaded<Tree>>> {
        Box::pin(async move {
            let page = match self.loaded.get(&input.address) {
                Some(page) => page.clone(),
                None => {
                    // Gap insertions and local merges can visit pages outside
                    // the folded ranges. Charge them to the same scan budget.
                    self.remaining_reads
                        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                        .map_err(|_| "GC index read limit")?;
                    self.owner.load_rc_page(&reference(input.address)).await?
                }
            };
            if let Some((child, height)) = &input.expected
                && child.height != *height
            {
                return Err("invalid RC child height".into());
            }
            check_page(
                &page,
                input.address,
                input.expected.as_ref().map(|(c, _)| c),
                self.pinned,
                self.applied,
            )?;
            let height = page.height();
            Ok((page, height))
        })
    }
    fn stage<'a>(
        &'a self,
        node: &'a Node<Tree>,
        writes: &'a mut Uploads,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if writes.len() >= 4 {
                writes.join_next().await.unwrap()??;
            }
            let page = node.page.as_ref().ok_or("missing RC page")?;
            let plain = node.plain.as_ref().ok_or("missing RC encoding")?;
            check_page(
                page,
                Tree::address(&node.child),
                Some(&node.child),
                self.pinned,
                self.applied,
            )?;
            let owner = self.owner.clone();
            let key = owner.gc_key("rc", &node.child.page);
            let bytes = owner.seal_gc(&key, plain)?;
            // Both the exact ciphertext and the immutable page's first key
            // are available locally, before the reservation is flushed.
            let member = ReservedObject {
                key: key.clone(),
                len: bytes.len() as u64,
                hash: Sha256::digest(&bytes).into(),
                rc: Some(page.location()),
            };
            writes.spawn(async move {
                owner.reserve_member(member).await?;
                if !matches!(
                    owner.inner.base.put_immutable(&key, bytes).await?,
                    PutResult::Applied(_)
                ) {
                    return Err("immutable RC page collision".into());
                }
                Ok(())
            });
            Ok(())
        })
    }
}

impl NamespaceStore {
    pub(super) async fn load_rc_page(&self, r: &Reference) -> Result<Arc<IndexPage>> {
        r.validate(btree::MAX_BYTES)?;
        if r.attempt.is_some() {
            return Err("invalid RC address".into());
        }
        let plain = self.get_gc("rc", r).await?;
        match IndexPage::decode(&plain) {
            Err(FormatError::UnsupportedVersion(1)) => Err(
                "legacy radix checkpoint: stop all clients and rebuild with gc --offline --delete"
                    .into(),
            ),
            result => Ok(Arc::new(result?)),
        }
    }

    async fn finish_rc(
        &self,
        mut writes: Uploads,
        root: Option<btree::Root<Tree>>,
        pinned: bool,
    ) -> Result<Option<Reference>> {
        while let Some(result) = writes.join_next().await {
            result??;
        }
        match root {
            Some(root) => Ok(Some(root.child.page)),
            None if pinned => Ok(None),
            // G requires a live root even for an empty checkpoint.
            None => Ok(Some(self.put_gc("rc", Tree::leaf(vec![]).encode()?).await?)),
        }
    }

    pub(super) async fn build_rc(
        &self,
        pinned: bool,
        entries: impl Iterator<Item = Result<(Identity, Count)>> + Send,
    ) -> Result<Option<Reference>> {
        let adapter = Adapter {
            owner: self,
            pinned,
            applied: u64::MAX,
            remaining_reads: &AtomicUsize::new(0),
            loaded: &BTreeMap::new(),
        };
        let mut writes = Uploads::new();
        let output = Engine::new(&adapter)
            .build_sorted(entries, &mut writes)
            .await?;
        self.finish_rc(writes, output.root, pinned).await
    }

    async fn edit_rc(
        &self,
        index: &Checkpoint,
        pinned: bool,
        remaining_reads: &AtomicUsize,
        replaced: &mut BTreeSet<String>,
    ) -> Result<Option<Reference>> {
        let root = index.roots[pinned as usize].as_ref();
        // Reconcile only loaded leaves. A move between partitions is a
        // deletion and an insertion under the same G CAS.
        let mut changes: BTreeMap<_, _> = index
            .counts
            .iter()
            .filter(|(_, c)| (c.refs == 0) == pinned)
            .map(|(id, c)| {
                (
                    id.clone(),
                    Change::exact(None, Some((id.clone(), c.clone()))),
                )
            })
            .collect();
        for page in index.loaded.values() {
            if let Rows::Counts(rows) = &page.rows {
                for (id, old) in rows {
                    if (old.refs == 0) != pinned {
                        continue;
                    }
                    if index.counts.get(id) == Some(old) {
                        changes.remove(id);
                    } else {
                        let next = changes.remove(id).and_then(|change| change.next);
                        changes.insert(
                            id.clone(),
                            Change::exact(Some((id.clone(), old.clone())), next),
                        );
                    }
                }
            }
        }
        if changes.is_empty() && (pinned || root.is_some()) {
            return Ok(root.cloned());
        }
        let adapter = Adapter {
            owner: self,
            pinned,
            applied: index.applied,
            remaining_reads,
            loaded: &index.loaded,
        };
        let engine = Engine::new(&adapter);
        let mut writes = Uploads::new();
        let current = root.and_then(|r| {
            let a = address(r);
            if index.loaded.get(&a).is_some_and(|p| p.bounds().is_none()) {
                replaced.insert(self.gc_key("rc", r));
                None
            } else {
                Some(Input::root(a))
            }
        });
        let edit = engine
            .apply(current, changes, &mut btree::Prepared::new(), &mut writes)
            .await?;
        let output = engine.finish(edit, &mut writes).await?;
        for addr in output.retired {
            replaced.insert(self.gc_key("rc", &reference(addr)));
        }
        self.finish_rc(writes, output.root, pinned).await
    }
    pub(super) async fn write_rc(
        &self,
        index: &Checkpoint,
        replaced: &mut BTreeSet<String>,
    ) -> Result<(Reference, Option<Reference>)> {
        let remaining = AtomicUsize::new(index.limit.saturating_sub(index.pages.len()));
        let live = self
            .edit_rc(index, false, &remaining, replaced)
            .await?
            .ok_or("missing RC root")?;
        let pinned = self.edit_rc(index, true, &remaining, replaced).await?;
        Ok((live, pinned))
    }
}
