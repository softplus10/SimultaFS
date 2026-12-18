//! Shared immutable B+Tree: byte/count packing, path-copy edits and local merges.
//! Codecs, authenticated child checks, encryption and storage stay in adapters.
#[cfg(test)]
mod tests;
mod traversal;
use crate::{crypto, format::header::FormatError, storage::BoxFuture};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    marker::PhantomData,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use zeroize::Zeroizing;

pub(crate) const MAX_ITEMS: usize = 128;
pub(crate) const TARGET_BYTES: usize = 24 * 1024;
pub(crate) const MAX_BYTES: usize = 64 * 1024;
const MAX_HEIGHT: u8 = 64;
const FRAME_RESERVE: usize = 32;

#[derive(Clone, Copy)]
pub(crate) struct Packing {
    max_items: usize,
    target_bytes: usize,
}
impl Packing {
    fn full(self, count: usize, bytes: usize, next: usize) -> bool {
        count != 0 && (count >= self.max_items || bytes + next > self.target_bytes - FRAME_RESERVE)
    }

    pub const fn new(max_items: usize, target_bytes: usize) -> Self {
        assert!(max_items >= 2 && max_items <= MAX_ITEMS);
        assert!(target_bytes > FRAME_RESERVE && target_bytes <= MAX_BYTES);
        Self {
            max_items,
            target_bytes,
        }
    }
}
const DEFAULT_PACKING: Packing = Packing::new(MAX_ITEMS, TARGET_BYTES);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Address {
    pub epoch: u64,
    pub id: [u8; 16],
    pub len: u32,
}
pub(crate) enum View<'a, E, C> {
    Leaf(&'a [E]),
    Branch(&'a [C]),
}
#[derive(Clone, Serialize)]
pub(crate) enum Expected<E> {
    Any,
    Exact(Option<E>),
}
#[derive(Clone, Serialize)]
pub(crate) struct Change<E> {
    pub expected: Expected<E>,
    pub next: Option<E>,
}
impl<E> Change<E> {
    pub fn any(next: Option<E>) -> Self {
        Self {
            expected: Expected::Any,
            next,
        }
    }
    pub fn exact(expected: Option<E>, next: Option<E>) -> Self {
        Self {
            expected: Expected::Exact(expected),
            next,
        }
    }
}

pub(crate) trait Spec: Clone + Send + Sync + 'static {
    const PACKING: Packing = DEFAULT_PACKING;
    type Key: Ord + Clone + Serialize + Send + Sync;
    type Entry: Clone + PartialEq + Serialize + Send + Sync;
    type Child: Clone + PartialEq + Serialize + Send + Sync;
    type Page: Send + Sync;
    fn key(entry: &Self::Entry) -> &Self::Key;
    fn first(child: &Self::Child) -> &Self::Key;
    /// Inclusive upper bound when authenticated in the parent.
    fn last(_child: &Self::Child) -> Option<&Self::Key> {
        None
    }
    fn address(child: &Self::Child) -> Address;
    fn view(page: &Self::Page) -> View<'_, Self::Entry, Self::Child>;
    fn leaf(entries: Vec<Self::Entry>) -> Self::Page;
    fn branch(children: Vec<Self::Child>) -> Self::Page;
    fn encode(page: &Self::Page) -> Result<Vec<u8>, FormatError>;
    fn summarize(
        page: &Self::Page,
        address: Address,
        height: u8,
    ) -> Result<Self::Child, FormatError>;
}

#[derive(Clone)]
pub(crate) struct Input<S: Spec> {
    pub address: Address,
    pub expected: Option<(S::Child, u8)>,
}
impl<S: Spec> Input<S> {
    pub fn child(child: S::Child, height: u8) -> Self {
        Self {
            address: S::address(&child),
            expected: Some((child, height)),
        }
    }
    pub fn root(address: Address) -> Self {
        Self {
            address,
            expected: None,
        }
    }
}
pub(crate) struct Node<S: Spec> {
    pub child: S::Child,
    pub height: u8,
    pub page: Option<Arc<S::Page>>,
    pub plain: Option<Zeroizing<Vec<u8>>>,
    sole: Option<Arc<Self>>,
    queued: AtomicBool,
}
impl<S: Spec> Node<S> {
    fn existing(child: S::Child, height: u8) -> Arc<Self> {
        Arc::new(Self {
            child,
            height,
            page: None,
            plain: None,
            sole: None,
            queued: AtomicBool::new(true),
        })
    }
    fn weight(&self) -> usize {
        // Includes decoded vectors/strings, plaintext and single-child drafts.
        self.plain.as_ref().map_or(512, |p| p.len() * 8 + 4096)
            + self.sole.as_ref().map_or(0, |n| n.weight())
    }
}
type Nodes<S> = Vec<Arc<Node<S>>>;
#[derive(Clone)]
pub(crate) struct Edit<S: Spec> {
    nodes: Nodes<S>,
    retired: Vec<Address>,
}
pub(crate) struct Root<S: Spec> {
    pub child: S::Child,
    pub height: u8,
}
pub(crate) struct Finished<S: Spec> {
    pub root: Option<Root<S>>,
    pub retired: Vec<Address>,
}

pub(crate) type Loaded<S> = (Arc<<S as Spec>::Page>, u8);

pub(crate) trait Store<S: Spec>: Sync {
    type Error: From<FormatError> + From<crypto::Error> + Send;
    type Writes: Send;
    fn epoch(&self) -> u64 {
        0
    }
    fn invalid(&self, reason: &'static str) -> Self::Error;
    fn too_large(&self) -> Self::Error;
    fn conflict(&self) -> Self::Error;
    fn load<'a>(&'a self, input: &'a Input<S>) -> BoxFuture<'a, Result<Loaded<S>, Self::Error>>;
    /// May enqueue a bounded upload or stage a logical write. The caller owns
    /// publication; no tree operation can publish a volume root on its own.
    fn stage<'a>(
        &'a self,
        node: &'a Node<S>,
        writes: &'a mut Self::Writes,
    ) -> BoxFuture<'a, Result<(), Self::Error>>;
}

type MemoKey = (Address, [u8; 32]);
struct Cached<S: Spec> {
    summary: Option<(S::Child, u8)>,
    edit: Edit<S>,
}
pub(crate) struct Prepared<S: Spec> {
    entries: BTreeMap<MemoKey, Cached<S>>,
    bytes: usize,
}
impl<S: Spec> Prepared<S> {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            bytes: 0,
        }
    }
    fn insert(&mut self, key: MemoKey, summary: Option<(S::Child, u8)>, edit: Edit<S>) {
        let weight = edit.nodes.iter().map(|n| n.weight()).sum::<usize>()
            + edit.retired.len() * std::mem::size_of::<Address>()
            + 512;
        if self.entries.len() >= 4096 || self.bytes.saturating_add(weight) > 16 * 1024 * 1024 {
            self.entries.clear();
            self.bytes = 0;
        }
        if weight <= 16 * 1024 * 1024 {
            self.bytes += weight;
            self.entries.insert(key, Cached { summary, edit });
        }
    }
}

fn encoded_size<T: Serialize>(value: &T) -> Result<usize, FormatError> {
    Ok(postcard::serialize_with_flavor(
        value,
        postcard::ser_flavors::Size::default(),
    )?)
}
/// Dense bulk construction; incremental edits additionally balance the final
/// two groups. Adapters select sizes within the common format limits.
fn groups<T>(
    items: Vec<T>,
    packing: Packing,
    balance: bool,
    size: impl Fn(&T) -> Result<usize, FormatError>,
) -> Result<Vec<Vec<T>>, FormatError> {
    let cap = packing.target_bytes - FRAME_RESERVE;
    let mut result = Vec::new();
    let mut current = Vec::new();
    let mut bytes = 0;
    for item in items {
        let weight = size(&item)?;
        if weight > MAX_BYTES - FRAME_RESERVE {
            return Err(FormatError::TooLarge);
        }
        if packing.full(current.len(), bytes, weight) {
            result.push(std::mem::take(&mut current));
            bytes = 0;
        }
        bytes += weight;
        current.push((item, weight));
    }
    if !current.is_empty() {
        result.push(current);
    }
    if balance && result.len() > 1 {
        let right = result.pop().unwrap();
        let mut both = result.pop().unwrap();
        let original = both.len();
        both.extend(right);
        let total: usize = both.iter().map(|(_, w)| w).sum();
        let mut left = 0;
        let mut best = (usize::MAX, original);
        for index in 1..both.len() {
            left += both[index - 1].1;
            if index <= packing.max_items
                && both.len() - index <= packing.max_items
                && left <= cap
                && total - left <= cap
            {
                let distance = left.abs_diff(total - left);
                if distance < best.0 {
                    best = (distance, index);
                }
            }
        }
        let right = both.split_off(best.1);
        result.push(both);
        result.push(right);
    }
    Ok(result
        .into_iter()
        .map(|g| g.into_iter().map(|(v, _)| v).collect())
        .collect())
}

pub(crate) struct Engine<'a, S: Spec, B: Store<S>> {
    store: &'a B,
    marker: PhantomData<S>,
}
impl<'a, S: Spec, B: Store<S>> Engine<'a, S, B> {
    pub fn new(store: &'a B) -> Self {
        Self {
            store,
            marker: PhantomData,
        }
    }
    fn draft(
        &self,
        page: S::Page,
        height: u8,
        sole: Option<Arc<Node<S>>>,
    ) -> Result<Arc<Node<S>>, B::Error> {
        if height > MAX_HEIGHT {
            return Err(self.store.too_large());
        }
        let plain = Zeroizing::new(S::encode(&page)?);
        if plain.len() > MAX_BYTES {
            return Err(self.store.too_large());
        }
        let address = Address {
            epoch: self.store.epoch(),
            id: crypto::random_uuid()?,
            len: plain.len() as u32,
        };
        let child = S::summarize(&page, address, height)?;
        Ok(Arc::new(Node {
            child,
            height,
            page: Some(Arc::new(page)),
            plain: Some(plain),
            sole,
            queued: AtomicBool::new(false),
        }))
    }
    async fn page(&self, node: &Node<S>) -> Result<Arc<S::Page>, B::Error> {
        match &node.page {
            Some(page) => Ok(page.clone()),
            None => Ok(self
                .store
                .load(&Input::child(node.child.clone(), node.height))
                .await?
                .0),
        }
    }
    fn upload<'b>(
        &'b self,
        node: &'b Arc<Node<S>>,
        writes: &'b mut B::Writes,
    ) -> BoxFuture<'b, Result<(), B::Error>> {
        Box::pin(async move {
            if node.queued.load(Ordering::Relaxed) {
                return Ok(());
            }
            if let Some(sole) = &node.sole {
                self.upload(sole, writes).await?;
            }
            self.store.stage(node, writes).await?;
            node.queued.store(true, Ordering::Relaxed);
            Ok(())
        })
    }
    fn leaves(&self, entries: Vec<S::Entry>, balance: bool) -> Result<Nodes<S>, B::Error> {
        groups(entries, S::PACKING, balance, encoded_size)?
            .into_iter()
            .map(|group| self.draft(S::leaf(group), 0, None))
            .collect()
    }
    async fn branches(
        &self,
        children: Nodes<S>,
        writes: &mut B::Writes,
        balance: bool,
    ) -> Result<Nodes<S>, B::Error> {
        let mut result = Vec::new();
        for group in groups(children, S::PACKING, balance, |node| {
            encoded_size(&node.child)
        })? {
            let height = group[0]
                .height
                .checked_add(1)
                .ok_or_else(|| self.store.too_large())?;
            if group.iter().any(|n| n.height + 1 != height) {
                return Err(self.store.invalid("tree child heights"));
            }
            let sole = if group.len() == 1 {
                Some(group[0].clone())
            } else {
                for node in &group {
                    self.upload(node, writes).await?;
                }
                None
            };
            result.push(self.draft(
                S::branch(group.iter().map(|n| n.child.clone()).collect()),
                height,
                sole,
            )?);
        }
        Ok(result)
    }
    pub async fn build(
        &self,
        entries: Vec<S::Entry>,
        writes: &mut B::Writes,
    ) -> Result<Finished<S>, B::Error> {
        self.build_sorted(entries.into_iter().map(Ok), writes).await
    }

    /// Consume an ordered, fallible cursor. Only the current leaf and one
    /// group of child summaries per level survive between batches. A late
    /// error can leave staged pages, but never returns a publishable root.
    pub async fn build_sorted(
        &self,
        entries: impl Iterator<Item = Result<S::Entry, B::Error>> + Send,
        writes: &mut B::Writes,
    ) -> Result<Finished<S>, B::Error> {
        let mut levels = Vec::new();
        let mut leaf = Vec::new();
        let mut bytes = 0;
        for entry in entries {
            let entry = entry?;
            if leaf
                .last()
                .is_some_and(|last| S::key(last) >= S::key(&entry))
            {
                return Err(self.store.invalid("tree entry order"));
            }
            let weight = encoded_size(&entry)?;
            if weight > MAX_BYTES - FRAME_RESERVE {
                return Err(self.store.too_large());
            }
            if S::PACKING.full(leaf.len(), bytes, weight) {
                self.push_bulk(S::leaf(std::mem::take(&mut leaf)), 0, &mut levels, writes)
                    .await?;
                bytes = 0;
            }
            leaf.push(entry);
            bytes += weight;
        }
        if !leaf.is_empty() {
            self.push_bulk(S::leaf(leaf), 0, &mut levels, writes)
                .await?;
        }
        let mut height = 0;
        while height < levels.len() {
            let (mut group, _) = std::mem::take(&mut levels[height]);
            // Only the top level can elide a singleton. Lower levels need
            // their wrapper so all paths have the same height.
            if height + 1 == levels.len() && group.len() == 1 {
                return Ok(Finished {
                    root: Some(Root {
                        child: group.pop().unwrap(),
                        height: height as u8,
                    }),
                    retired: vec![],
                });
            }
            height += 1;
            self.push_bulk(S::branch(group), height, &mut levels, writes)
                .await?;
        }
        Ok(Finished {
            root: None,
            retired: vec![],
        })
    }

    async fn push_bulk(
        &self,
        mut page: S::Page,
        mut height: usize,
        levels: &mut Vec<(Vec<S::Child>, usize)>,
        writes: &mut B::Writes,
    ) -> Result<(), B::Error> {
        loop {
            if height > MAX_HEIGHT as usize {
                return Err(self.store.too_large());
            }
            let node = self.draft(page, height as u8, None)?;
            self.upload(&node, writes).await?;
            if levels.len() == height {
                levels.push(Default::default());
            }
            let (group, bytes) = &mut levels[height];
            let weight = encoded_size(&node.child)?;
            if weight > MAX_BYTES - FRAME_RESERVE {
                return Err(self.store.too_large());
            }
            if !S::PACKING.full(group.len(), *bytes, weight) {
                group.push(node.child.clone());
                *bytes += weight;
                return Ok(());
            }
            page = S::branch(std::mem::replace(group, vec![node.child.clone()]));
            *bytes = weight;
            height += 1;
        }
    }
    pub async fn finish(
        &self,
        edit: Edit<S>,
        writes: &mut B::Writes,
    ) -> Result<Finished<S>, B::Error> {
        self.finish_mode(edit, writes, true).await
    }
    async fn finish_mode(
        &self,
        edit: Edit<S>,
        writes: &mut B::Writes,
        balance: bool,
    ) -> Result<Finished<S>, B::Error> {
        let Edit {
            mut nodes,
            mut retired,
        } = edit;
        while nodes.len() > 1 {
            nodes = self.branches(nodes, writes, balance).await?;
        }
        let Some(mut root) = nodes.pop() else {
            return Ok(Finished {
                root: None,
                retired,
            });
        };
        loop {
            let page = self.page(&root).await?;
            match S::view(&page) {
                View::Branch(children) if children.len() == 1 => {
                    if root.page.is_none() {
                        retired.push(S::address(&root.child));
                    }
                    root = root
                        .sole
                        .clone()
                        .unwrap_or_else(|| Node::existing(children[0].clone(), root.height - 1));
                }
                _ => break,
            }
        }
        self.upload(&root, writes).await?;
        retired.sort_unstable();
        retired.dedup();
        Ok(Finished {
            root: Some(Root {
                child: root.child.clone(),
                height: root.height,
            }),
            retired,
        })
    }
    pub fn apply<'b>(
        &'b self,
        current: Option<Input<S>>,
        changes: BTreeMap<S::Key, Change<S::Entry>>,
        prepared: &'b mut Prepared<S>,
        writes: &'b mut B::Writes,
    ) -> BoxFuture<'b, Result<Edit<S>, B::Error>> {
        Box::pin(async move {
            if changes.iter().any(|(key, change)| {
                change
                    .next
                    .as_ref()
                    .is_some_and(|entry| S::key(entry) != key)
            }) {
                return Err(self.store.invalid("tree change key"));
            }
            let encoded =
                Zeroizing::new(postcard::to_allocvec(&changes).map_err(FormatError::from)?);
            let digest: [u8; 32] = Sha256::digest(&*encoded).into();
            let address = current.as_ref().map_or(
                Address {
                    epoch: 0,
                    id: [0; 16],
                    len: 0,
                },
                |i| i.address,
            );
            let memo = (address, digest);
            if let Some(cached) = prepared.entries.get(&memo) {
                if let Some(expected) = current.as_ref().and_then(|i| i.expected.as_ref())
                    && cached.summary.as_ref() != Some(expected)
                {
                    return Err(self.store.invalid("tree child bounds"));
                }
                return Ok(cached.edit.clone());
            }
            let (page, height) = match &current {
                Some(input) => self.store.load(input).await?,
                None => (Arc::new(S::leaf(Vec::new())), 0),
            };
            let summary = if current.is_some() {
                Some((S::summarize(&page, address, height)?, height))
            } else {
                None
            };
            let existing = summary
                .as_ref()
                .map(|(child, height)| Node::existing(child.clone(), *height));
            let deleting = changes.values().any(|c| c.next.is_none());
            let mut retired = Vec::new();
            let nodes = match S::view(&page) {
                View::Leaf(entries) => {
                    for (key, change) in &changes {
                        if let Expected::Exact(expected) = &change.expected {
                            let i = entries.partition_point(|e| S::key(e) < key);
                            if entries.get(i).filter(|e| S::key(e) == key) != expected.as_ref() {
                                return Err(self.store.conflict());
                            }
                        }
                    }
                    if changes.iter().all(|(key, value)| {
                        let i = entries.partition_point(|e| S::key(e) < key);
                        entries.get(i).filter(|e| S::key(e) == key) == value.next.as_ref()
                    }) {
                        existing.into_iter().collect()
                    } else {
                        let mut map: BTreeMap<_, _> = entries
                            .iter()
                            .cloned()
                            .map(|e| (S::key(&e).clone(), e))
                            .collect();
                        for (key, value) in changes {
                            if let Some(value) = value.next {
                                map.insert(key, value);
                            } else {
                                map.remove(&key);
                            }
                        }
                        if current.is_some() {
                            retired.push(address);
                        }
                        self.leaves(map.into_values().collect(), true)?
                    }
                }
                View::Branch(children) => {
                    if height == 0 || children.is_empty() {
                        return Err(self.store.invalid("tree branch height"));
                    }
                    let mut groups: BTreeMap<usize, BTreeMap<S::Key, Change<S::Entry>>> =
                        BTreeMap::new();
                    for (key, value) in changes {
                        let index = children
                            .partition_point(|c| S::first(c) <= &key)
                            .saturating_sub(1);
                        groups.entry(index).or_default().insert(key, value);
                    }
                    let mut next = Vec::new();
                    for (i, child) in children.iter().enumerate() {
                        if let Some(changes) = groups.remove(&i) {
                            let edit = self
                                .apply(
                                    Some(Input::child(child.clone(), height - 1)),
                                    changes,
                                    prepared,
                                    writes,
                                )
                                .await?;
                            next.extend(edit.nodes);
                            retired.extend(edit.retired);
                        } else {
                            next.push(Node::existing(child.clone(), height - 1));
                        }
                    }
                    if deleting {
                        next = self.merge(next, writes, &mut retired).await?;
                    }
                    if next.iter().map(|n| &n.child).eq(children.iter()) {
                        existing.into_iter().collect()
                    } else {
                        retired.push(address);
                        self.branches(next, writes, true).await?
                    }
                }
            };
            let edit = Edit { nodes, retired };
            prepared.insert(memo, summary, edit.clone());
            Ok(edit)
        })
    }
    async fn merge(
        &self,
        children: Nodes<S>,
        writes: &mut B::Writes,
        retired: &mut Vec<Address>,
    ) -> Result<Nodes<S>, B::Error> {
        let mut result: Nodes<S> = Vec::new();
        for child in children {
            if let Some(previous) = result.last()
                && previous.height == child.height
                && (previous.page.is_some() || child.page.is_some())
                && S::address(&previous.child).len as usize + S::address(&child.child).len as usize
                    <= S::PACKING.target_bytes
            {
                let left = self.page(previous).await?;
                let right = self.page(&child).await?;
                let merged = match (S::view(&left), S::view(&right)) {
                    (View::Leaf(a), View::Leaf(b)) if a.len() + b.len() <= S::PACKING.max_items => {
                        Some(S::leaf(a.iter().chain(b).cloned().collect()))
                    }
                    (View::Branch(a), View::Branch(b))
                        if a.len() + b.len() <= S::PACKING.max_items =>
                    {
                        for node in [previous, &child] {
                            if let Some(sole) = &node.sole {
                                self.upload(sole, writes).await?;
                            }
                        }
                        Some(S::branch(a.iter().chain(b).cloned().collect()))
                    }
                    _ => None,
                };
                if let Some(page) = merged {
                    for node in [previous, &child] {
                        if node.page.is_none() {
                            retired.push(S::address(&node.child));
                        }
                    }
                    result.pop();
                    result.push(self.draft(page, child.height, None)?);
                    continue;
                }
            }
            result.push(child);
        }
        Ok(result)
    }
}
