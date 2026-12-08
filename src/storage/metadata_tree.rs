//! Ordered immutable metadata B+Tree. Structural rewrites never enter the logical read set.
use super::*;
use std::sync::atomic::AtomicBool;

pub(super) type Nodes = Vec<Arc<Node>>;
pub(super) struct Node {
    child: Child,
    page: Option<Arc<Page>>,
    plain: Option<zeroize::Zeroizing<Vec<u8>>>,
    // A one-child chain is kept in memory until its parent decides whether it
    // survives root collapse. Wide nodes have already queued their children.
    sole: Option<Arc<Node>>,
    queued: AtomicBool,
}
impl Node {
    fn existing(child: Child) -> Arc<Self> {
        Arc::new(Self {
            child,
            page: None,
            plain: None,
            sole: None,
            queued: AtomicBool::new(true),
        })
    }
    fn weight(&self) -> usize {
        let decoded = self.page.as_ref().map_or(0, |page| match page.as_ref() {
            Page::Leaf(entries) => {
                entries.capacity() * std::mem::size_of::<Entry>()
                    + entries
                        .iter()
                        .map(|e| e.key.capacity() + e.inline.capacity())
                        .sum::<usize>()
            }
            Page::Branch(children) => {
                children.capacity() * std::mem::size_of::<Child>()
                    + children
                        .iter()
                        .map(|c| c.first.capacity() + c.last.capacity())
                        .sum::<usize>()
            }
        });
        std::mem::size_of::<Self>()
            + self.child.first.capacity()
            + self.child.last.capacity()
            + self.plain.as_ref().map_or(0, |p| p.capacity())
            + decoded
            + self.sole.as_ref().map_or(0, |c| c.weight())
    }
}
impl Prepared {
    fn get(&self, key: &PreparedKey, context: &[u8]) -> Result<Option<Nodes>> {
        let Some((bounds, nodes)) = self.entries.get(key) else {
            return Ok(None);
        };
        // A stable immutable page can move between child/root positions during
        // rebase. Validate child bounds, without making position its identity.
        if !context.is_empty() && context != bounds {
            return Err("metadata child range mismatch".into());
        }
        Ok(Some(nodes.clone()))
    }
    fn insert(&mut self, key: PreparedKey, bounds: Vec<u8>, nodes: Nodes) {
        let weight: usize = nodes.iter().map(|n| n.weight()).sum::<usize>()
            + bounds.capacity()
            + std::mem::size_of::<PreparedKey>()
            + nodes.capacity() * std::mem::size_of::<Arc<Node>>();
        // Memo eviction releases discarded draft pages; the active frontier and
        // bounded upload queue own any nodes still needed by this attempt.
        if self.entries.len() >= 4096 || self.bytes + weight > 16 * 1024 * 1024 {
            self.entries.clear();
            self.bytes = 0;
        }
        if weight <= 16 * 1024 * 1024 {
            self.bytes += weight;
            self.entries.insert(key, (bounds, nodes));
        }
    }
}

/// Fill pages greedily, then balance the final two. Unlike average-size cuts,
/// variable-sized records cannot create a third tiny page for a two-page split.
fn chunks<T>(items: Vec<T>, count: usize, size: impl Fn(&T) -> usize) -> Vec<Vec<T>> {
    let cap = wire::TARGET_PAGE - 32;
    let mut result = Vec::new();
    let mut current = Vec::new();
    let mut bytes = 0;
    for item in items {
        let weight = size(&item);
        if !current.is_empty() && (bytes + weight > cap || current.len() >= count) {
            result.push(std::mem::take(&mut current));
            bytes = 0;
        }
        bytes += weight;
        current.push(item);
    }
    if !current.is_empty() {
        result.push(current);
    }
    if result.len() > 1 {
        let right = result.pop().unwrap();
        let mut both = result.pop().unwrap();
        let original = both.len();
        both.extend(right);
        let total: usize = both.iter().map(&size).sum();
        let mut left = 0;
        let mut best = (usize::MAX, original);
        for index in 1..both.len() {
            left += size(&both[index - 1]);
            if index <= count && both.len() - index <= count && left <= cap && total - left <= cap {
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
    result
}

impl NamespaceStore {
    pub(super) async fn lookup_entry(&self, root: &Root, key: &str) -> Result<Option<Entry>> {
        let mut next = root.tree.clone();
        let mut context = Vec::new();
        let mut seen = BTreeSet::new();
        while let Some(reference) = next {
            if !seen.insert(reference.id) || seen.len() > wire::MAX_DEPTH + 1 {
                return Err("metadata tree cycle/depth".into());
            }
            let page = self.page(&reference, &context).await?;
            match page.as_ref() {
                Page::Leaf(entries) => {
                    let index = entries.partition_point(|e| e.key.as_str() < key);
                    return Ok(entries.get(index).filter(|e| e.key == key).cloned());
                }
                Page::Branch(children) => {
                    let index = children
                        .partition_point(|c| c.first.as_str() <= key)
                        .saturating_sub(1);
                    let child = &children[index];
                    if key < child.first.as_str() || key > child.last.as_str() {
                        return Ok(None);
                    }
                    context = child.context();
                    next = Some(child.page.clone());
                }
            }
        }
        Ok(None)
    }
    pub(super) async fn lookup(&self, root: &Root, key: &str) -> Result<Option<Reference>> {
        Ok(self.lookup_entry(root, key).await?.map(|e| e.value))
    }
    fn draft(&self, page: Page, sole: Option<Arc<Node>>) -> Result<Arc<Node>> {
        let (first, last, height) = page.bounds();
        if height as usize > wire::MAX_DEPTH {
            return Err("metadata tree too deep".into());
        }
        let (first, last) = (first.to_owned(), last.to_owned());
        let plain = zeroize::Zeroizing::new(page.encode()?);
        let reference = Reference {
            id: crypto::random_uuid()?,
            len: plain.len() as u32,
        };
        Ok(Arc::new(Node {
            child: Child {
                first,
                last,
                height,
                page: reference,
            },
            page: Some(Arc::new(page)),
            plain: Some(plain),
            sole,
            queued: AtomicBool::new(false),
        }))
    }
    async fn node_page(&self, node: &Node) -> Result<Arc<Page>> {
        match &node.page {
            Some(page) => Ok(page.clone()),
            None => self.page(&node.child.page, &node.child.context()).await,
        }
    }
    fn upload_node<'a>(
        &'a self,
        node: &'a Arc<Node>,
        uploads: &'a mut PageUploads,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if node.queued.load(Ordering::Relaxed) {
                return Ok(());
            }
            if let Some(child) = &node.sole {
                self.upload_node(child, uploads).await?;
            }
            let reference = node.child.page.clone();
            let key = self.page_key(&reference);
            let bytes = wire::seal(
                &self.inner.key,
                &self.inner.fs,
                &key,
                &self.inner.suite,
                node.plain.as_ref().ok_or("missing draft page")?,
                false,
            )?;
            node.queued.store(true, Ordering::Relaxed);
            let page = node.page.clone().ok_or("missing draft node")?;
            let owner = self.clone();
            uploads.spawn(async move {
                match owner.inner.base.put_immutable(&key, bytes).await? {
                    PutResult::Applied(_) => {
                        owner
                            .inner
                            .pages
                            .lock()
                            .unwrap()
                            .insert((reference.id, reference.len, Vec::new()), page);
                        Ok(())
                    }
                    PutResult::Conflict => Err("immutable metadata page collision".into()),
                }
            });
            if uploads.len() >= 4 {
                uploads.join_next().await.unwrap()??;
            }
            Ok(())
        })
    }
    fn pack_leaves(&self, entries: Vec<Entry>) -> Result<Nodes> {
        chunks(entries, wire::LEAF_ENTRIES, |e| {
            e.key.len() + e.inline.len() + 48
        })
        .into_iter()
        .map(|entries| self.draft(Page::Leaf(entries), None))
        .collect()
    }
    async fn pack_branches(&self, children: Nodes, uploads: &mut PageUploads) -> Result<Nodes> {
        let groups = chunks(children, wire::FANOUT, |c| {
            c.child.first.len() + c.child.last.len() + 48
        });
        let mut result = Vec::new();
        for group in groups {
            let sole = if group.len() == 1 {
                Some(group[0].clone())
            } else {
                for node in &group {
                    self.upload_node(node, uploads).await?;
                }
                None
            };
            result.push(self.draft(
                Page::Branch(group.iter().map(|n| n.child.clone()).collect()),
                sole,
            )?);
        }
        Ok(result)
    }
    pub(super) async fn finish_tree(
        &self,
        mut nodes: Nodes,
        uploads: &mut PageUploads,
    ) -> Result<Option<Reference>> {
        while nodes.len() > 1 {
            nodes = self.pack_branches(nodes, uploads).await?;
        }
        let Some(mut root) = nodes.pop() else {
            while let Some(result) = uploads.join_next().await {
                result??;
            }
            return Ok(None);
        };
        loop {
            let page = self.node_page(&root).await?;
            match page.as_ref() {
                Page::Branch(children) if children.len() == 1 => {
                    root = root
                        .sole
                        .clone()
                        .unwrap_or_else(|| Node::existing(children[0].clone()));
                }
                _ => break,
            }
        }
        self.upload_node(&root, uploads).await?;
        while let Some(result) = uploads.join_next().await {
            result??;
        }
        Ok(Some(root.child.page.clone()))
    }
    pub(super) fn apply<'a>(
        &'a self,
        current: Option<Reference>,
        context: Vec<u8>,
        changes: Changes,
        prepared: &'a mut Prepared,
        uploads: &'a mut PageUploads,
    ) -> BoxFuture<'a, Result<Nodes>> {
        Box::pin(async move {
            let mut digest = sha2::Sha256::new();
            for (key, value) in &changes {
                digest.update((key.len() as u64).to_le_bytes());
                digest.update(key.as_bytes());
                if let Some(value) = value {
                    digest.update([1]);
                    digest.update(value.value.id);
                    digest.update(value.value.len.to_le_bytes());
                    digest.update(&value.inline);
                } else {
                    digest.update([0]);
                }
            }
            let (id, len) = current.as_ref().map_or(([0; 16], 0), |r| (r.id, r.len));
            let memo = (id, len, digest.finalize().into());
            if let Some(result) = prepared.get(&memo, &context)? {
                return Ok(result);
            }
            let page = match &current {
                Some(r) => self.page(r, &context).await?,
                None => Arc::new(Page::Leaf(vec![])),
            };
            let existing = current.map(|page_ref| {
                let (first, last, height) = page.bounds();
                Node::existing(Child {
                    first: first.into(),
                    last: last.into(),
                    height,
                    page: page_ref,
                })
            });
            let bounds = existing
                .as_ref()
                .map_or_else(Vec::new, |node| node.child.context());
            let deleting = changes.values().any(Option::is_none);
            let result = match page.as_ref() {
                Page::Leaf(entries) => {
                    let unchanged = changes.iter().all(|(key, value)| {
                        let i = entries.partition_point(|e| &e.key < key);
                        entries.get(i).filter(|e| &e.key == key) == value.as_ref()
                    });
                    if unchanged {
                        existing.into_iter().collect()
                    } else {
                        let mut entries: BTreeMap<_, _> = entries
                            .iter()
                            .cloned()
                            .map(|e| (e.key.clone(), e))
                            .collect();
                        for (key, value) in changes {
                            if let Some(value) = value {
                                entries.insert(key, value);
                            } else {
                                entries.remove(&key);
                            }
                        }
                        self.pack_leaves(entries.into_values().collect())?
                    }
                }
                Page::Branch(children) => {
                    let mut groups: BTreeMap<usize, Changes> = BTreeMap::new();
                    for (key, value) in changes {
                        let index = children
                            .partition_point(|c| c.first <= key)
                            .saturating_sub(1);
                        groups.entry(index).or_default().insert(key, value);
                    }
                    let mut next = Vec::new();
                    for (i, child) in children.iter().enumerate() {
                        if let Some(changes) = groups.remove(&i) {
                            next.extend(
                                self.apply(
                                    Some(child.page.clone()),
                                    child.context(),
                                    changes,
                                    prepared,
                                    uploads,
                                )
                                .await?,
                            );
                        } else {
                            next.push(Node::existing(child.clone()));
                        }
                    }
                    if deleting {
                        next = self.merge_neighbors(next, uploads).await?;
                    }
                    if next.iter().map(|n| &n.child).eq(children.iter()) {
                        existing.into_iter().collect()
                    } else {
                        self.pack_branches(next, uploads).await?
                    }
                }
            };
            prepared.insert(memo, bounds, result.clone());
            Ok(result)
        })
    }
    async fn merge_neighbors(&self, children: Nodes, uploads: &mut PageUploads) -> Result<Nodes> {
        let mut result: Nodes = Vec::new();
        for child in children {
            if let Some(previous) = result.last()
                && (previous.page.is_some() || child.page.is_some())
                && previous.child.page.len as usize + child.child.page.len as usize
                    <= wire::TARGET_PAGE
            {
                let left = self.node_page(previous).await?;
                let right = self.node_page(&child).await?;
                let merged = match (left.as_ref(), right.as_ref()) {
                    (Page::Leaf(a), Page::Leaf(b)) if a.len() + b.len() <= wire::LEAF_ENTRIES => {
                        Some(Page::Leaf(a.iter().chain(b).cloned().collect()))
                    }
                    (Page::Branch(a), Page::Branch(b)) if a.len() + b.len() <= wire::FANOUT => {
                        // Unwrap pending single-child chains without uploading the
                        // discarded wrapper; the merged branch still needs their children.
                        for node in [previous, &child] {
                            if let Some(sole) = &node.sole {
                                self.upload_node(sole, uploads).await?;
                            }
                        }
                        Some(Page::Branch(a.iter().chain(b).cloned().collect()))
                    }
                    _ => None,
                };
                if let Some(page) = merged {
                    result.pop();
                    result.push(self.draft(page, None)?);
                    continue;
                }
            }
            result.push(child);
        }
        Ok(result)
    }
}
