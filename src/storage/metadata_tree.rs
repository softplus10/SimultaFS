//! Ordered immutable metadata B+Tree. Structural rewrites never enter the logical read set.
use super::*;

impl NamespaceStore {
    pub(super) async fn lookup(&self, root: &Root, key: &str) -> Result<Option<Reference>> {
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
                    let Some(entry) = entries.get(index).filter(|e| e.key == key) else {
                        return Ok(None);
                    };
                    // Only touch the requested revision on a cache hit, not all neighbors.
                    if !entry.inline.is_empty() {
                        let name = self.value_key(&entry.key, &entry.value);
                        let mut values = self.inner.values.lock().unwrap();
                        if values.get(&name, entry.inline.len()).is_none() {
                            values.insert(&name, &entry.inline, &entry.value.etag());
                        }
                    }
                    return Ok(Some(entry.value.clone()));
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

    async fn save_node(&self, page: Page, uploads: &mut PageUploads) -> Result<Child> {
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
        let child = Child {
            first,
            last,
            height,
            page: reference.clone(),
        };
        let key = self.page_key(&reference);
        let bytes = wire::seal(
            &self.inner.key,
            &self.inner.fs,
            &key,
            &self.inner.suite,
            &plain,
            false,
        )?;
        let owner = self.clone();
        uploads.spawn(async move {
            match owner.inner.base.put_immutable(&key, bytes).await? {
                PutResult::Applied(_) => {
                    let page = Arc::new(page);
                    let mut cache = owner.inner.pages.lock().unwrap();
                    cache.insert((reference.id, reference.len, Vec::new()), page);
                    Ok(())
                }
                PutResult::Conflict => Err("immutable metadata page collision".into()),
            }
        });
        if uploads.len() >= 4 {
            uploads.join_next().await.unwrap()??;
        }
        Ok(child)
    }

    async fn pack_leaves(
        &self,
        entries: Vec<Entry>,
        uploads: &mut PageUploads,
    ) -> Result<Vec<Child>> {
        let total: usize = entries
            .iter()
            .map(|e| e.key.len() + e.inline.len() + 48)
            .sum();
        let groups = total
            .div_ceil(wire::TARGET_PAGE - 32)
            .max(entries.len().div_ceil(wire::LEAF_ENTRIES))
            .max(1);
        let target = total.div_ceil(groups);
        let mut result = Vec::new();
        let mut chunk = Vec::new();
        let mut bytes = 0usize;
        for entry in entries {
            let size = entry.key.len() + entry.inline.len() + 48;
            if !chunk.is_empty() && (bytes + size > target || chunk.len() >= wire::LEAF_ENTRIES) {
                result.push(
                    self.save_node(Page::Leaf(std::mem::take(&mut chunk)), uploads)
                        .await?,
                );
                bytes = 0;
            }
            bytes += size;
            chunk.push(entry);
        }
        if !chunk.is_empty() {
            result.push(self.save_node(Page::Leaf(chunk), uploads).await?);
        }
        Ok(result)
    }
    async fn pack_branches(
        &self,
        children: Vec<Child>,
        uploads: &mut PageUploads,
    ) -> Result<Vec<Child>> {
        let total: usize = children
            .iter()
            .map(|c| c.first.len() + c.last.len() + 48)
            .sum();
        let groups = total
            .div_ceil(wire::TARGET_PAGE - 32)
            .max(children.len().div_ceil(wire::FANOUT))
            .max(1);
        let target = total.div_ceil(groups);
        let mut result = Vec::new();
        let mut chunk = Vec::new();
        let mut bytes = 0usize;
        for child in children {
            let size = child.first.len() + child.last.len() + 48;
            if !chunk.is_empty() && (bytes + size > target || chunk.len() >= wire::FANOUT) {
                result.push(
                    self.save_node(Page::Branch(std::mem::take(&mut chunk)), uploads)
                        .await?,
                );
                bytes = 0;
            }
            bytes += size;
            chunk.push(child);
        }
        if !chunk.is_empty() {
            result.push(self.save_node(Page::Branch(chunk), uploads).await?);
        }
        Ok(result)
    }
    pub(super) async fn finish_tree(
        &self,
        mut nodes: Vec<Child>,
        uploads: &mut PageUploads,
    ) -> Result<Option<Reference>> {
        while nodes.len() > 1 {
            nodes = self.pack_branches(nodes, uploads).await?;
        }
        while let Some(result) = uploads.join_next().await {
            result??;
        }
        let Some(mut root) = nodes.pop() else {
            return Ok(None);
        };
        // Collapse root chains after deletions, preserving internal level invariants.
        loop {
            let page = self.page(&root.page, &root.context()).await?;
            match page.as_ref() {
                Page::Branch(children) if children.len() == 1 => root = children[0].clone(),
                _ => return Ok(Some(root.page)),
            }
        }
    }
    pub(super) fn apply<'a>(
        &'a self,
        current: Option<Reference>,
        context: Vec<u8>,
        changes: Changes,
        prepared: &'a mut Prepared,
        uploads: &'a mut PageUploads,
    ) -> BoxFuture<'a, Result<Vec<Child>>> {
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
            let memo = (id, len, context.clone(), digest.finalize().into());
            if let Some(result) = prepared.get(&memo) {
                return Ok(result.clone());
            }
            let page = match current {
                Some(r) => self.page(&r, &context).await?.as_ref().clone(),
                None => Page::Leaf(vec![]),
            };
            let deleting = changes.values().any(Option::is_none);
            let result = match page {
                Page::Leaf(entries) => {
                    let mut entries: BTreeMap<_, _> =
                        entries.into_iter().map(|e| (e.key.clone(), e)).collect();
                    for (key, value) in changes {
                        if let Some(value) = value {
                            entries.insert(key, value);
                        } else {
                            entries.remove(&key);
                        }
                    }
                    self.pack_leaves(entries.into_values().collect(), uploads)
                        .await?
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
                    for (i, child) in children.into_iter().enumerate() {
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
                            next.push(child);
                        }
                    }
                    if deleting {
                        next = self.merge_neighbors(next, uploads).await?;
                    }
                    self.pack_branches(next, uploads).await?
                }
            };
            if prepared.len() >= 4096 {
                prepared.clear();
            }
            prepared.insert(memo, result.clone());
            Ok(result)
        })
    }
    async fn merge_neighbors(
        &self,
        children: Vec<Child>,
        uploads: &mut PageUploads,
    ) -> Result<Vec<Child>> {
        // New child pages must be durable before examining them for a merge.
        while let Some(result) = uploads.join_next().await {
            result??;
        }
        let mut result: Vec<Child> = Vec::new();
        for child in children {
            if let Some(previous) = result.last()
                && previous.page.len as usize + child.page.len as usize <= wire::TARGET_PAGE
            {
                while let Some(result) = uploads.join_next().await {
                    result??;
                }
                let left = self.page(&previous.page, &previous.context()).await?;
                let right = self.page(&child.page, &child.context()).await?;
                let merged = match (left.as_ref(), right.as_ref()) {
                    (Page::Leaf(a), Page::Leaf(b)) if a.len() + b.len() <= wire::LEAF_ENTRIES => {
                        Some(Page::Leaf(a.iter().chain(b).cloned().collect()))
                    }
                    (Page::Branch(a), Page::Branch(b)) if a.len() + b.len() <= wire::FANOUT => {
                        Some(Page::Branch(a.iter().chain(b).cloned().collect()))
                    }
                    _ => None,
                };
                if let Some(page) = merged {
                    result.pop();
                    result.push(self.save_node(page, uploads).await?);
                    continue;
                }
            }
            result.push(child);
        }
        Ok(result)
    }
}
