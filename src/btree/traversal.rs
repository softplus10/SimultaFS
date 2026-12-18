//! Ordered page traversal. The store checks each parent summary on load.
//! A missing last key can be bounded by the next sibling's first key.
use super::*;
use std::{collections::BTreeSet, ops::Range};

pub(crate) struct Cursor<'a, S: Spec, B: Store<S>> {
    store: &'a B,
    stack: Vec<Input<S>>,
    bounds: Option<Range<S::Key>>,
}

impl<S: Spec, B: Store<S>> Cursor<'_, S, B> {
    /// Called before each read so adapters can enforce visit and memory limits.
    /// Returning false prunes a whole subtree, e.g. for interval overlap.
    pub async fn next_page(
        &mut self,
        mut visit: impl FnMut(&Input<S>) -> Result<bool, B::Error>,
    ) -> Result<Option<Arc<S::Page>>, B::Error> {
        while let Some(input) = self.stack.pop() {
            if !visit(&input)? {
                continue;
            }
            let (page, h) = self.store.load(&input).await?;
            match S::view(&page) {
                View::Branch(children) if h > 0 && h <= MAX_HEIGHT && !children.is_empty() => {
                    for (i, c) in children.iter().enumerate().rev() {
                        if let Some(r) = &self.bounds
                            && (S::first(c) >= &r.end
                                || S::last(c).is_some_and(|last| last < &r.start)
                                || children
                                    .get(i + 1)
                                    .is_some_and(|next| S::first(next) <= &r.start))
                        {
                            continue;
                        }
                        self.stack.push(Input::child(c.clone(), h - 1));
                    }
                }
                View::Leaf(_) if h == 0 => {}
                _ => return Err(self.store.invalid("tree page height")),
            }
            return Ok(Some(page));
        }
        Ok(None)
    }
    pub async fn next_batch(
        &mut self,
        mut visit: impl FnMut(&Input<S>) -> Result<bool, B::Error>,
    ) -> Result<Option<Vec<S::Entry>>, B::Error> {
        while let Some(page) = self.next_page(&mut visit).await? {
            if let View::Leaf(rows) = S::view(&page) {
                let mut rows = rows;
                if let Some(r) = &self.bounds {
                    rows = &rows[rows.partition_point(|e| S::key(e) < &r.start)
                        ..rows.partition_point(|e| S::key(e) < &r.end)];
                }
                if !rows.is_empty() {
                    return Ok(Some(rows.to_vec()));
                }
            }
        }
        Ok(None)
    }
}

impl<'a, S: Spec, B: Store<S>> Engine<'a, S, B> {
    pub fn scan(&self, root: Input<S>) -> Cursor<'a, S, B> {
        Cursor {
            store: self.store,
            stack: vec![root],
            bounds: None,
        }
    }
    pub fn range(&self, root: Input<S>, bounds: Range<S::Key>) -> Cursor<'a, S, B> {
        let mut cursor = self.scan(root);
        if bounds.is_empty() {
            cursor.stack.clear()
        }
        cursor.bounds = Some(bounds);
        cursor
    }

    pub async fn get(&self, root: Input<S>, key: S::Key) -> Result<Option<S::Entry>, B::Error> {
        let mut input = root;
        loop {
            let (page, h) = self.store.load(&input).await?;
            match S::view(&page) {
                View::Leaf(rows) if h == 0 => {
                    return Ok(rows
                        .binary_search_by(|e| S::key(e).cmp(&key))
                        .ok()
                        .map(|i| rows[i].clone()));
                }
                View::Branch(children) if h > 0 && h <= MAX_HEIGHT && !children.is_empty() => {
                    let Some(i) = children
                        .partition_point(|c| S::first(c) <= &key)
                        .checked_sub(1)
                    else {
                        return Ok(None);
                    };
                    if S::last(&children[i]).is_some_and(|k| k < &key) {
                        return Ok(None);
                    }
                    input = Input::child(children[i].clone(), h - 1);
                }
                _ => return Err(self.store.invalid("tree page height")),
            }
        }
    }

    /// Fetch each path at most once for a batch of possibly sparse keys.
    pub async fn get_many(
        &self,
        root: Input<S>,
        keys: &BTreeSet<S::Key>,
    ) -> Result<BTreeMap<S::Key, S::Entry>, B::Error> {
        let mut found = BTreeMap::new();
        let mut stack = vec![(root, None::<S::Key>)];
        while let Some((input, upper)) = stack.pop() {
            let first = match &input.expected {
                Some((c, _)) => keys.range(S::first(c).clone()..).next(),
                None => keys.first(),
            };
            let Some(key) = first else { continue };
            if upper.as_ref().is_some_and(|u| key >= u)
                || input
                    .expected
                    .as_ref()
                    .and_then(|(c, _)| S::last(c))
                    .is_some_and(|last| key > last)
            {
                continue;
            }
            let (page, h) = self.store.load(&input).await?;
            match S::view(&page) {
                View::Leaf(rows) if h == 0 => {
                    for row in rows.iter().filter(|e| keys.contains(S::key(e))) {
                        found.insert(S::key(row).clone(), row.clone());
                    }
                }
                View::Branch(children) if h > 0 && h <= MAX_HEIGHT && !children.is_empty() => {
                    let mut end = upper;
                    for child in children.iter().rev() {
                        stack.push((Input::child(child.clone(), h - 1), end));
                        end = Some(S::first(child).clone());
                    }
                }
                _ => return Err(self.store.invalid("tree page height")),
            }
        }
        Ok(found)
    }
}

/// Detached subtrees still own their descendants. Only explicitly rewritten
/// pages appear in finished.retired. The caller decides when to release both.
#[allow(dead_code)] // Used by indexes that trim a key range.
pub(crate) struct Removal<S: Spec> {
    pub finished: Finished<S>,
    pub detached: Vec<Root<S>>,
}
#[allow(dead_code)]
impl<S: Spec, B: Store<S>> Engine<'_, S, B> {
    pub async fn remove_range(
        &self,
        root: Root<S>,
        bounds: Range<S::Key>,
        writes: &mut B::Writes,
    ) -> Result<Removal<S>, B::Error> {
        let mut detached = vec![];
        let mut retired = vec![];
        let nodes = self
            .trim(&root, None, &bounds, &mut detached, &mut retired, writes)
            .await?;
        let finished = if retired.is_empty() && detached.is_empty() {
            Finished {
                root: Some(root),
                retired,
            }
        } else {
            self.finish(Edit { nodes, retired }, writes).await?
        };
        Ok(Removal { finished, detached })
    }

    fn trim<'a>(
        &'a self,
        root: &'a Root<S>,
        upper: Option<&'a S::Key>,
        r: &'a Range<S::Key>,
        detached: &'a mut Vec<Root<S>>,
        retired: &'a mut Vec<Address>,
        writes: &'a mut B::Writes,
    ) -> BoxFuture<'a, Result<Nodes<S>, B::Error>> {
        Box::pin(async move {
            let c = &root.child;
            let h = root.height;
            let existing = || vec![Node::existing(c.clone(), h)];
            if r.is_empty()
                || S::first(c) >= &r.end
                || upper.is_some_and(|u| u <= &r.start)
                || S::last(c).is_some_and(|k| k < &r.start)
            {
                return Ok(existing());
            }
            if S::first(c) >= &r.start
                && (upper.is_some_and(|u| u <= &r.end) || S::last(c).is_some_and(|k| k < &r.end))
            {
                detached.push(Root {
                    child: c.clone(),
                    height: h,
                });
                return Ok(vec![]);
            }
            let input = Input::child(c.clone(), h);
            let (page, height) = self.store.load(&input).await?;
            if h != height || h > MAX_HEIGHT {
                return Err(self.store.invalid("tree summary height"));
            }
            match S::view(&page) {
                View::Leaf(rows) if h == 0 => {
                    let kept: Vec<_> = rows
                        .iter()
                        .filter(|e| !r.contains(S::key(e)))
                        .cloned()
                        .collect();
                    if kept.len() == rows.len() {
                        return Ok(existing());
                    }
                    retired.push(input.address);
                    self.leaves(kept, true)
                }
                View::Branch(children) if h > 0 && !children.is_empty() => {
                    let mut next = Vec::new();
                    for (i, child) in children.iter().enumerate() {
                        let end = children.get(i + 1).map(S::first).or(upper);
                        let sub = Root {
                            child: child.clone(),
                            height: h - 1,
                        };
                        next.extend(self.trim(&sub, end, r, detached, retired, writes).await?);
                    }
                    if next.iter().map(|n| &n.child).eq(children.iter()) {
                        return Ok(existing());
                    }
                    retired.push(input.address);
                    self.branches(next, writes, true).await
                }
                _ => Err(self.store.invalid("tree page height")),
            }
        })
    }
}
