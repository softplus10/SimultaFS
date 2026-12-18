//! GC-owned acceleration of the immutable winning history chain. A checkpoint
//! covers a contiguous prefix starting at applied. Writers only append to R.
use super::rc_tree::{address, reference};
use super::*;
use crate::{
    btree::{self, Address, Change, Engine, Input, Node, Spec, Store, View},
    format::{
        codec,
        gc::{DeltaChild as Child, DeltaPage as Page, DeltaRow as Row, History, MAX_RECORD},
        header::FormatError,
    },
};

fn row(record: &Reference, h: &History) -> Row {
    Row {
        generation: h.generation,
        retired_at: h.retired_at,
        record: record.clone(),
        tree: h.tree.clone(),
        work: (h.unlinked.len() + h.releases.len() + h.retired_snapshots.len()) as u64,
        drops: !h.retired_snapshots.is_empty(),
    }
}

#[derive(Clone)]
struct Tree;
impl Spec for Tree {
    type Key = u64;
    type Entry = Row;
    type Child = Child;
    type Page = Page;
    fn key(e: &Row) -> &u64 {
        &e.generation
    }
    fn first(c: &Child) -> &u64 {
        &c.first
    }
    fn last(c: &Child) -> Option<&u64> {
        Some(&c.last)
    }
    fn address(c: &Child) -> Address {
        address(&c.page)
    }
    fn view(p: &Page) -> View<'_, Row, Child> {
        match p {
            Page::Leaf(v) => View::Leaf(v),
            Page::Branch(v) => View::Branch(v),
        }
    }
    fn leaf(v: Vec<Row>) -> Page {
        Page::Leaf(v)
    }
    fn branch(v: Vec<Child>) -> Page {
        Page::Branch(v)
    }
    fn encode(p: &Page) -> std::result::Result<Vec<u8>, FormatError> {
        codec::frame(b"SMTFSDIX", 1, btree::MAX_BYTES, p)
    }
    fn summarize(p: &Page, a: Address, height: u8) -> std::result::Result<Child, FormatError> {
        let err = FormatError::Invalid("invalid delta index");
        let (first, last, newest, work, drops) = match p {
            Page::Leaf(v) if height == 0 && !v.is_empty() => {
                for e in v {
                    e.record.validate(MAX_RECORD)?;
                }
                if v.windows(2)
                    .any(|w| w[0].generation.checked_add(1) != Some(w[1].generation))
                {
                    return Err(err);
                }
                let end = v.last().unwrap();
                (
                    v[0].generation,
                    end.generation,
                    end.record.clone(),
                    v.iter().try_fold(0u64, |a, c| a.checked_add(c.work)),
                    v.iter().any(|e| e.drops),
                )
            }
            Page::Branch(v) if height > 0 && !v.is_empty() => {
                for c in v {
                    c.validate()?;
                    if c.height != height - 1 {
                        return Err(err);
                    }
                }
                if v.windows(2).any(|w| w[0].last + 1 != w[1].first) {
                    return Err(err);
                }
                let end = v.last().unwrap();
                (
                    v[0].first,
                    end.last,
                    end.newest.clone(),
                    v.iter().try_fold(0u64, |a, c| a.checked_add(c.work)),
                    v.iter().any(|c| c.drops),
                )
            }
            _ => return Err(err),
        };
        let child = Child {
            first,
            last,
            page: reference(a),
            height,
            newest,
            work: work.ok_or(err)?,
            drops,
        };
        child.validate()?;
        Ok(child)
    }
}

struct Adapter<'a>(&'a NamespaceStore);
impl Store<Tree> for Adapter<'_> {
    type Error = ConnectionError;
    type Writes = ();
    fn epoch(&self) -> u64 {
        self.0.current_epoch()
    }
    fn invalid(&self, why: &'static str) -> ConnectionError {
        why.into()
    }
    fn conflict(&self) -> ConnectionError {
        "delta index overlap".into()
    }
    fn too_large(&self) -> ConnectionError {
        "delta index overflow".into()
    }
    fn load<'a>(&'a self, input: &'a Input<Tree>) -> BoxFuture<'a, Result<btree::Loaded<Tree>>> {
        Box::pin(async move {
            let (expected, h) = input
                .expected
                .as_ref()
                .ok_or("delta index summary missing")?;
            let data = self.0.get_gc("history", &expected.page).await?;
            let page = codec::unframe(b"SMTFSDIX", 1, btree::MAX_BYTES, &data)?;
            if Tree::summarize(&page, input.address, *h)? != *expected {
                return Err("delta index summary mismatch".into());
            }
            Ok((Arc::new(page), *h))
        })
    }
    fn stage<'a>(&'a self, node: &'a Node<Tree>, _: &'a mut ()) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let key = self.0.gc_key("history", &node.child.page);
            let bytes = self.0.seal_gc(
                &key,
                node.plain.as_ref().ok_or("missing delta index bytes")?,
            )?;
            self.0.reserve_upload(&key, &bytes).await?;
            if !matches!(
                self.0.inner.base.put_immutable(&key, bytes).await?,
                PutResult::Applied(_)
            ) {
                return Err("delta index collision".into());
            }
            Ok(())
        })
    }
}

pub(crate) struct Window {
    pub prefix: Vec<(Reference, History)>,
    pub pins: Vec<u64>,
    pub boundary: Root,
    pub total: usize,
    /// All newly discovered rows. A partial release can checkpoint these
    /// before it is safe to advance applied.
    pub additions: Vec<Row>,
    pub more: bool,
}

struct Cut {
    clock: u64,
    retention: u64,
    generations: usize,
    bytes: u64,
    open: bool,
}

impl Cut {
    // The first excluded row supplies the exact post-cut tree. Keep walking
    // only drop-bearing subtrees for the pins protecting the selected prefix.
    fn take(&mut self, window: &mut Window, e: &Row) -> bool {
        if !self.open {
            return false;
        }
        let expired = e.retired_at.saturating_add(self.retention) <= self.clock;
        let len = u64::from(e.record.len);
        if expired
            && window.prefix.len() < self.generations
            && (window.prefix.is_empty() || len <= self.bytes)
        {
            self.bytes = self.bytes.saturating_sub(len);
            return true;
        }
        self.open = false;
        window.more = expired;
        window.boundary.generation = e.generation;
        window.boundary.tree = e.tree.clone();
        false
    }
}

impl NamespaceStore {
    pub(crate) async fn gc_window(
        &self,
        root: &Root,
        limit: usize,
        clock: u64,
        retention: u64,
        generations: usize,
        history_bytes: u64,
    ) -> Result<Window> {
        let (gc, _) = self.gc_register().await?;
        let start = gc.applied;
        let end = gc.delta.as_ref().map_or(start, |c| c.last + 1);
        if start > root.gc.floor || end > root.generation || root.generation - start > limit as u64
        {
            return Err("invalid delta coverage or history limit".into());
        }
        let mut work = gc.delta.as_ref().map_or(0, |c| c.work);
        if work > limit as u64 {
            return Err("GC history work limit".into());
        }
        let mut next = root.gc.history.clone();
        // Walk the unindexed suffix once, newest first. Retain compact index
        // rows and pins, plus at most one batch of the oldest record bodies.
        let mut tail = Vec::new();
        let mut bodies = VecDeque::new();
        let mut bytes = 0u64;
        for generation in (end..root.generation).rev() {
            let r = next.ok_or("missing delta suffix")?;
            let h = History::decode(&self.get_gc("history", &r).await?)?;
            if h.generation != generation {
                return Err("delta generation order".into());
            }
            let entry = row(&r, &h);
            work = work.checked_add(entry.work).ok_or("delta overflow")?;
            if work > limit as u64 {
                return Err("GC history work limit".into());
            }
            next = h.previous.clone();
            tail.push((entry, h.retired_snapshots.clone()));
            bytes += u64::from(r.len);
            bodies.push_front((r, h));
            while bodies.len() > 1 && (bodies.len() > generations || bytes > history_bytes) {
                bytes -= u64::from(bodies.pop_back().unwrap().0.len);
            }
        }
        let mut window = Window {
            prefix: vec![],
            pins: vec![],
            boundary: root.clone(),
            total: (root.generation - start) as usize,
            additions: vec![],
            more: false,
        };
        let mut cut = Cut {
            clock,
            retention,
            generations,
            bytes: history_bytes,
            open: true,
        };
        if let Some(c) = gc.delta {
            if next.as_ref() != Some(&c.newest) {
                return Err("delta index disconnected".into());
            }
            let store = Adapter(self);
            let mut cursor =
                Engine::new(&store).range(Input::child(c.clone(), c.height), start..end);
            // After the first live generation only snapshot drops can affect
            // the RC fold. Their paths are flagged all the way to the root.
            while let Some(batch) = cursor
                .next_batch(|i| Ok(cut.open || i.expected.as_ref().is_some_and(|(c, _)| c.drops)))
                .await?
            {
                for e in batch {
                    let selected = cut.take(&mut window, &e);
                    if selected || e.drops {
                        let h = History::decode(&self.get_gc("history", &e.record).await?)?;
                        if row(&e.record, &h) != e {
                            return Err("indexed history mismatch".into());
                        }
                        if selected {
                            window.prefix.push((e.record, h))
                        } else {
                            window.pins.extend(h.retired_snapshots)
                        }
                    }
                }
            }
        }
        for (entry, drops) in tail.into_iter().rev() {
            if cut.take(&mut window, &entry) {
                let body = bodies.pop_front().ok_or("missing history window")?;
                window.prefix.push(body);
            } else {
                window.pins.extend(drops);
            }
            window.additions.push(entry);
        }
        window.prefix.reverse();
        Ok(window)
    }

    pub(super) async fn mark_delta(
        &self,
        child: &Child,
        keys: &mut BTreeSet<String>,
        limit: usize,
    ) -> Result<()> {
        self.collect_delta_pages(child, keys, limit, true).await
    }

    async fn collect_delta_pages(
        &self,
        child: &Child,
        keys: &mut BTreeSet<String>,
        limit: usize,
        verify_leaves: bool,
    ) -> Result<()> {
        let store = Adapter(self);
        let mut cursor = Engine::new(&store).scan(Input::child(child.clone(), child.height));
        while cursor
            .next_page(|i| {
                if keys.len() >= limit
                    || !keys.insert(self.gc_key("history", &reference(i.address)))
                {
                    return Err("delta page cycle/limit".into());
                }
                // A detached leaf has no descendants. Its authenticated parent
                // (or G for a leaf root) already supplied the retirement key.
                Ok(verify_leaves || !matches!(i.expected, Some((_, 0))))
            })
            .await?
            .is_some()
        {}
        Ok(())
    }

    pub(super) async fn edit_delta(
        &self,
        mut current: Option<Child>,
        cut: u64,
        additions: &[Row],
        keys: &mut BTreeSet<String>,
        limit: usize,
    ) -> Result<Option<Child>> {
        let store = Adapter(self);
        let engine = Engine::new(&store);
        let name = |a| self.gc_key("history", &reference(a));
        if let Some(c) = &current
            && c.first < cut
        {
            let removed = engine
                .remove_range(
                    btree::Root {
                        child: c.clone(),
                        height: c.height,
                    },
                    c.first..cut,
                    &mut (),
                )
                .await?;
            keys.extend(removed.finished.retired.into_iter().map(name));
            for sub in removed.detached {
                self.collect_delta_pages(&sub.child, keys, limit, false)
                    .await?;
            }
            current = removed.finished.root.map(|r| r.child);
        }
        if additions.is_empty() {
            return Ok(current);
        }
        let out = if let Some(c) = current {
            let changes = additions
                .iter()
                .map(|e| (e.generation, Change::exact(None, Some(e.clone()))))
                .collect();
            let edit = engine
                .apply(
                    Some(Input::child(c.clone(), c.height)),
                    changes,
                    &mut btree::Prepared::new(),
                    &mut (),
                )
                .await?;
            engine.finish(edit, &mut ()).await?
        } else {
            engine
                .build_sorted(additions.iter().cloned().map(Ok), &mut ())
                .await?
        };
        keys.extend(out.retired.into_iter().map(name));
        Ok(out.root.map(|r| r.child))
    }
}
