//! Per-inode slice counts. Only crossing zero changes global pack ownership.
use super::*;
use crate::format::{
    gc::PackStamp,
    header::FormatError,
    pack_index::{Child, Entry, Id, Page},
};
use tokio::sync::Mutex;

pub(super) type Pages = BTreeMap<Id, Arc<Page>>;
pub(super) type Counts = BTreeMap<Id, Entry>;
pub(super) type Packs = BTreeMap<Id, PackStamp>;

pub(super) fn add(rows: &mut Counts, p: &Piece) -> Result<()> {
    let row = rows.entry(p.object).or_insert_with(|| Entry {
        pack: p.object,
        stamp: p.lifetime.clone(),
        slices: 0,
    });
    if row.stamp != p.lifetime || row.stamp.owner == [0; 16] {
        return Err(Error::Invalid);
    }
    row.slices = row.slices.checked_add(1).ok_or(Error::TooLarge)?;
    Ok(())
}

#[derive(Clone)]
struct Tree;
impl Spec for Tree {
    type Key = Id;
    type Entry = Entry;
    type Child = Child;
    type Page = Page;
    fn key(e: &Entry) -> &Id {
        &e.pack
    }
    fn first(c: &Child) -> &Id {
        &c.first
    }
    fn address(c: &Child) -> Address {
        Address {
            epoch: 0,
            id: c.id,
            len: c.len,
        }
    }
    fn view(p: &Page) -> View<'_, Entry, Child> {
        match p {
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
    fn encode(p: &Page) -> std::result::Result<Vec<u8>, FormatError> {
        p.encode()
    }
    fn summarize(p: &Page, a: Address, height: u8) -> std::result::Result<Child, FormatError> {
        let c = p.summary(a.id, a.len)?;
        if c.height != height {
            return Err(FormatError::Invalid("pack index height"));
        }
        Ok(c)
    }
}

impl Volume {
    pub(in crate::volume) async fn pack_page(&self, l: &Loaded, c: &Child) -> Result<Arc<Page>> {
        c.validate()?;
        let name = self.file_page_id(l, &c.id)?;
        let stored = l
            ._reader
            .as_ref()
            .unwrap_or(&self.store)
            .get(&name, c.len as usize + 64)
            .await?
            .ok_or(Error::ChunkMissing)?;
        let plain =
            objects::open_chunk(&l.key, &self.fs_id, &name, &l.suite, c.len, &stored.bytes)?;
        Ok(Arc::new(Page::decode(&plain, c)?))
    }

    pub(super) async fn walk_pack_index(
        &self,
        l: &Loaded,
        root: &Child,
        mut visit: impl FnMut(&Child, Arc<Page>) -> Result<()>,
    ) -> Result<()> {
        let mut todo = vec![root.clone()];
        while let Some(c) = todo.pop() {
            let _memory = self.resources.work_memory(u64::from(c.len) * 8 + 1024)?;
            let p = self.pack_page(l, &c).await?;
            if let Page::Branch(children) = p.as_ref() {
                todo.extend(children.iter().rev().cloned());
            }
            visit(&c, p)?;
        }
        Ok(())
    }
}

struct Adapter<'a> {
    v: &'a Volume,
    l: &'a Loaded,
    pages: Mutex<&'a mut Pages>,
    memory: Mutex<Vec<crate::volume::resources::Memory>>,
}
impl Adapter<'_> {
    async fn page(&self, c: &Child) -> Result<Arc<Page>> {
        let mut cache = self.pages.lock().await;
        if let Some(p) = cache.get(&c.id) {
            if &p.summary(c.id, c.len)? != c {
                return Err(Error::Invalid);
            }
            return Ok(p.clone());
        }
        let reservation = self.v.resources.work_memory(u64::from(c.len) * 8 + 1024)?;
        let p = self.v.pack_page(self.l, c).await?;
        self.memory.lock().await.push(reservation);
        cache.insert(c.id, p.clone());
        Ok(p)
    }
    async fn find(&self, mut child: Child, key: Id) -> Result<Option<Entry>> {
        loop {
            if key < child.first || key > child.last {
                return Ok(None);
            }
            match self.page(&child).await?.as_ref() {
                Page::Leaf(rows) => {
                    return Ok(rows
                        .binary_search_by_key(&key, |r| r.pack)
                        .ok()
                        .map(|i| rows[i].clone()));
                }
                Page::Branch(children) => {
                    let i = children.partition_point(|c| c.last < key);
                    child = children.get(i).ok_or(Error::Invalid)?.clone();
                }
            }
        }
    }
}

impl Store<Tree> for Adapter<'_> {
    type Error = Error;
    type Writes = ();
    fn invalid(&self, _: &'static str) -> Error {
        Error::Invalid
    }
    fn too_large(&self) -> Error {
        Error::TooLarge
    }
    fn conflict(&self) -> Error {
        Error::Invalid
    }
    fn load<'a>(&'a self, input: &'a Input<Tree>) -> BoxFuture<'a, Result<(Arc<Page>, u8)>> {
        Box::pin(async move {
            let (c, h) = input.expected.as_ref().ok_or(Error::Invalid)?;
            if c.height != *h {
                return Err(Error::Invalid);
            }
            Ok((self.page(c).await?, *h))
        })
    }
    fn stage<'a>(&'a self, node: &'a Node<Tree>, _: &'a mut ()) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let name = self.v.file_page_id(self.l, &node.child.id)?;
            let bytes = objects::seal_chunk(
                &self.l.key,
                &self.v.fs_id,
                &name,
                &self.l.suite,
                node.plain.as_ref().ok_or(Error::Invalid)?,
            )?;
            if !matches!(
                self.v.store.put(&name, bytes, None).await?,
                PutResult::Applied(_)
            ) {
                return Err(Error::Conflict);
            }
            self.pages.lock().await.insert(
                node.child.id,
                node.page.as_ref().ok_or(Error::Invalid)?.clone(),
            );
            Ok(())
        })
    }
}

// Reserve at least half of the write set for the original edit. This
// limits only one-shot promotion, never the size of an existing index.
// Pack rows and branch summaries both fit 128 per 24 KiB page.
pub(super) fn promotion_fits(mut packs: usize) -> bool {
    let mut pages = 0;
    while packs > 0 {
        packs = packs.div_ceil(crate::btree::MAX_ITEMS);
        pages += packs;
        if packs == 1 {
            break;
        }
    }
    pages <= crate::storage::namespace::MAX_WRITES / 2
}

pub(super) async fn build(
    v: &Volume,
    l: &Loaded,
    rows: Counts,
    pages: &mut Pages,
) -> Result<Option<Child>> {
    if !promotion_fits(rows.len()) {
        return Ok(None);
    }
    let adapter = Adapter {
        v,
        l,
        pages: Mutex::new(pages),
        memory: Mutex::default(),
    };
    Ok(Engine::<Tree, _>::new(&adapter)
        .build_sorted(rows.into_values().map(Ok), &mut ())
        .await?
        .root
        .map(|r| r.child))
}

// Compute both sides from the actual splice, including untouched fragments
// of split records. Equal membership needs no global delta.
#[derive(Default)]
pub(super) struct Delta {
    pub removed: Counts,
    pub added: Counts,
}

impl Delta {
    fn next(&self, id: Id, old: Option<&Entry>) -> Result<Option<Entry>> {
        let mut n = old.map_or(0, |e| e.slices);
        if let Some(r) = self.removed.get(&id) {
            if old.is_none_or(|e| e.stamp != r.stamp) {
                return Err(Error::Invalid);
            }
            n = n.checked_sub(r.slices).ok_or(Error::Invalid)?;
        }
        let added = self.added.get(&id);
        if let Some(a) = added {
            if old.is_some_and(|e| e.stamp != a.stamp) {
                return Err(Error::Invalid);
            }
            n = n.checked_add(a.slices).ok_or(Error::TooLarge)?;
        }
        Ok(if n == 0 {
            None
        } else {
            Some(Entry {
                pack: id,
                slices: n,
                stamp: old.or(added).ok_or(Error::Invalid)?.stamp.clone(),
            })
        })
    }

    pub fn touches(&self, id: &Id) -> bool {
        self.removed.contains_key(id) || self.added.contains_key(id)
    }

    fn touched(&self) -> impl Iterator<Item = Id> + '_ {
        self.removed
            .keys()
            .chain(self.added.keys().filter(|k| !self.removed.contains_key(*k)))
            .copied()
    }

    pub async fn apply(
        &self,
        v: &Volume,
        l: &Loaded,
        root: &Child,
        pages: &mut Pages,
        retired: &mut Vec<String>,
    ) -> Result<(Option<Child>, Packs, Packs)> {
        let adapter = Adapter {
            v,
            l,
            pages: Mutex::new(pages),
            memory: Mutex::default(),
        };
        let mut before = Packs::new();
        let mut after = Packs::new();
        let mut changes = BTreeMap::new();
        for id in self.touched() {
            let old = adapter.find(root.clone(), id).await?;
            let next = self.next(id, old.as_ref())?;
            if old == next {
                continue;
            }
            if let Some(e) = &old {
                before.insert(id, e.stamp.clone());
            }
            if let Some(e) = &next {
                after.insert(id, e.stamp.clone());
            }
            changes.insert(id, Change::exact(old, next));
        }
        if changes.is_empty() {
            return Ok((Some(root.clone()), before, after));
        }
        let engine = Engine::<Tree, _>::new(&adapter);
        let edit = engine
            .apply(
                Some(Input::child(root.clone(), root.height)),
                changes,
                &mut Prepared::new(),
                &mut (),
            )
            .await?;
        let out = engine.finish(edit, &mut ()).await?;
        for a in out.retired {
            pages.remove(&a.id);
            retired.push(v.file_page_id(l, &a.id)?);
        }
        Ok((out.root.map(|r| r.child), before, after))
    }

    pub fn seed(&self, rows: &mut Counts) -> Result<(Packs, Packs)> {
        let mut before = Packs::new();
        let mut after = Packs::new();
        for id in self.touched() {
            let old = rows.remove(&id);
            let next = self.next(id, old.as_ref())?;
            if let Some(e) = old {
                before.insert(id, e.stamp);
            }
            if let Some(e) = next {
                after.insert(id, e.stamp.clone());
                rows.insert(id, e);
            }
        }
        Ok((before, after))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn promotion_budget_includes_internal_nodes() {
        let half = crate::storage::namespace::MAX_WRITES / 2;
        assert!(promotion_fits(128));
        assert!(!promotion_fits(half * crate::btree::MAX_ITEMS));
    }
}
