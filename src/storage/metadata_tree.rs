//! Namespace codec/storage adapter for the shared immutable B+Tree.
use super::*;
use crate::btree::{self, Address, Engine, Input, Node, Spec, Store, View};

#[derive(Clone)]
pub(super) struct Metadata;
pub(super) type Nodes = btree::Edit<Metadata>;

impl Spec for Metadata {
    type Key = String;
    type Entry = Entry;
    type Child = Child;
    type Page = Page;
    fn key(entry: &Entry) -> &String {
        &entry.key
    }
    fn first(child: &Child) -> &String {
        &child.first
    }
    fn address(child: &Child) -> Address {
        Address {
            epoch: child.page.epoch,
            id: child.page.id,
            len: child.page.len,
        }
    }
    fn view(page: &Page) -> View<'_, Entry, Child> {
        match page {
            Page::Leaf(v) => View::Leaf(v),
            Page::Branch(v) => View::Branch(v),
        }
    }
    fn leaf(entries: Vec<Entry>) -> Page {
        Page::Leaf(entries)
    }
    fn branch(children: Vec<Child>) -> Page {
        Page::Branch(children)
    }
    fn encode(page: &Page) -> std::result::Result<Vec<u8>, crate::format::header::FormatError> {
        page.encode()
    }
    fn summarize(
        page: &Page,
        address: Address,
        height: u8,
    ) -> std::result::Result<Child, crate::format::header::FormatError> {
        let (first, last, actual) = page.bounds();
        if actual != height {
            return Err(crate::format::header::FormatError::Invalid(
                "metadata child height",
            ));
        }
        Ok(Child {
            first: first.into(),
            last: last.into(),
            height,
            page: Reference {
                attempt: None,
                epoch: address.epoch,
                id: address.id,
                len: address.len,
            },
        })
    }
}
impl Store<Metadata> for NamespaceStore {
    type Error = ConnectionError;
    type Writes = PageUploads;
    fn epoch(&self) -> u64 {
        self.current_epoch()
    }
    fn invalid(&self, reason: &'static str) -> ConnectionError {
        reason.into()
    }
    fn too_large(&self) -> ConnectionError {
        "metadata tree too large".into()
    }
    fn conflict(&self) -> ConnectionError {
        "metadata tree precondition conflict".into()
    }
    fn load<'a>(&'a self, input: &'a Input<Metadata>) -> BoxFuture<'a, Result<(Arc<Page>, u8)>> {
        Box::pin(async move {
            let reference = Reference {
                attempt: None,
                epoch: input.address.epoch,
                id: input.address.id,
                len: input.address.len,
            };
            let context = input
                .expected
                .as_ref()
                .map_or_else(Vec::new, |(c, _)| c.context());
            let page = self.page(&reference, &context).await?;
            let height = page.bounds().2;
            if input.expected.as_ref().is_some_and(|(_, h)| *h != height) {
                return Err("metadata child height".into());
            }
            Ok((page, height))
        })
    }
    fn stage<'a>(
        &'a self,
        node: &'a Node<Metadata>,
        uploads: &'a mut PageUploads,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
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
            let page = node.page.clone().ok_or("missing draft node")?;
            let owner = self.clone();
            uploads.spawn(async move {
                owner.reserve_upload(&key, &bytes).await?;
                match owner.inner.base.put_immutable(&key, bytes).await? {
                    PutResult::Applied(_) => {
                        owner.inner.pages.lock().unwrap().insert(
                            (reference.epoch, reference.id, reference.len, Vec::new()),
                            page,
                        );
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
}
impl NamespaceStore {
    pub(super) async fn lookup_entry(&self, root: &Root, key: &str) -> Result<Option<Entry>> {
        let mut next = root.tree.clone();
        let mut context = Vec::new();
        let mut seen = BTreeSet::new();
        while let Some(reference) = next {
            if !seen.insert((reference.epoch, reference.id)) || seen.len() > wire::MAX_DEPTH + 1 {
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
    pub(super) async fn apply(
        &self,
        current: Option<Reference>,
        context: Vec<u8>,
        changes: Changes,
        prepared: &mut Prepared,
        uploads: &mut PageUploads,
    ) -> Result<Nodes> {
        let current = match current {
            Some(r) if !context.is_empty() => {
                let page = self.page(&r, &context).await?;
                let (first, last, height) = page.bounds();
                Some(Input::child(
                    Child {
                        first: first.into(),
                        last: last.into(),
                        height,
                        page: r,
                    },
                    height,
                ))
            }
            Some(r) => Some(Input::root(Address {
                epoch: r.epoch,
                id: r.id,
                len: r.len,
            })),
            None => None,
        };
        let changes = changes
            .into_iter()
            .map(|(key, value)| (key, btree::Change::any(value)))
            .collect();
        Engine::<Metadata, _>::new(self)
            .apply(current, changes, prepared, uploads)
            .await
    }
    pub(super) async fn finish_tree(
        &self,
        nodes: Nodes,
        uploads: &mut PageUploads,
    ) -> Result<Option<Reference>> {
        let tree = Engine::<Metadata, _>::new(self)
            .finish(nodes, uploads)
            .await?;
        while let Some(result) = uploads.join_next().await {
            result??;
        }
        Ok(tree.root.map(|r| r.child.page))
    }
}
