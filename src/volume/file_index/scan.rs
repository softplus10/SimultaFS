//! Offline verification never needs a mutable working copy of the file indexes.
use super::*;
use rusqlite::{Connection, params};
use sha2::{Digest, Sha256};

pub(in crate::volume) enum Reference<'a> {
    Page(String),
    Piece(&'a Piece),
}

// Preserve ChunkedContent's cross-leaf record-context check. Spill fingerprints
// only, never the file's data keys. SQLite's empty filename is a private
// temporary database removed on close, with a bounded page cache.
fn contexts() -> rusqlite::Result<Connection> {
    let db = Connection::open("")?;
    db.execute_batch("PRAGMA cache_size=-1024; PRAGMA journal_mode=OFF;
        CREATE TABLE records(pack BLOB, off INTEGER, digest BLOB, PRIMARY KEY(pack, off)) WITHOUT ROWID;
        CREATE TABLE counts(pack BLOB PRIMARY KEY,owner BLOB,birth BLOB,n INTEGER) WITHOUT ROWID;
        BEGIN")?;
    Ok(db)
}

impl Volume {
    pub(in crate::volume) async fn scan_file(
        &self,
        l: &Loaded,
        mut visit: impl FnMut(Reference<'_>) -> Result<()>,
    ) -> Result<()> {
        let root = match &l.body.content {
            InodeContent::Indexed(root) => root,
            InodeContent::Chunks(c) => {
                for p in &c.extents {
                    visit(Reference::Piece(p))?
                }
                return Ok(());
            }
            InodeContent::Inline(_) => return Ok(()),
        };
        let db = contexts()?;
        let mut allocated = root.inline.len() as u64;
        for (tree, extents) in [(&root.extents, true), (&root.versions, false)] {
            let Some(tree) = tree else { continue };
            let mut todo = vec![(tree.child.clone(), tree.height)];
            // Authenticated, strictly ordered non-overlapping bounds plus
            // decreasing height exclude repeats within each tree.
            while let Some((c, h)) = todo.pop() {
                let _memory = self.resources.work_memory(u64::from(c.len) * 8 + 1024)?;
                let page = self.index_page(l, &c, h, &mut BTreeMap::new()).await?;
                visit(Reference::Page(self.file_page_name(l, &c)?))?;
                match page {
                    Page::Branch(children) => {
                        todo.extend(children.into_iter().rev().map(|c| (c, h - 1)))
                    }
                    Page::Leaf(records) if extents => {
                        let mut check = db.prepare_cached(
                            "INSERT INTO records VALUES (?1,?2,?3)
                             ON CONFLICT(pack,off) DO UPDATE SET digest=excluded.digest
                             WHERE digest=excluded.digest",
                        )?;
                        let mut counts = db.prepare_cached(
                            "INSERT INTO counts VALUES (?1,?2,?3,1)
                             ON CONFLICT(pack) DO UPDATE SET n=n+1
                             WHERE owner=excluded.owner AND birth=excluded.birth",
                        )?;
                        for r in records {
                            let piece = r.piece()?;
                            if root.packs.is_some()
                                && counts.execute(params![
                                    piece.object,
                                    piece.lifetime.owner,
                                    piece.lifetime.birth.to_be_bytes()
                                ])? != 1
                            {
                                return Err(Error::Invalid);
                            }
                            let digest = Sha256::new()
                                .chain_update(piece.chunk_len.to_le_bytes())
                                .chain_update(piece.data.id)
                                .chain_update(piece.data.key)
                                .finalize();
                            if check.execute(params![
                                piece.object,
                                piece.record_offset,
                                &digest[..]
                            ])? != 1
                            {
                                return Err(Error::Invalid);
                            }
                            allocated = allocated
                                .checked_add(u64::from(piece.len))
                                .ok_or(Error::TooLarge)?;
                            visit(Reference::Piece(&piece))?;
                        }
                    }
                    Page::Leaf(records) => {
                        if records.iter().any(
                            |r| !matches!(r.value, Value::Version(g) if g <= l.body.generation),
                        ) {
                            return Err(Error::Invalid);
                        }
                    }
                }
            }
        }
        if let Some(tree) = &root.packs {
            // Count from the authenticated extents, independently of the
            // membership index. Discard matched rows to detect omissions.
            let mut db = db;
            let counts = &mut db;
            self.walk_pack_index(l, tree, move |c, page| {
                visit(Reference::Page(self.file_page_id(l, &c.id)?))?;
                if let crate::format::pack_index::Page::Leaf(rows) = page.as_ref() {
                    let mut check = counts.prepare_cached(
                        "DELETE FROM counts WHERE pack=? AND owner=? AND birth=? AND n=?",
                    )?;
                    for row in rows {
                        if check.execute(params![
                            row.pack,
                            row.stamp.owner,
                            row.stamp.birth.to_be_bytes(),
                            row.slices
                        ])? != 1
                        {
                            return Err(Error::Invalid);
                        }
                    }
                }
                Ok(())
            })
            .await?;
            if db.query_row("SELECT EXISTS(SELECT 1 FROM counts)", [], |r| {
                r.get::<_, bool>(0)
            })? {
                return Err(Error::Invalid);
            }
        }
        if allocated != root.allocated {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}
