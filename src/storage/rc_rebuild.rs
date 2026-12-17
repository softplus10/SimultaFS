//! Private, disk-backed census for exclusive repair. The SQLite primary
//! keys support bounded ordered reads. Only the existing authenticated
//! radix pages and their roots are published.
use super::*;
use crate::format::{
    gc::{Count, Identity, IndexPage, PackStamp, Rows},
    snapshot::SnapshotInfo,
};
use futures_util::{StreamExt, TryStreamExt, stream};
use rusqlite::{Connection as Db, params};
use std::sync::Mutex;

#[derive(Debug)]
pub(crate) struct Rebuild(Mutex<Db>);

pub(crate) struct CensusRow {
    pub id: Identity,
    pub refs: u64,
    pub stamp: Option<PackStamp>,
    first: Option<[u8; 8]>,
    last: Option<[u8; 8]>,
    pins: u64,
}

impl Rebuild {
    pub(crate) fn new() -> Result<Self> {
        let db = Db::open("")?;
        db.execute_batch("PRAGMA cache_size=-4096; PRAGMA journal_mode=OFF;
            CREATE TABLE census(id BLOB PRIMARY KEY, refs INTEGER NOT NULL DEFAULT 0,
                stamp BLOB, first BLOB, last BLOB, pins INTEGER NOT NULL DEFAULT 0, snapshot BLOB) WITHOUT ROWID;
            CREATE TABLE owners(pack BLOB, inode BLOB, PRIMARY KEY(pack,inode)) WITHOUT ROWID;
            CREATE TABLE visited(epoch BLOB, id BLOB, PRIMARY KEY(epoch,id)) WITHOUT ROWID;
            CREATE TABLE ordered(path BLOB, id BLOB, value BLOB, PRIMARY KEY(path,id)) WITHOUT ROWID;
            BEGIN")?;
        Ok(Self(Mutex::new(db)))
    }

    // Used with a fresh database for the physical sweep after publication.
    pub(super) fn check_unique(&self, id: &Identity) -> Result<()> {
        let inserted = self
            .0
            .lock()
            .unwrap()
            .prepare_cached("INSERT INTO census(id) VALUES (?) ON CONFLICT DO NOTHING")?
            .execute([postcard::to_allocvec(id)?])?;
        if inserted == 0 {
            return Err("duplicate RC entry".into());
        }
        Ok(())
    }

    pub(crate) fn own(&self, pack: [u8; 16], stamp: &PackStamp, inode: [u8; 16]) -> Result<()> {
        let db = self.0.lock().unwrap();
        let added = db
            .prepare_cached("INSERT INTO owners VALUES (?,?) ON CONFLICT DO NOTHING")?
            .execute(params![pack, inode])?;
        let key = postcard::to_allocvec(&Identity::Pack(pack))?;
        let stamp = postcard::to_allocvec(stamp)?;
        // Count distinct inodes, including non-adjacent slices of the same pack.
        if db
            .prepare_cached(
                "INSERT INTO census(id,refs,stamp) VALUES (?1,?2,?3)
            ON CONFLICT(id) DO UPDATE SET refs=refs+excluded.refs
            WHERE stamp=excluded.stamp AND refs+excluded.refs<=?4",
            )?
            .execute(params![key, added, stamp, crate::format::gc::MAX_ITEMS])?
            != 1
        {
            return Err("inconsistent pack lifetime or too many pack owners".into());
        }
        Ok(())
    }

    pub(crate) fn owners(&self, pack: [u8; 16]) -> Result<Vec<[u8; 16]>> {
        let db = self.0.lock().unwrap();
        let mut stmt = db.prepare_cached("SELECT inode FROM owners WHERE pack=? ORDER BY inode")?;
        Ok(stmt
            .query_map([pack], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub(crate) fn live(&self, id: Identity, refs: u32) -> Result<()> {
        let key = postcard::to_allocvec(&id)?;
        if refs == 0 {
            return Err("zero live reference count".into());
        }
        self.0
            .lock()
            .unwrap()
            .prepare_cached(
                "INSERT INTO census(id,refs) VALUES (?,?)
            ON CONFLICT(id) DO UPDATE SET refs=excluded.refs",
            )?
            .execute(params![key, refs])?;
        Ok(())
    }

    // Snapshot visits are contiguous per identity kind. Use the snapshot ID
    // for deduplication, since multiple snapshots may share a generation.
    pub(crate) fn pin(&self, id: Identity, snapshot: &SnapshotInfo) -> Result<()> {
        let key = postcard::to_allocvec(&id)?;
        let generation = snapshot.generation.to_be_bytes();
        self.0
            .lock()
            .unwrap()
            .prepare_cached(
                "INSERT INTO census(id,first,last,pins,snapshot)
            VALUES (?1,?2,?2,1,?3) ON CONFLICT(id) DO UPDATE SET
            first=min(coalesce(first,?2),?2),last=max(coalesce(last,?2),?2),
            pins=pins+1,snapshot=?3 WHERE snapshot IS NOT ?3",
            )?
            .execute(params![key, generation, snapshot.id])?;
        Ok(())
    }

    pub(crate) fn check_pins(&self, limit: usize) -> Result<()> {
        let pins: u64 = self.0.lock().unwrap().query_row(
            "SELECT count(*) FROM census WHERE pins>0",
            [],
            |r| r.get(0),
        )?;
        if pins > limit as u64 {
            return Err("snapshot lifetime limit".into());
        }
        Ok(())
    }

    pub(crate) fn batch(&self, after: &mut Vec<u8>) -> Result<Vec<CensusRow>> {
        let db = self.0.lock().unwrap();
        let mut query = db.prepare_cached(
            "SELECT id,refs,stamp,first,last,pins FROM census
            WHERE id>? ORDER BY id LIMIT 128",
        )?;
        let mut rows = query.query([after.as_slice()])?;
        let mut batch = vec![];
        while let Some(row) = rows.next()? {
            *after = row.get(0)?;
            batch.push(CensusRow {
                id: postcard::from_bytes(after)?,
                refs: row.get(1)?,
                stamp: row
                    .get::<_, Option<Vec<u8>>>(2)?
                    .map(|v| postcard::from_bytes(&v))
                    .transpose()?,
                first: row.get(3)?,
                last: row.get(4)?,
                pins: row.get(5)?,
            });
        }
        Ok(batch)
    }

    pub(crate) fn stage(
        &self,
        row: CensusRow,
        generation: u64,
        retirement: Option<[u8; 16]>,
    ) -> Result<()> {
        let birth = row.first.map(u64::from_be_bytes).unwrap_or(generation);
        let mut c = Count {
            refs: row.refs,
            birth,
            ..Default::default()
        };
        if row.refs == 0 {
            let last = u64::from_be_bytes(row.last.ok_or("missing saved generation")?);
            c.death = Some(
                last.checked_add(1)
                    .filter(|n| *n <= generation)
                    .ok_or("invalid snapshot lifetime")?,
            );
            c.snapshot_rc = row.pins;
            c.retirement = retirement;
            if matches!(row.id, Identity::Pack(_)) && c.retirement.is_none() {
                return Err("missing retirement".into());
            }
        }
        let mut address = vec![u8::from(c.refs == 0)];
        address.extend(rc::path(&row.id));
        self.0
            .lock()
            .unwrap()
            .prepare_cached("INSERT INTO ordered VALUES (?,?,?)")?
            .execute(params![
                address,
                postcard::to_allocvec(&row.id)?,
                postcard::to_allocvec(&c)?
            ])?;
        Ok(())
    }

    // One lookahead row distinguishes an encodable leaf from a branch.
    fn read_prefix(&self, prefix: &[u8]) -> Result<Vec<(Identity, Count)>> {
        let mut end = prefix.to_vec();
        *end.last_mut().unwrap() += 1;
        let db = self.0.lock().unwrap();
        let mut stmt = db.prepare_cached(
            "SELECT id,value FROM ordered
            WHERE path>=? AND path<? ORDER BY path,id LIMIT ?",
        )?;
        let mut rows = stmt.query(params![prefix, end, rc::LEAF_ROWS + 1])?;
        let mut items = vec![];
        while let Some(row) = rows.next()? {
            items.push((
                postcard::from_bytes(row.get_ref(0)?.as_blob()?)?,
                postcard::from_bytes(row.get_ref(1)?.as_blob()?)?,
            ));
        }
        Ok(items)
    }
}

impl NamespaceStore {
    pub(crate) async fn mark_rebuild_tree(
        &self,
        tree: &Reference,
        db: &Rebuild,
        limit: usize,
        snapshot: Option<&SnapshotInfo>,
    ) -> Result<()> {
        db.0.lock().unwrap().execute("DELETE FROM visited", [])?;
        let mut todo = vec![(tree.clone(), vec![])];
        let mut total = 0;
        let mut mark = |key| -> Result<()> {
            if total >= limit {
                return Err("GC metadata mark limit".into());
            }
            total += 1;
            match snapshot {
                None => db.live(Identity::Metadata(key), 1),
                Some(s) => db.pin(Identity::Metadata(key), s),
            }
        };
        while let Some((r, path)) = todo.pop() {
            db.0.lock()
                .unwrap()
                .prepare_cached("INSERT INTO visited VALUES (?,?)")?
                .execute(params![r.epoch.to_be_bytes(), r.id])?;
            let page = self.page(&r, &path).await?;
            mark(self.page_key(&r))?;
            match page.as_ref() {
                Page::Branch(children) => {
                    todo.extend(children.iter().map(|c| (c.page.clone(), c.context())))
                }
                Page::Leaf(entries) => {
                    for e in entries {
                        if e.inline.is_empty() {
                            mark(self.value_key(&e.key, &e.value))?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn rebuild_page<'a>(
        &'a self,
        db: &'a Rebuild,
        prefix: Vec<u8>,
    ) -> BoxFuture<'a, Result<Option<Reference>>> {
        Box::pin(async move {
            let mut rows = db.read_prefix(&prefix)?;
            if rows.is_empty() && prefix != [0] {
                return Ok(None);
            }
            let rows = if rows.len() <= rc::LEAF_ROWS {
                rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                Rows::Counts(rows)
            } else {
                if prefix.len() > 64 {
                    return Err("RC hash collision".into());
                }
                let width = if prefix.len() == 1 {
                    rc::SHARD_WRITERS
                } else {
                    1
                };
                let mut children = vec![];
                let mut writes = stream::iter(0u8..16)
                    .map(|slot| {
                        let mut p = prefix.clone();
                        p.push(slot);
                        async move {
                            let child = self.rebuild_page(db, p).await?;
                            Ok::<_, ConnectionError>((slot, child))
                        }
                    })
                    .buffered(width);
                // Buffered results preserve the authenticated child order.
                while let Some((slot, child)) = writes.try_next().await? {
                    if let Some(child) = child {
                        children.push((slot, child));
                    }
                }
                Rows::Branch(children)
            };
            Ok(Some(self.put_gc("rc", IndexPage { rows }.encode()?).await?))
        })
    }

    pub(super) async fn rebuild_roots(
        &self,
        db: &Rebuild,
    ) -> Result<(Reference, Option<Reference>)> {
        let live = self
            .rebuild_page(db, vec![0])
            .await?
            .ok_or("missing live root")?;
        Ok((live, self.rebuild_page(db, vec![1]).await?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::metadata::Timestamp;

    #[test]
    fn duplicate_slices_count_once_per_snapshot_and_keep_unsigned_generations() {
        let db = Rebuild::new().unwrap();
        let pack = Identity::Pack([1; 16]);
        let mut snapshot = SnapshotInfo {
            id: [2; 16],
            name: "saved".into(),
            created: Timestamp::now(),
            root: [3; 16],
            tree: Reference {
                attempt: None,
                epoch: 1,
                id: [4; 16],
                len: 1,
            },
            generation: u64::MAX - 1,
            extensions: vec![],
        };
        db.pin(pack.clone(), &snapshot).unwrap();
        db.pin(pack.clone(), &snapshot).unwrap();
        snapshot.id = [5; 16];
        db.pin(pack.clone(), &snapshot).unwrap();
        snapshot.id = [6; 16];
        snapshot.generation = 100;
        db.pin(pack.clone(), &snapshot).unwrap();
        assert!(db.check_pins(0).is_err());
        db.check_pins(1).unwrap();
        let row = db.batch(&mut vec![]).unwrap().pop().unwrap();
        db.stage(row, u64::MAX, Some([7; 16])).unwrap();
        let (identity, count) = db.read_prefix(&[1]).unwrap().pop().unwrap();
        assert_eq!(identity, pack);
        assert_eq!(count.birth, 100);
        assert_eq!(count.death, Some(u64::MAX));
        assert_eq!(count.snapshot_rc, 3);
    }
}
