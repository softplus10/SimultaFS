//! Exact inventory and reachability bits, private to a single offline scan.
//! Empty SQLite filenames select temporary disk-backed databases. No recovery
//! journal is needed: any I/O error abandons the entire scan.
use crate::{
    storage::s3::ListedObject,
    volume::{Error, Result},
};
use rusqlite::{Connection, OptionalExtension, params};
use std::sync::Mutex;

pub(in crate::volume) struct Inventory {
    db: Mutex<Connection>,
    len: usize,
    limit: usize,
}

impl Inventory {
    pub(in crate::volume) fn new(limit: usize) -> Result<Self> {
        let db = Connection::open("")?;
        db.execute_batch(
            "PRAGMA cache_size=-2048; PRAGMA journal_mode=OFF;
          CREATE TABLE objects(key TEXT PRIMARY KEY, etag TEXT NOT NULL, size INTEGER NOT NULL,
            live INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
          BEGIN",
        )?;
        Ok(Self {
            db: Mutex::new(db),
            len: 0,
            limit,
        })
    }
    pub(in crate::volume) fn len(&self) -> usize {
        self.len
    }
    pub(in crate::volume) fn push(&mut self, object: ListedObject) -> Result<()> {
        if self.len >= self.limit {
            return Err(Error::Other(
                "GC inventory exceeds --max-objects; nothing deleted".into(),
            ));
        }
        let db = self.db.get_mut().unwrap();
        // Round-trip the full unsigned bit pattern, including large foreign keys.
        let n = db
            .prepare_cached(
                "INSERT INTO objects(key,etag,size) VALUES(?,?,?) ON CONFLICT(key) DO NOTHING",
            )?
            .execute(params![object.key, object.etag, object.size as i64])?;
        if n != 1 {
            return Err(Error::Other(
                "GC inventory repeated an object; nothing deleted".into(),
            ));
        }
        self.len += 1;
        Ok(())
    }

    pub(in crate::volume) fn get(&self, key: &str) -> Result<Option<ListedObject>> {
        let db = self.db.lock().unwrap();
        let mut stmt = db.prepare_cached("SELECT etag,size FROM objects WHERE key=?")?;
        Ok(stmt
            .query_row([key], |row| {
                Ok(ListedObject {
                    key: key.to_owned(),
                    etag: row.get(0)?,
                    size: row.get::<_, i64>(1)? as u64,
                })
            })
            .optional()?)
    }
    pub(in crate::volume) fn contains_key(&self, key: &str) -> Result<bool> {
        Ok(self.get(key)?.is_some())
    }
    pub(super) fn mark_if_present(&self, key: &str) -> Result<bool> {
        let db = self.db.lock().unwrap();
        let mut stmt = db.prepare_cached("UPDATE objects SET live=1 WHERE key=?")?;
        Ok(stmt.execute([key])? == 1)
    }
    pub(super) fn mark(&self, key: &str) -> Result<()> {
        if !self.mark_if_present(key)? {
            return Err(Error::Other(
                format!("GC: referenced object missing from inventory: {key}").into(),
            ));
        }
        Ok(())
    }
    // Callers must not re-enter this inventory from the callback.
    pub(in crate::volume) fn visit(
        &self,
        mut f: impl FnMut(ListedObject, bool) -> Result<()>,
    ) -> Result<()> {
        let db = self.db.lock().unwrap();
        let mut stmt = db.prepare("SELECT key,etag,size,live FROM objects ORDER BY key")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            f(
                ListedObject {
                    key: row.get(0)?,
                    etag: row.get(1)?,
                    size: row.get::<_, i64>(2)? as u64,
                },
                row.get(3)?,
            )?;
        }
        Ok(())
    }
    pub(in crate::volume) fn verify(&self, other: &Self) -> Result<()> {
        if self.len != other.len {
            return Err(Error::Conflict);
        }
        let other = other.db.lock().unwrap();
        let mut stmt = other.prepare("SELECT key,etag,size FROM objects ORDER BY key")?;
        let mut rows = stmt.query([])?;
        self.visit(|object, _| {
            let row = rows.next()?.ok_or(Error::Conflict)?;
            if row.get::<_, String>(0)? != object.key
                || row.get::<_, String>(1)? != object.etag
                || row.get::<_, i64>(2)? as u64 != object.size
            {
                return Err(Error::Conflict);
            }
            Ok(())
        })
    }
}

#[test]
fn duplicate_keys_budgets_and_rechecks_fail_closed() {
    let object = |key: &str, size| ListedObject {
        key: key.into(),
        etag: "old".into(),
        size,
    };
    let mut a = Inventory::new(2).unwrap();
    a.push(object("b", 2)).unwrap();
    assert!(a.push(object("b", 3)).is_err());
    a.push(object("a", u64::MAX)).unwrap();
    assert!(a.push(object("c", 0)).is_err());
    assert!(a.mark("missing").is_err());
    a.mark("b").unwrap();
    let mut b = Inventory::new(2).unwrap();
    b.push(object("a", u64::MAX)).unwrap();
    assert!(a.verify(&b).is_err());
    b.push(object("b", 2)).unwrap();
    a.verify(&b).unwrap();
    let mut c = Inventory::new(2).unwrap();
    c.push(object("a", 0)).unwrap();
    c.push(object("b", 2)).unwrap();
    assert!(a.verify(&c).is_err());
}

#[test]
fn default_inventory_exceeds_former_ceiling_and_spills() {
    let limit = crate::volume::GcOptions::default().max_objects;
    assert_eq!(limit, 1_000_000);
    let mut inventory = Inventory::new(limit).unwrap();
    for i in 0..100_005 {
        inventory
            .push(ListedObject {
                key: format!("unit/packs/{i:032x}"),
                etag: format!("etag-{i}"),
                size: i,
            })
            .unwrap();
    }
    let db = inventory.db.get_mut().unwrap();
    let pages: i64 = db.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
    let size: i64 = db.query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
    assert!(pages * size > 2 * 1024 * 1024);
    assert_eq!(
        inventory
            .get(&format!("unit/packs/{:032x}", 100004))
            .unwrap()
            .unwrap()
            .size,
        100004
    );
}

#[test]
#[ignore = "manual inventory benchmark, two million SQLite rows"]
fn benchmark_million_object_recheck() {
    use std::time::Instant;
    let limit = crate::volume::GcOptions::default().max_objects;
    let build = || {
        let start = Instant::now();
        let mut inventory = Inventory::new(limit).unwrap();
        for i in 0..limit {
            inventory
                .push(ListedObject {
                    key: format!("unit/packs/{i:032x}"),
                    etag: format!("etag-{i}"),
                    size: i as u64,
                })
                .unwrap();
        }
        let db = inventory.db.get_mut().unwrap();
        let pages: i64 = db.query_row("PRAGMA page_count", [], |r| r.get(0)).unwrap();
        let size: i64 = db.query_row("PRAGMA page_size", [], |r| r.get(0)).unwrap();
        eprintln!(
            "rows={limit} build={:?} database_bytes={}",
            start.elapsed(),
            pages * size
        );
        inventory
    };
    let first = build();
    assert!(
        first
            .mark("unit/packs/00000000000000000000000000000000")
            .is_ok()
    );
    let second = build();
    let start = Instant::now();
    first.verify(&second).unwrap();
    eprintln!("exact recheck={:?}", start.elapsed());
}
