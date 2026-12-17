//! One SQLite WAL connection, owned by one thread. Only ciphertext enters SQL.
//! Concurrent callers share a FULL-synchronous commit; replies follow commit.
use super::{Error, Result};
use rusqlite::{Connection, OpenFlags, OptionalExtension, Transaction, params};
use std::{
    any::Any,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

type Value = Box<dyn Any + Send>;
type Work = Box<dyn FnOnce(&Transaction<'_>) -> Result<Value> + Send>;
struct Job {
    work: Work,
    reply: mpsc::SyncSender<Result<Value>>,
}
pub(super) struct Database {
    sender: Option<mpsc::SyncSender<Job>>,
    worker: Option<thread::JoinHandle<()>>,
    #[cfg(test)]
    pub commits: Arc<AtomicU64>,
}
fn sql(error: rusqlite::Error) -> Error {
    Error::Other(error.into())
}
impl From<rusqlite::Error> for Error {
    fn from(error: rusqlite::Error) -> Self {
        sql(error)
    }
}

impl Database {
    pub fn open(path: &Path, limit: u64) -> Result<Self> {
        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
        )?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;
            PRAGMA temp_store=MEMORY; PRAGMA cache_size=-4096; PRAGMA wal_autocheckpoint=256;
            CREATE TABLE IF NOT EXISTS blobs(kind INTEGER NOT NULL, key TEXT NOT NULL, cipher BLOB NOT NULL, PRIMARY KEY(kind,key)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS intents(id TEXT PRIMARY KEY, inode BLOB NOT NULL, sequence INTEGER NOT NULL, owner BLOB, pinned INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS inode_intents ON intents(inode,sequence);
            CREATE TABLE IF NOT EXISTS pack_members(pack TEXT NOT NULL, token BLOB NOT NULL, PRIMARY KEY(pack,token)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS pack_owner ON pack_members(token);
            CREATE TABLE IF NOT EXISTS namespace_state(sequence INTEGER PRIMARY KEY, failed INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS publication_owners(owner TEXT PRIMARY KEY, sequence INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS usage(singleton INTEGER PRIMARY KEY CHECK(singleton=1), used INTEGER NOT NULL, quota INTEGER NOT NULL);")?;
        let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        let sync: i64 = conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
        if mode != "wal" || sync != 2 {
            return Err(Error::Invalid);
        }
        conn.execute(
            "INSERT OR REPLACE INTO usage SELECT 1,COALESCE(SUM(length(cipher)),0),? FROM blobs",
            [limit.min(i64::MAX as u64) as i64],
        )?;
        conn.execute("UPDATE intents SET owner=NULL", [])?;
        conn.pragma_update(None, "max_page_count", limit / 4096 * 2 + 128)?;
        let (sender, receiver) = mpsc::sync_channel::<Job>(256);
        let commits = Arc::new(AtomicU64::new(0));
        let counter = commits.clone();
        let worker=thread::Builder::new().name("encrypted-journal".into()).spawn(move||{
            let mut fatal:Option<String>=None;
            while let Ok(first)=receiver.recv() {
                let mut jobs=vec![first];
                let deadline=Instant::now()+Duration::from_micros(250);
                while jobs.len()<64 {
                    match receiver.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                        Ok(job)=>jobs.push(job), Err(_)=>break,
                    }
                }
                if let Some(error)=&fatal {
                    for job in jobs { let _=job.reply.send(Err(Error::Other(format!("encrypted journal requires restart after commit failure: {error}").into()))); }
                    continue;
                }
                let batch=(||->Result<_>{
                    let tx=conn.transaction()?;
                    let mut results=vec![];
                    for job in jobs {
                        tx.execute_batch("SAVEPOINT journal_job")?;
                        let result=(job.work)(&tx);
                        if result.is_err() { tx.execute_batch("ROLLBACK TO journal_job")?; }
                        tx.execute_batch("RELEASE journal_job")?;
                        results.push((job.reply,result));
                    }
                    match tx.commit() {
                        Ok(())=>{ counter.fetch_add(1,Ordering::Relaxed); Ok(results) },
                        Err(error)=>{
                            let text=error.to_string();
                            for (reply,_) in results { let _=reply.send(Err(Error::Other(format!("encrypted journal commit failed: {text}").into()))); }
                            Err(error.into())
                        }
                    }
                })();
                match batch {
                    Ok(results)=>for(reply,result)in results { let _=reply.send(result); },
                    Err(error)=>fatal=Some(error.to_string()),
                }
            }
            let _=conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
        })?;
        Ok(Self {
            sender: Some(sender),
            worker: Some(worker),
            #[cfg(test)]
            commits,
        })
    }
    pub fn call<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        if tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
        {
            tokio::task::block_in_place(|| self.call_blocking(work))
        } else {
            self.call_blocking(work)
        }
    }
    fn call_blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Transaction<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .ok_or(Error::Invalid)?
            .send(Job {
                work: Box::new(move |tx| Ok(Box::new(work(tx)?) as Value)),
                reply,
            })
            .map_err(|_| Error::Other("encrypted journal worker stopped".into()))?;
        let result = receiver.recv().map_err(|_| {
            Error::Other("encrypted journal worker stopped before acknowledgement".into())
        })??;
        result
            .downcast::<T>()
            .map(|value| *value)
            .map_err(|_| Error::Invalid)
    }
}
impl Drop for Database {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub(super) fn get(tx: &Transaction<'_>, kind: i64, key: &str) -> Result<Option<Vec<u8>>> {
    Ok(tx
        .query_row(
            "SELECT cipher FROM blobs WHERE kind=? AND key=?",
            params![kind, key],
            |r| r.get(0),
        )
        .optional()?)
}
pub(super) fn put(tx: &Transaction<'_>, kind: i64, key: &str, cipher: &[u8]) -> Result<()> {
    let previous: i64 = tx
        .query_row(
            "SELECT length(cipher) FROM blobs WHERE kind=? AND key=?",
            params![kind, key],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    let (used, quota): (i64, i64) =
        tx.query_row("SELECT used,quota FROM usage WHERE singleton=1", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    let ceiling = quota
        + if kind == super::DATA {
            0
        } else {
            (2 * super::MAX_RECORD) as i64
        };
    if used - previous + cipher.len() as i64 > ceiling {
        return Err(Error::NoSpace);
    }
    let count: i64 = tx.query_row("SELECT count(*) FROM blobs", [], |r| r.get(0))?;
    if previous == 0 && count >= 65_536 {
        return Err(Error::NoSpace);
    }
    tx.execute("INSERT INTO blobs(kind,key,cipher) VALUES(?,?,?) ON CONFLICT(kind,key) DO UPDATE SET cipher=excluded.cipher",params![kind,key,cipher])?;
    tx.execute(
        "UPDATE usage SET used=used-?+? WHERE singleton=1",
        params![previous, cipher.len() as i64],
    )?;
    Ok(())
}
pub(super) fn delete(tx: &Transaction<'_>, kind: i64, key: &str) -> Result<()> {
    let length: i64 = tx
        .query_row(
            "SELECT length(cipher) FROM blobs WHERE kind=? AND key=?",
            params![kind, key],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or(0);
    tx.execute(
        "DELETE FROM blobs WHERE kind=? AND key=?",
        params![kind, key],
    )?;
    tx.execute("UPDATE usage SET used=used-? WHERE singleton=1", [length])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn concurrent_jobs_share_wal_commits_and_failed_jobs_do_not_poison_others() {
        let path = std::env::temp_dir().join(format!(
            "simultafs-wal-{}",
            uuid::Uuid::from_bytes(crate::crypto::random_uuid().unwrap())
        ));
        std::fs::File::create(&path).unwrap();
        let db = Arc::new(Database::open(&path, 1024 * 1024).unwrap());
        let barrier = Arc::new(std::sync::Barrier::new(32));
        let workers = (0..32)
            .map(|i| {
                let db = db.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    db.call(move |tx| {
                        put(tx, 1, &i.to_string(), &[i as u8; 64])?;
                        if i == 11 {
                            return Err(Error::Invalid);
                        }
                        Ok(())
                    })
                })
            })
            .collect::<Vec<_>>();
        for (i, worker) in workers.into_iter().enumerate() {
            assert_eq!(worker.join().unwrap().is_err(), i == 11);
        }
        assert!(db.commits.load(Ordering::Relaxed) < 32);
        assert_eq!(
            db.call(|tx| Ok(
                tx.query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, usize>(0))?
            ))
            .unwrap(),
            31
        );
        drop(db);
        let db = Database::open(&path, 1024 * 1024).unwrap();
        assert!(db.call(|tx| get(tx, 1, "11")).unwrap().is_none());
        assert_eq!(
            db.call(|tx| get(tx, 1, "12")).unwrap().unwrap(),
            vec![12; 64]
        );
        drop(db);
        std::fs::remove_file(path).unwrap();
    }
}
