//! SQLite stores only the ciphertext manifest and an explicit pack allowlist.
use super::{
    MAX_MANIFEST, MAX_PACKS, PACK_SIZE, RECORD_SIZE, Registration, canonical_id, pack_key,
};
use crate::storage::{ObjectStore, s3::ConnectionError};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::{
    path::Path as FsPath,
    sync::{Arc, Mutex},
};
use subtle::ConstantTimeEq;

type ApiResult<T> = Result<T, StatusCode>;
pub struct Server {
    db: Mutex<Connection>,
    store: Arc<dyn ObjectStore>,
    prefix: String,
    admin_hash: [u8; 32],
}
impl Server {
    pub fn open(
        db: &FsPath,
        store: Arc<dyn ObjectStore>,
        prefix: String,
        admin_token: &str,
    ) -> Result<Arc<Self>, ConnectionError> {
        if prefix.is_empty() || !prefix.ends_with('/') || prefix.len() > 800 {
            return Err("share prefix must end in /".into());
        }
        if admin_token.len() < 32 || !admin_token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(
                "admin token must contain at least 32 printable non-space ASCII bytes".into(),
            );
        }
        let db = Connection::open(db)?;
        db.busy_timeout(std::time::Duration::from_secs(5))?;
        db.execute_batch("PRAGMA foreign_keys = ON;
            CREATE TABLE IF NOT EXISTS shares (id TEXT PRIMARY KEY, manifest BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS packs (share_id TEXT NOT NULL REFERENCES shares(id) ON DELETE CASCADE,
                pack_id TEXT NOT NULL, offset INTEGER NOT NULL, len INTEGER NOT NULL, PRIMARY KEY (share_id, pack_id, offset, len));")?;
        Ok(Arc::new(Self {
            db: Mutex::new(db),
            store,
            prefix,
            admin_hash: Sha256::digest(admin_token.as_bytes()).into(),
        }))
    }
    fn authorize(&self, headers: &HeaderMap) -> ApiResult<()> {
        let token = headers
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or(StatusCode::UNAUTHORIZED)?;
        let actual: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if bool::from(actual.ct_eq(&self.admin_hash)) {
            Ok(())
        } else {
            Err(StatusCode::UNAUTHORIZED)
        }
    }
    pub fn router(self: Arc<Self>) -> Router {
        Router::new()
            .route(
                "/v1/shares/{id}",
                post(register).get(manifest).delete(revoke),
            )
            .route("/v1/shares/{id}/packs/{pack}", get(pack))
            .layer(DefaultBodyLimit::max(MAX_MANIFEST * 5 + MAX_PACKS * 120))
            .layer(axum::middleware::map_response(
                |mut response: axum::response::Response| async move {
                    response
                        .headers_mut()
                        .insert("cache-control", "no-store".parse().unwrap());
                    response
                },
            ))
            .with_state(self)
    }
}
fn internal(error: impl std::fmt::Display) -> StatusCode {
    log::error!("share server: {error}");
    StatusCode::INTERNAL_SERVER_ERROR
}
async fn register(
    State(server): State<Arc<Server>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<Registration>,
) -> ApiResult<StatusCode> {
    server.authorize(&headers)?;
    if !canonical_id(&id)
        || input.manifest.len() < 40
        || input.manifest.len() > MAX_MANIFEST
        || input.packs.len() > MAX_PACKS
        || input.packs.iter().any(|p| {
            !canonical_id(&p.pack)
                || p.len <= 40
                || p.len as usize > RECORD_SIZE + 40
                || u64::from(p.offset) + u64::from(p.len) > (PACK_SIZE + 1024 * 40) as u64
        })
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut db = server.db.lock().map_err(internal)?;
    let tx = db.transaction().map_err(internal)?;
    if tx
        .query_row("SELECT 1 FROM shares WHERE id=?1", [&id], |_| Ok(()))
        .optional()
        .map_err(internal)?
        .is_some()
    {
        return Err(StatusCode::CONFLICT);
    }
    tx.execute(
        "INSERT INTO shares VALUES (?1, ?2)",
        params![id, input.manifest],
    )
    .map_err(internal)?;
    for pack in input.packs {
        tx.execute(
            "INSERT OR IGNORE INTO packs VALUES (?1, ?2, ?3, ?4)",
            params![id, pack.pack, pack.offset, pack.len],
        )
        .map_err(internal)?;
    }
    tx.commit().map_err(internal)?;
    Ok(StatusCode::CREATED)
}
async fn manifest(State(server): State<Arc<Server>>, Path(id): Path<String>) -> ApiResult<Bytes> {
    if !canonical_id(&id) {
        return Err(StatusCode::NOT_FOUND);
    }
    let db = server.db.lock().map_err(internal)?;
    let bytes: Vec<u8> = db
        .query_row("SELECT manifest FROM shares WHERE id=?1", [&id], |row| {
            row.get(0)
        })
        .optional()
        .map_err(internal)?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(bytes.into())
}
#[derive(serde::Deserialize)]
struct Range {
    offset: u32,
    len: u32,
}
async fn pack(
    State(server): State<Arc<Server>>,
    Path((id, pack)): Path<(String, String)>,
    Query(range): Query<Range>,
) -> ApiResult<Bytes> {
    if !canonical_id(&id) || !canonical_id(&pack) {
        return Err(StatusCode::NOT_FOUND);
    }
    {
        let db = server.db.lock().map_err(internal)?;
        db.query_row(
            "SELECT 1 FROM packs WHERE share_id=?1 AND pack_id=?2 AND offset=?3 AND len=?4",
            params![id, pack, range.offset, range.len],
            |_| Ok(()),
        )
        .optional()
        .map_err(internal)?
        .ok_or(StatusCode::NOT_FOUND)?;
    }
    let object = server
        .store
        .get_data_range(
            &pack_key(&server.prefix, &id, &pack),
            u64::from(range.offset),
            range.len as usize,
        )
        .await
        .map_err(|error| {
            log::error!("share S3 read: {error}");
            StatusCode::BAD_GATEWAY
        })?
        .ok_or(StatusCode::NOT_FOUND)?;
    // Recheck after S3 I/O so revocations during the fetch take effect.
    {
        let db = server.db.lock().map_err(internal)?;
        db.query_row(
            "SELECT 1 FROM packs WHERE share_id=?1 AND pack_id=?2 AND offset=?3 AND len=?4",
            params![id, pack, range.offset, range.len],
            |_| Ok(()),
        )
        .optional()
        .map_err(internal)?
        .ok_or(StatusCode::NOT_FOUND)?;
    }
    Ok(object.bytes.into())
}
async fn revoke(
    State(server): State<Arc<Server>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> ApiResult<StatusCode> {
    server.authorize(&headers)?;
    if !canonical_id(&id) {
        return Err(StatusCode::NOT_FOUND);
    }
    let db = server.db.lock().map_err(internal)?;
    let changed = db
        .execute("DELETE FROM shares WHERE id=?1", [&id])
        .map_err(internal)?;
    if changed == 0 {
        Err(StatusCode::NOT_FOUND)
    } else {
        Ok(StatusCode::NO_CONTENT)
    }
}
