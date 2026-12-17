use super::*;
use crate::{
    crypto::{SecretKey, objects},
    format::data_chunk::RecordContext,
    storage::{
        BoxFuture, ObjectStore,
        s3::{ObjectPage, PutResult, StoredObject},
    },
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct RangeStore {
    key: String,
    bytes: Vec<u8>,
    reads: AtomicUsize,
}
impl ObjectStore for RangeStore {
    fn get_data_range<'a>(
        &'a self,
        key: &'a str,
        offset: u64,
        len: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        Box::pin(async move {
            self.reads.fetch_add(1, Ordering::SeqCst);
            assert_eq!(key, self.key);
            let bytes = self
                .bytes
                .get(offset as usize..offset as usize + len)
                .ok_or("invalid range")?;
            Ok(Some(StoredObject {
                bytes: bytes.to_vec(),
                etag: "immutable".into(),
            }))
        })
    }
    fn get<'a>(
        &'a self,
        _: &'a str,
        _: usize,
    ) -> BoxFuture<'a, Result<Option<StoredObject>, ConnectionError>> {
        panic!("whole pack access is forbidden")
    }
    fn put<'a>(
        &'a self,
        _: &'a str,
        _: Vec<u8>,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, Result<PutResult, ConnectionError>> {
        unimplemented!()
    }
    fn head_etag<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<String, ConnectionError>> {
        unimplemented!()
    }
    fn delete<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<(), ConnectionError>> {
        unimplemented!()
    }
    fn delete_checked<'a>(
        &'a self,
        _: &'a str,
        _: &'a str,
    ) -> BoxFuture<'a, Result<(), ConnectionError>> {
        unimplemented!()
    }
    fn list_page<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, Result<ObjectPage, ConnectionError>> {
        unimplemented!()
    }
}

#[tokio::test]
async fn http_share_limits_ranges_decrypts_and_persists_revocation() {
    let id = new_id().unwrap();
    let pack = new_id().unwrap();
    let other = new_id().unwrap();
    let fs = *uuid::Uuid::parse_str(&id).unwrap().as_bytes();
    let secret = SecretKey::generate().unwrap();
    let name = record_name(&id, &pack);
    let offset = 71;
    let context = RecordContext {
        filesystem_id: &fs,
        data_id: &fs,
        object_key: &name,
        offset: u64::from(offset),
    };
    let plaintext = b"only these visible bytes";
    let record = objects::seal_record(&secret, &context, &suite().unwrap(), plaintext).unwrap();
    let mut bytes = vec![99; offset as usize];
    bytes.extend_from_slice(&record);
    bytes.extend_from_slice(b"private adjacent record");
    let store = Arc::new(RangeStore {
        key: pack_key("shares/", &id, &pack),
        bytes,
        reads: AtomicUsize::new(0),
    });
    let db = std::env::temp_dir().join(format!("simultafs-share-{id}.sqlite"));
    let token = "random-administrative-token-for-test-1234";
    let server = server::Server::open(&db, store.clone(), "shares/".into(), token).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/shares/{id}", listener.local_addr().unwrap());
    let app = server.clone().router();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let client = http_client().unwrap();
    let registration = Registration {
        manifest: seal_manifest(
            &id,
            &secret,
            &Manifest {
                version: 1,
                size: plaintext.len() as u64,
                packs: vec![Pack {
                    id: pack.clone(),
                    offset,
                    len: plaintext.len() as u32,
                }],
            },
        )
        .unwrap(),
        packs: vec![Grant {
            pack: pack.clone(),
            offset,
            len: record.len() as u32,
        }],
    };
    assert_eq!(
        client
            .post(&url)
            .json(&registration)
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(
        client
            .post(&url)
            .bearer_auth(token)
            .json(&registration)
            .send()
            .await
            .unwrap()
            .status(),
        201
    );
    assert_eq!(
        client
            .post(&url)
            .bearer_auth(token)
            .json(&registration)
            .send()
            .await
            .unwrap()
            .status(),
        409
    );
    let encrypted = read_response(client.get(&url).send().await.unwrap(), MAX_MANIFEST)
        .await
        .unwrap();
    assert_eq!(
        open_manifest(&id, &secret, &encrypted).unwrap().size,
        plaintext.len() as u64
    );
    let reopened = server::Server::open(&db, store.clone(), "shares/".into(), token).unwrap();
    drop(reopened);
    for path in [
        format!("{url}/packs/{pack}?offset=0&len={}", record.len()),
        format!(
            "{url}/packs/{pack}?offset={offset}&len={}",
            record.len() + 1
        ),
        format!("{url}/packs/{other}?offset={offset}&len={}", record.len()),
        format!("{url}/packs/{pack}"),
        url.replace(&id, &other),
    ] {
        assert!(
            client
                .get(path)
                .send()
                .await
                .unwrap()
                .status()
                .is_client_error()
        );
    }
    assert_eq!(store.reads.load(Ordering::SeqCst), 0);
    let range_url = format!("{url}/packs/{pack}?offset={offset}&len={}", record.len());
    let response = client.get(&range_url).send().await.unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let bytes = read_response(response, record.len()).await.unwrap();
    assert_eq!(
        &*objects::open_record(
            &secret,
            &context,
            &suite().unwrap(),
            plaintext.len() as u32,
            &bytes
        )
        .unwrap(),
        plaintext
    );
    assert_eq!(
        client
            .delete(&url)
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert_eq!(client.get(&range_url).send().await.unwrap().status(), 200);
    assert_eq!(
        client
            .delete(&url)
            .bearer_auth(token)
            .send()
            .await
            .unwrap()
            .status(),
        204
    );
    assert_eq!(client.get(&url).send().await.unwrap().status(), 404);
    assert_eq!(client.get(&range_url).send().await.unwrap().status(), 404);
    assert_eq!(store.reads.load(Ordering::SeqCst), 2);
    task.abort();
    let _ = task.await;
    drop(server);
    let reopened = server::Server::open(&db, store, "shares/".into(), token).unwrap();
    // The revoked UUID stays absent after reopening the actual SQLite database.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/shares/{id}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, reopened.router()).await.unwrap();
    });
    assert_eq!(client.get(url).send().await.unwrap().status(), 404);
    task.abort();
    let _ = task.await;
    std::fs::remove_file(db).unwrap();
}
