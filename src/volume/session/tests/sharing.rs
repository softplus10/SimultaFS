//! Publish a pinned file through the sharing server and receive it over HTTP.
use super::*;
use crate::sharing::{client, server};
use std::sync::Arc as StdArc;

async fn volume(server: &Server) -> Arc<Volume> {
    Volume::format(
        Connection::test_client(&server.endpoint),
        "unit/".into(),
        b"sharing",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap()
}
async fn write(
    v: &Arc<Volume>,
    cache: &std::path::Path,
    name: &str,
    parts: &[(u64, Vec<u8>)],
) -> [u8; 16] {
    let loaded = v.create(v.root, name, FILE).await.unwrap();
    let id = loaded.body.id;
    let mut f = v.file(loaded, cache).unwrap();
    for (offset, bytes) in parts {
        f.write(*offset, bytes).await.unwrap();
    }
    f.commit().await.unwrap();
    id
}
fn expected(parts: &[(u64, Vec<u8>)]) -> Vec<u8> {
    let size = parts
        .iter()
        .map(|(o, b)| *o as usize + b.len())
        .max()
        .unwrap_or(0);
    let mut out = vec![0; size];
    for (offset, bytes) in parts {
        out[*offset as usize..*offset as usize + bytes.len()].copy_from_slice(bytes);
    }
    out
}

#[tokio::test]
async fn pinned_share_round_trips_across_packs_holes_and_concurrent_overwrite() {
    let s3 = Server::new();
    let v = volume(&s3).await;
    let pattern = |n: usize, seed: usize| {
        (0..n)
            .map(|i| ((i * 31 + seed) % 251) as u8)
            .collect::<Vec<_>>()
    };
    // Crosses the 4 MiB share pack boundary and leaves a sparse hole in the middle.
    let large = vec![(0, pattern(300_000, 1)), (4_300_000, pattern(250_000, 7))];
    let cases = [
        ("large", large),
        ("small", vec![(0, b"inline-sized share".to_vec())]),
        ("empty", vec![]),
    ];
    let mut ids = vec![];
    for (name, parts) in &cases {
        ids.push(write(&v, &s3.cache, name, parts).await);
    }
    let view = v.pin_committed().await.unwrap();
    // Commits after pinning must not leak into the share.
    let loaded = v.load(ids[0]).await.unwrap();
    let mut f = v.file(loaded, &s3.cache).unwrap();
    f.write(0, &vec![0xEE; 400_000]).await.unwrap();
    f.commit().await.unwrap();
    drop(f);

    let store: StdArc<dyn crate::storage::ObjectStore> =
        StdArc::new(Connection::test_client(&s3.endpoint));
    let db = s3.cache.join("shares.sqlite");
    let token = "share-admin-token-for-the-end-to-end-test";
    let app = server::Server::open(&db, store.clone(), "shares/".into(), token).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app.router()).await.unwrap();
    });

    // The admin gate runs before body extraction: a garbage body without a token is 401.
    let http = crate::sharing::http_client().unwrap();
    let anonymous = http
        .post(format!(
            "{base}/v1/shares/{}",
            crate::sharing::new_id().unwrap()
        ))
        .body("not json")
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);

    let mut first = None;
    for ((name, parts), id) in cases.iter().zip(&ids) {
        let mut uploaded = vec![];
        let prepared = client::prepare(
            &view,
            *id,
            &s3.cache,
            store.as_ref(),
            "shares/",
            &mut uploaded,
        )
        .await
        .unwrap();
        let bytes = expected(parts);
        assert_eq!(
            uploaded.len(),
            bytes.len().div_ceil(crate::sharing::PACK_SIZE)
        );
        assert!(
            uploaded
                .iter()
                .all(|k| k.starts_with(&format!("shares/{}/", prepared.id)))
        );
        assert!(
            client::register(&base, "wrong-token-wrong-token-wrong-token", &prepared)
                .await
                .is_err()
        );
        client::register(&base, token, &prepared).await.unwrap();
        let ticket = prepared.ticket(&base);
        let output = s3.cache.join(format!("received-{name}"));
        client::receive(&ticket, &output).await.unwrap();
        assert_eq!(std::fs::read(&output).unwrap(), bytes, "{name}");
        first.get_or_insert((ticket, output));
    }

    let (ticket, output) = first.unwrap();
    client::revoke(&base, token, &ticket.id).await.unwrap();
    std::fs::remove_file(&output).unwrap();
    assert!(client::receive(&ticket, &output).await.is_err());
    assert!(!output.exists());
    task.abort();
}
