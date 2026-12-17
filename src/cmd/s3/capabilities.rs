use simultafs::{
    crypto,
    storage::s3::{Connection, ConnectionError, PutResult},
};

pub(super) async fn check(c: &Connection, prefix: &str) -> Result<(), ConnectionError> {
    if !prefix.is_empty() && !prefix.ends_with('/') {
        return Err("capabilities prefix must end in /".into());
    }
    c.check_bucket()
        .await
        .map_err(|e| format!("HeadBucket failed: {e}"))?;
    println!("PASS HeadBucket");

    let id = u128::from_le_bytes(crypto::random_array()?);
    let key = format!("{prefix}simultafs-probe-{id:032x}");
    // The transport treats identical bytes after a conflict as a retried success.
    let original = crypto::random_array::<16>()?;
    let first = match c.put_data(&key, original.to_vec(), None).await {
        Ok(PutResult::Applied(etag)) => etag,
        Ok(PutResult::Conflict) => return Err("probe key already exists, aborting".into()),
        Err(e) => {
            return Err(format!(
                "conditional create failed, check for a leftover object at {key}: {e}"
            )
            .into());
        }
    };

    // Only clean up after confirmed creation, even if a later check failed.
    let result = probe(c, &key, &first, &original).await;
    if let Err(e) = cleanup(c, &key).await {
        let prior = result
            .err()
            .map(|err| format!("{err}; "))
            .unwrap_or_default();
        return Err(format!("{prior}cleanup failed for {key}: {e}").into());
    }
    println!("PASS DELETE and missing-object GET");
    result
}

async fn cleanup(c: &Connection, key: &str) -> Result<(), ConnectionError> {
    c.delete(key).await?;
    if c.get_data(key, 16).await?.is_some() {
        return Err("object still readable after DELETE".into());
    }
    Ok(())
}

async fn probe(
    c: &Connection,
    key: &str,
    first: &str,
    original: &[u8],
) -> Result<(), ConnectionError> {
    if !matches!(
        c.put_data(key, b"duplicate-create".to_vec(), None)
            .await
            .map_err(|e| format!("duplicate PUT failed: {e}"))?,
        PutResult::Conflict
    ) {
        return Err("If-None-Match: * allowed a duplicate create".into());
    }
    verify(c, key, first, original).await?;
    println!("PASS If-None-Match: * and readback");

    let a = b"winner-a";
    let b = b"winner-b";
    // Wait for both requests before cleanup, including on transport failure.
    let (left, right) = tokio::join!(
        c.put_data(key, a.to_vec(), Some(first)),
        c.put_data(key, b.to_vec(), Some(first))
    );
    let cas_error = |e| format!("concurrent If-Match PUT failed: {e}");
    let (etag, bytes) = match (left.map_err(cas_error)?, right.map_err(cas_error)?) {
        (PutResult::Applied(tag), PutResult::Conflict) => (tag, a),
        (PutResult::Conflict, PutResult::Applied(tag)) => (tag, b),
        _ => return Err("concurrent If-Match PUTs must have exactly one winner".into()),
    };
    if etag == first {
        return Err("ETag unchanged after replacement".into());
    }
    if !matches!(
        c.put_data(key, b"obsolete".to_vec(), Some(first))
            .await
            .map_err(|e| format!("stale If-Match PUT failed: {e}"))?,
        PutResult::Conflict
    ) {
        return Err("If-Match accepted a stale ETag".into());
    }
    verify(c, key, &etag, bytes).await?;
    println!("PASS concurrent If-Match, stale ETag rejection and winner readback");

    let part = c
        .get_data_range(key, 5, 3)
        .await
        .map_err(|e| format!("Range GET failed: {e}"))?
        .ok_or("Range GET returned no object")?;
    if part.bytes != bytes[5..] || part.etag != etag {
        return Err("Range GET returned incorrect bytes or ETag".into());
    }
    println!("PASS Range GET");

    if c.head_etag(key)
        .await
        .map_err(|e| format!("HEAD failed: {e}"))?
        != etag
    {
        return Err("HEAD returned incorrect ETag".into());
    }
    let page = c
        .list_page(key, None)
        .await
        .map_err(|e| format!("LIST failed: {e}"))?;
    if !page
        .objects
        .iter()
        .any(|o| o.key == key && o.etag == etag && o.size == bytes.len() as u64)
    {
        return Err("LIST missing probe object or returned incorrect size or ETag".into());
    }
    println!("PASS HEAD and ListObjectsV2");
    Ok(())
}

async fn verify(
    c: &Connection,
    key: &str,
    etag: &str,
    bytes: &[u8],
) -> Result<(), ConnectionError> {
    let object = c
        .get_data(key, bytes.len())
        .await
        .map_err(|e| format!("GET failed: {e}"))?
        .ok_or("GET missing probe object")?;
    if object.bytes != bytes || object.etag != etag {
        return Err("GET returned incorrect bytes or ETag".into());
    }
    Ok(())
}
