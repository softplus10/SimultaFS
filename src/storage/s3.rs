//! Pooled S3 client, bounded object reads and conditional object publication.
pub(crate) use multipart::PART_BYTES;
mod multipart;

use super::metadata_cache::MetadataCache;
use std::error::Error;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use aws_sdk_s3::{
    Client,
    config::{
        BehaviorVersion, Credentials, Region, RequestChecksumCalculation, retry::RetryConfig,
        timeout::TimeoutConfig,
    },
};

/// Provider-neutral S3 connection settings. Credentials come from S3_* variables.
#[derive(Clone, Debug)]
pub struct ConnectionConfig {
    pub bucket: String,
    /// Signing region, including provider-specific values such as R2's "auto".
    pub region: String,
    /// Optional base URL for an S3-compatible service.
    pub endpoint_url: Option<String>,
    pub force_path_style: bool,
    pub timeout: Duration,
}

/// A reusable SDK client. Cloning shares the SDK's underlying connection pool.
#[derive(Clone)]
pub struct Connection {
    client: Client,
    bucket: String,
    timeout: Duration,
    data_requests: Arc<Semaphore>,
    control_requests: Arc<Semaphore>,
    metadata_cache: Arc<Mutex<MetadataCache>>,
}

pub type ConnectionError = Box<dyn Error + Send + Sync>;

#[derive(Debug)]
pub(crate) struct ReadLimitExceeded;
impl std::fmt::Display for ReadLimitExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3 object exceeds read limit")
    }
}
impl Error for ReadLimitExceeded {}

fn attempt_timeout(total: Duration) -> Duration {
    (total / 2).max(Duration::from_millis(1))
}

fn should_readback(status: Option<u16>) -> bool {
    match status {
        None => true,
        Some(408 | 409 | 412 | 429 | 500..=599) => true,
        Some(_) => false,
    }
}

impl Connection {
    pub fn with_request_limit(mut self, limit: usize) -> Result<Self, ConnectionError> {
        if !(2..=4096).contains(&limit) {
            return Err("S3 request limit must be 2..4096".into());
        }
        let control = (limit / 2).clamp(1, 4);
        self.data_requests = Arc::new(Semaphore::new(limit - control));
        self.control_requests = Arc::new(Semaphore::new(control));
        Ok(self)
    }
    async fn request(&self, data: bool) -> Result<OwnedSemaphorePermit, ConnectionError> {
        Ok(if data {
            self.data_requests.clone()
        } else {
            self.control_requests.clone()
        }
        .acquire_owned()
        .await?)
    }
    /// Read S3 credentials and construct a pooled S3 client.
    /// This does not create a bucket or access any objects.
    pub fn new(config: ConnectionConfig) -> Result<Self, ConnectionError> {
        let credentials = s3_credentials()?;
        Self::with_credentials(config, credentials)
    }
    fn with_credentials(
        config: ConnectionConfig,
        credentials: Credentials,
    ) -> Result<Self, ConnectionError> {
        if config.bucket.trim().is_empty() {
            return Err("bucket must not be empty".into());
        }
        if config.timeout.is_zero() {
            return Err("timeout must be greater than zero".into());
        }
        if config.region.trim().is_empty() {
            return Err("region must not be empty".into());
        }
        let attempt = attempt_timeout(config.timeout);
        let timeouts = TimeoutConfig::builder()
            .connect_timeout(attempt.min(Duration::from_secs(5)))
            .operation_attempt_timeout(attempt)
            .operation_timeout(config.timeout)
            .build();
        let mut builder = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(config.region))
            .credentials_provider(credentials)
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .retry_config(RetryConfig::adaptive().with_max_attempts(3))
            .force_path_style(config.force_path_style)
            .timeout_config(timeouts);
        if let Some(endpoint) = config.endpoint_url {
            builder = builder.endpoint_url(endpoint);
        }
        Ok(Self {
            client: Client::from_conf(builder.build()),
            bucket: config.bucket,
            timeout: config.timeout,
            data_requests: Arc::new(Semaphore::new(60)),
            control_requests: Arc::new(Semaphore::new(4)),
            metadata_cache: Arc::default(),
        })
    }

    /// Check bucket access without listing, downloading, or writing objects.
    /// A success does not imply permission to read or write individual objects.
    pub async fn check_bucket(&self) -> Result<(), ConnectionError> {
        let _permit = self.request(false).await?;
        self.client
            .head_bucket()
            .bucket(&self.bucket)
            .send()
            .await?;
        Ok(())
    }
}

/// Use only the provider-issued credentials explicitly configured for SimultaFS.
/// No AWS profiles, role discovery, or instance metadata lookups are performed.
fn s3_credentials() -> Result<Credentials, ConnectionError> {
    fn read(name: &str) -> Result<Option<String>, ConnectionError> {
        match std::env::var(name) {
            Ok(value) if value.trim().is_empty() => Err(format!("{name} must not be empty").into()),
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(format!("{name} must contain valid Unicode").into()),
        }
    }
    let access = read("S3_ACCESS_KEY_ID")?;
    let secret = read("S3_SECRET_ACCESS_KEY")?;
    let token = read("S3_SESSION_TOKEN")?;
    match (access, secret, token) {
        (Some(access), Some(secret), token) => Ok(Credentials::new(
            access,
            secret,
            token,
            None,
            "SimultaFS environment",
        )),
        _ => Err(
            "set both S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY; S3_SESSION_TOKEN is optional"
                .into(),
        ),
    }
}

/// Conditional publication result. A conflict is distinct from a transport error.
#[derive(Debug)]
pub enum PutResult {
    Applied(String),
    Conflict,
}
#[derive(Clone)]
pub struct StoredObject {
    pub bytes: Vec<u8>,
    pub etag: String,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedObject {
    pub key: String,
    pub etag: String,
    pub size: u64,
}
pub struct ObjectPage {
    pub objects: Vec<ListedObject>,
    pub next: Option<String>,
}
pub struct DirectoryPage {
    pub page: ObjectPage,
    pub prefixes: Vec<String>,
}
impl Connection {
    /// One bounded inventory page. This is not a point-in-time bucket snapshot.
    pub async fn list_page(
        &self,
        prefix: &str,
        continuation: Option<&str>,
    ) -> Result<ObjectPage, ConnectionError> {
        Ok(self.list_class(prefix, continuation, false).await?.page)
    }
    pub async fn list_directory(
        &self,
        prefix: &str,
        continuation: Option<&str>,
    ) -> Result<DirectoryPage, ConnectionError> {
        self.list_class(prefix, continuation, true).await
    }
    async fn list_class(
        &self,
        prefix: &str,
        continuation: Option<&str>,
        shallow: bool,
    ) -> Result<DirectoryPage, ConnectionError> {
        let _permit = self.request(false).await?;
        let response = self
            .client
            .list_objects_v2()
            .bucket(&self.bucket)
            .prefix(prefix)
            .max_keys(1000)
            .set_delimiter(shallow.then(|| "/".to_owned()))
            .set_continuation_token(continuation.map(str::to_owned))
            .send()
            .await?;
        let mut objects = Vec::new();
        for object in response.contents() {
            let key = object.key().ok_or("S3 LIST response lacks object key")?;
            if !key.starts_with(prefix) {
                return Err("S3 LIST returned a key outside the requested prefix".into());
            }
            objects.push(ListedObject {
                key: key.to_owned(),
                etag: object
                    .e_tag()
                    .ok_or("S3 LIST response lacks ETag")?
                    .to_owned(),
                size: object
                    .size()
                    .filter(|n| *n >= 0)
                    .ok_or("S3 LIST response lacks a valid size")? as u64,
            });
        }
        let mut prefixes = Vec::new();
        if shallow {
            for child in response.common_prefixes() {
                let child = child.prefix().ok_or("S3 LIST common prefix missing")?;
                if !child.starts_with(prefix) || child == prefix || !child.ends_with('/') {
                    return Err("S3 LIST invalid common prefix".into());
                }
                prefixes.push(child.to_owned());
            }
        }
        let next = if response
            .is_truncated()
            .ok_or("S3 LIST lacks truncation status")?
        {
            let token = response
                .next_continuation_token()
                .filter(|t| !t.is_empty() && Some(*t) != continuation)
                .ok_or("S3 LIST pagination did not advance")?;
            if objects.is_empty() && prefixes.is_empty() {
                return Err("S3 LIST returned an empty truncated page".into());
            }
            Some(token.to_owned())
        } else {
            None
        };
        Ok(DirectoryPage {
            page: ObjectPage { objects, next },
            prefixes,
        })
    }
    /// Offline sweep guard only. HEAD + DELETE is NOT atomic: callers must
    /// stop every client. Does not require provider support for conditional DELETE.
    pub async fn delete_checked(&self, key: &str, etag: &str) -> Result<(), ConnectionError> {
        if self.head_etag(key).await? != etag {
            return Err("offline GC candidate ETag changed; no delete issued for this key".into());
        }
        self.delete(key).await
    }
    /// Idempotent cleanup of an immutable object after its reference is retired.
    pub async fn delete(&self, key: &str) -> Result<(), ConnectionError> {
        self.metadata_cache.lock().unwrap().remove(key);
        let _permit = self.request(false).await?;
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await?;
        Ok(())
    }
    pub async fn head_etag(&self, key: &str) -> Result<String, ConnectionError> {
        let _permit = self.request(false).await?;
        let response = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await?;
        Ok(response
            .e_tag()
            .ok_or("S3 HEAD response lacks ETag")?
            .to_owned())
    }
    /// Explicit setup helper; normal format/mount operations never create buckets.
    pub async fn create_bucket(&self) -> Result<(), ConnectionError> {
        let _permit = self.request(false).await?;
        self.client
            .create_bucket()
            .bucket(&self.bucket)
            .send()
            .await?;
        Ok(())
    }
    pub async fn get(
        &self,
        key: &str,
        limit: usize,
    ) -> Result<Option<StoredObject>, ConnectionError> {
        let cached = self.metadata_cache.lock().unwrap().get(key, limit);
        let (result, not_modified) = self.get_class(key, limit, false, None, cached).await?;
        let mut cache = self.metadata_cache.lock().unwrap();
        match &result {
            Some(object) if !not_modified => cache.insert(key, &object.bytes, &object.etag),
            Some(_) => {}
            None => cache.remove(key),
        }
        Ok(result)
    }
    pub async fn get_immutable(
        &self,
        key: &str,
        limit: usize,
    ) -> Result<Option<StoredObject>, ConnectionError> {
        self.get_class(key, limit, false, None, None)
            .await
            .map(|(object, _)| object)
    }
    pub async fn put_immutable(
        &self,
        key: &str,
        bytes: Vec<u8>,
    ) -> Result<PutResult, ConnectionError> {
        self.put_class(key, bytes, None, false, false).await
    }
    pub async fn get_data(
        &self,
        key: &str,
        limit: usize,
    ) -> Result<Option<StoredObject>, ConnectionError> {
        self.get_class(key, limit, true, None, None)
            .await
            .map(|(object, _)| object)
    }
    pub async fn get_data_range(
        &self,
        key: &str,
        offset: u64,
        len: usize,
    ) -> Result<Option<StoredObject>, ConnectionError> {
        if len == 0 {
            return Err("empty range".into());
        }
        let end = offset.checked_add(len as u64).ok_or("range overflow")?;
        self.get_class(key, len, true, Some((offset, end)), None)
            .await
            .map(|(object, _)| object)
    }
    async fn get_class(
        &self,
        key: &str,
        limit: usize,
        data: bool,
        range: Option<(u64, u64)>,
        cached: Option<Arc<StoredObject>>,
    ) -> Result<(Option<StoredObject>, bool), ConnectionError> {
        let _permit = self.request(data).await?;
        let deadline = tokio::time::Instant::now() + self.timeout;
        let chunk_timeout = attempt_timeout(self.timeout);
        let mut request = self.client.get_object().bucket(&self.bucket).key(key);
        if let Some(object) = &cached {
            request = request.if_none_match(&object.etag);
        }
        if let Some((start, end)) = range {
            request = request.range(format!("bytes={start}-{}", end - 1));
        }
        let mut response = match request.send().await {
            Ok(r) => r,
            Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 304) => {
                return cached
                    .map(|object| (Some((*object).clone()), true))
                    .ok_or_else(|| "unexpected S3 304 without cached ciphertext".into());
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_key()) => {
                return Ok((None, false));
            }
            Err(e) => return Err(e.into()),
        };
        if response
            .content_length()
            .is_some_and(|n| n < 0 || n as u64 > limit as u64)
        {
            return Err(Box::new(ReadLimitExceeded));
        }
        if let Some((start, end)) = range {
            let expected = format!("bytes {start}-{}/", end - 1);
            let actual = response
                .content_range()
                .ok_or("S3 range response lacks Content-Range")?;
            let total = actual
                .strip_prefix(&expected)
                .ok_or("S3 returned a different byte range")?
                .parse::<u64>()
                .map_err(|_| "invalid S3 range total")?;
            if total < end {
                return Err("invalid S3 range total".into());
            }
        }
        let etag = response.e_tag().ok_or("S3 response lacks ETag")?.to_owned();
        let mut bytes = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err("S3 GET body stream timed out".into());
            }
            let part = tokio::time::timeout(remaining.min(chunk_timeout), response.body.try_next())
                .await
                .map_err(|_| "S3 GET body stream timed out")??;
            let Some(part) = part else { break };
            if part.len() > limit.saturating_sub(bytes.len()) {
                return Err(Box::new(ReadLimitExceeded));
            }
            bytes.extend_from_slice(&part);
        }
        if range.is_some() && bytes.len() != limit {
            return Err("truncated S3 range".into());
        }
        Ok((Some(StoredObject { bytes, etag }), false))
    }
    /// None means create-only; Some(etag) means replace that exact version.
    /// Exact-byte readback resolves a retry that reached S3 before losing its reply.
    pub async fn put(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected: Option<&str>,
    ) -> Result<PutResult, ConnectionError> {
        self.put_class(key, bytes, expected, false, true).await
    }
    pub async fn put_data(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected: Option<&str>,
    ) -> Result<PutResult, ConnectionError> {
        self.put_class(key, bytes, expected, true, false).await
    }
    async fn put_class(
        &self,
        key: &str,
        bytes: Vec<u8>,
        expected: Option<&str>,
        data: bool,
        cache_metadata: bool,
    ) -> Result<PutResult, ConnectionError> {
        let permit = self.request(data).await?;
        let bytes = bytes::Bytes::from(bytes);
        let mut request = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type("application/octet-stream")
            .body(aws_sdk_s3::primitives::ByteStream::from(bytes.clone()));
        request = match expected {
            Some(etag) => request.if_match(etag),
            None => request.if_none_match("*"),
        };
        let started = std::time::Instant::now();
        // Uploading a pack can legitimately use most of the operation budget on
        // a slow uplink. Preserve the total/connect timeouts, but do not restart
        // the upload halfway through that budget.
        let put_timeouts = self
            .client
            .config()
            .timeout_config()
            .map(TimeoutConfig::to_builder)
            .unwrap_or_else(TimeoutConfig::builder)
            .disable_operation_attempt_timeout()
            .build();
        let root_cas = !data
            && expected.is_some()
            && ["namespace/root", "namespace/gc-root"].iter().any(|&name| {
                key == name || key.strip_suffix(name).is_some_and(|p| p.ends_with('/'))
            });
        let mut overrides = aws_sdk_s3::config::Builder::new().timeout_config(put_timeouts);
        if root_cas {
            // A 412 must describe this attempt, not an automatic replay after a
            // lost success. Namespace receipts resolve unknown outcomes instead.
            overrides = overrides.retry_config(RetryConfig::standard().with_max_attempts(1));
        }
        let result = request.customize().config_override(overrides).send().await;
        drop(permit);
        match result {
            Ok(r) => {
                let etag = r.e_tag().ok_or("S3 PUT response lacks ETag")?.to_owned();
                if cache_metadata {
                    self.metadata_cache
                        .lock()
                        .unwrap()
                        .insert(key, &bytes, &etag);
                }
                Ok(PutResult::Applied(etag))
            }
            Err(e) => {
                let status = e.raw_response().map(|r| r.status().as_u16());
                let conflict = matches!(status, Some(409 | 412));
                if !conflict {
                    log::warn!(
                        "S3 PUT failed: class={}, bytes={}, elapsed={:?}, status={:?}, error={e:?}",
                        if data { "data" } else { "metadata" },
                        bytes.len(),
                        started.elapsed(),
                        status,
                    );
                }
                // A successful immutable create grants first publication.
                // Matching bytes after a lost response cannot distinguish our
                // upload from another writer's. Abandon the attempt instead.
                let immutable_create = !cache_metadata && expected.is_none();
                if !immutable_create && should_readback(status) && !(root_cas && conflict) {
                    match self.get_class(key, bytes.len(), data, None, None).await {
                        Ok((Some(current), _)) if current.bytes.as_slice() == bytes.as_ref() => {
                            log::info!(
                                "S3 PUT confirmed by exact-byte readback after failed response"
                            );
                            return Ok(PutResult::Applied(current.etag));
                        }
                        Ok(_) => {}
                        Err(readback_error) => {
                            log::warn!(
                                "S3 PUT readback failed: class={}, status={:?}, error={readback_error}",
                                if data { "data" } else { "metadata" },
                                status,
                            );
                        }
                    }
                }
                if conflict {
                    Ok(PutResult::Conflict)
                } else {
                    Err(e.into())
                }
            }
        }
    }
}

#[cfg(test)]
impl Connection {
    pub(crate) fn test_client(endpoint: &str) -> Self {
        Self::test_client_attempts(endpoint, 1)
    }
    pub(crate) fn test_client_attempts(endpoint: &str, attempts: u32) -> Self {
        let timeout = Duration::from_secs(10);
        let attempt = attempt_timeout(timeout);
        let config = aws_sdk_s3::config::Builder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "unit test"))
            .endpoint_url(endpoint)
            .force_path_style(true)
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .retry_config(RetryConfig::standard().with_max_attempts(attempts))
            .timeout_config(
                TimeoutConfig::builder()
                    .connect_timeout(attempt.min(Duration::from_secs(5)))
                    .operation_attempt_timeout(attempt)
                    .operation_timeout(timeout)
                    .build(),
            )
            .build();
        Self {
            client: Client::from_conf(config),
            bucket: "test".into(),
            timeout,
            data_requests: Arc::new(Semaphore::new(60)),
            control_requests: Arc::new(Semaphore::new(4)),
            metadata_cache: Arc::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[tokio::test]
    async fn metadata_requests_overlap_while_data_slots_are_saturated() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let conn = prod_connection(endpoint, Duration::from_secs(5))
            .with_request_limit(8)
            .unwrap();
        let mut data = Vec::new();
        for _ in 0..4 {
            data.push(conn.request(true).await.unwrap());
        }
        let gate = Arc::new(tokio::sync::Barrier::new(5));
        let server_gate = gate.clone();
        let server = tokio::spawn(async move {
            let mut handlers = tokio::task::JoinSet::new();
            for _ in 0..4 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let gate = server_gate.clone();
                handlers.spawn(async move {
                    let _ = read_http_request(&mut stream).await;
                    gate.wait().await;
                    stream.write_all(b"HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok").await.unwrap();
                });
            }
            while let Some(result) = handlers.join_next().await {
                result.unwrap();
            }
        });
        let mut readers = tokio::task::JoinSet::new();
        for i in 0..4 {
            let c = conn.clone();
            readers
                .spawn(async move { c.get(&format!("metadata-{i}"), 10).await.unwrap().unwrap() });
        }
        tokio::time::timeout(Duration::from_secs(2), gate.wait())
            .await
            .expect("metadata capacity must remain available and parallel");
        while let Some(result) = readers.join_next().await {
            assert_eq!(result.unwrap().bytes, b"ok");
        }
        server.await.unwrap();
        drop(data);
    }

    #[tokio::test]
    async fn root_cas_does_not_retry_or_read_back_a_definitive_conflict() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (headers, _) = read_http_request(&mut stream).await;
            assert!(headers.starts_with("PUT /test/unit/namespace/root"));
            stream.write_all(b"HTTP/1.1 412 Precondition Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            drop(stream);
            assert!(
                tokio::time::timeout(Duration::from_millis(300), listener.accept())
                    .await
                    .is_err()
            );
        });
        let conn = prod_connection(endpoint, Duration::from_secs(2));
        assert!(matches!(
            conn.put("unit/namespace/root", vec![1], Some("\"old\""))
                .await
                .unwrap(),
            PutResult::Conflict
        ));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn root_cas_disables_sdk_retries_and_reads_back_an_unknown_outcome() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for (method, response) in [
                ("PUT", b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice()),
                ("GET", b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".as_slice()),
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (headers, _) = read_http_request(&mut stream).await;
                assert!(headers.starts_with(&format!("{method} /test/unit/namespace/root")));
                stream.write_all(response).await.unwrap();
            }
        });
        let conn = prod_connection(endpoint, Duration::from_secs(3));
        assert!(
            conn.put("unit/namespace/root", vec![1], Some("\"old\""))
                .await
                .is_err()
        );
        server.await.unwrap();
    }

    fn prod_connection(endpoint: String, timeout: Duration) -> Connection {
        let partition = aws_sdk_s3::config::retry::RetryPartition::custom(endpoint.clone()).build();
        let mut connection = Connection::with_credentials(
            ConnectionConfig {
                bucket: "test".into(),
                region: "us-east-1".into(),
                endpoint_url: Some(endpoint),
                force_path_style: true,
                timeout,
            },
            Credentials::new("test", "test", None, None, "unit test"),
        )
        .unwrap();
        // Each loopback server is an independent workload. Do not let a 429 in
        // one test rate-limit another test's initial request before it is sent.
        connection.client = Client::from_conf(
            connection
                .client
                .config()
                .to_builder()
                .retry_partition(partition)
                .build(),
        );
        connection
    }

    async fn read_http_request(stream: &mut TcpStream) -> (String, Vec<u8>) {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "connection closed before HTTP headers completed");
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let headers = String::from_utf8(buf[..header_end].to_vec()).unwrap();
        let content_len = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .unwrap_or(0);
        let mut body = buf[header_end..].to_vec();
        while body.len() < content_len {
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "connection closed before HTTP body completed");
            body.extend_from_slice(&chunk[..n]);
        }
        body.truncate(content_len);
        (headers, body)
    }

    #[tokio::test]
    async fn metadata_cache_revalidates_updates_deletion_errors_and_read_limits() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let cases = [
                ("PUT", Some("*"), 200, "\"v1\"", ""),
                ("GET", Some("\"v1\""), 304, "\"v1\"", ""),
                // Another client publishes v2: an old cache must accept its body.
                ("GET", Some("\"v1\""), 200, "\"v2\"", "new"),
                ("GET", Some("\"v2\""), 304, "\"v2\"", ""),
                // Data reads bypass the metadata cache, including conditional headers.
                ("GET", None, 200, "\"v2\"", "new"),
                // A smaller caller limit cannot reuse a larger cached value.
                ("GET", None, 200, "\"v2\"", "new"),
                // Access errors must not fall back to cached data.
                (
                    "GET",
                    Some("\"v2\""),
                    403,
                    "",
                    "<Error><Code>AccessDenied</Code></Error>",
                ),
                (
                    "GET",
                    Some("\"v2\""),
                    404,
                    "",
                    "<Error><Code>NoSuchKey</Code></Error>",
                ),
                // A deleted object clears the cache; absence is not cached.
                (
                    "GET",
                    None,
                    404,
                    "",
                    "<Error><Code>NoSuchKey</Code></Error>",
                ),
                ("GET", None, 304, "", ""),
            ];
            for (method, condition, status, etag, body) in cases {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (headers, _) = read_http_request(&mut stream).await;
                assert!(headers.starts_with(&format!("{method} /test/meta")));
                let actual = headers.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("if-none-match")
                        .then(|| value.trim())
                });
                assert_eq!(actual, condition);
                let tag = if etag.is_empty() {
                    String::new()
                } else {
                    format!("ETag: {etag}\r\n")
                };
                let reply = format!(
                    "HTTP/1.1 {status} Test\r\n{tag}Content-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(reply.as_bytes()).await.unwrap();
            }
        });
        let connection = Connection::test_client(&endpoint);
        connection.put("meta", b"old".to_vec(), None).await.unwrap();
        assert_eq!(
            connection.get("meta", 3).await.unwrap().unwrap().bytes,
            b"old"
        );
        assert_eq!(
            connection
                .clone()
                .get("meta", 3)
                .await
                .unwrap()
                .unwrap()
                .bytes,
            b"new"
        );
        assert_eq!(
            connection.get("meta", 3).await.unwrap().unwrap().bytes,
            b"new"
        );
        assert_eq!(
            connection.get_data("meta", 3).await.unwrap().unwrap().bytes,
            b"new"
        );
        assert!(connection.get("meta", 2).await.is_err());
        assert!(connection.get("meta", 3).await.is_err());
        assert!(connection.get("meta", 3).await.unwrap().is_none());
        assert!(connection.get("meta", 3).await.unwrap().is_none());
        assert!(connection.get("meta", 3).await.is_err());
        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn late_not_modified_response_cannot_hide_a_newer_remote_version() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (seen, waiting) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let reply = |tag: &str, body: &str| {
                format!(
                    "HTTP/1.1 200 OK\r\nETag: {tag}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
            };
            let (mut seed, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut seed).await;
            seed.write_all(reply("\"v1\"", "old").as_bytes())
                .await
                .unwrap();
            let (mut slow, _) = listener.accept().await.unwrap();
            let (headers, _) = read_http_request(&mut slow).await;
            assert!(headers.to_lowercase().contains("if-none-match: \"v1\""));
            seen.send(()).unwrap();
            // The slow request validated v1 before another client published v2.
            let (mut fast, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut fast).await;
            fast.write_all(reply("\"v2\"", "new").as_bytes())
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            slow.write_all(
                b"HTTP/1.1 304 Not Modified\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
            // Even if the late response restored v1 to the local cache, the next
            // read still contacts the server and receives v2, rather than a TTL hit.
            let (mut final_read, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut final_read).await;
            final_read
                .write_all(reply("\"v2\"", "new").as_bytes())
                .await
                .unwrap();
        });
        let c = Connection::test_client(&endpoint);
        assert_eq!(c.get("meta", 3).await.unwrap().unwrap().bytes, b"old");
        let first = c.clone();
        let slow = tokio::spawn(async move { first.get("meta", 3).await.unwrap().unwrap() });
        waiting.await.unwrap();
        assert_eq!(c.get("meta", 3).await.unwrap().unwrap().bytes, b"new");
        assert_eq!(slow.await.unwrap().bytes, b"old");
        assert_eq!(c.get("meta", 3).await.unwrap().unwrap().bytes, b"new");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn production_client_omits_unsolicited_put_checksums() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let (headers, body) = read_http_request(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nETag: \"etag-1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            (headers, body)
        });

        let conn = prod_connection(endpoint, Duration::from_secs(5));
        let result = conn.put("key", b"payload".to_vec(), None).await.unwrap();
        assert!(matches!(result, PutResult::Applied(ref e) if e == "\"etag-1\""));

        let (headers, body) = server.await.unwrap();
        let lower = headers.to_ascii_lowercase();
        assert_eq!(body, b"payload");
        assert!(
            !lower.contains("x-amz-checksum-"),
            "unexpected checksum header: {headers}"
        );
        assert!(
            !lower.contains("x-amz-trailer:"),
            "unexpected trailer header: {headers}"
        );
        assert!(
            !lower.contains("trailer"),
            "unexpected streaming trailer encoding: {headers}"
        );
    }

    #[tokio::test]
    async fn slow_put_uses_more_than_half_the_operation_budget_without_retrying() {
        for data in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let payload = vec![73; 8 * 1024 * 1024];
            let expected_len = payload.len();
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                // Delay draining the request body beyond the normal two-second
                // attempt budget, simulating a slow receiver/uplink.
                tokio::time::sleep(Duration::from_millis(2500)).await;
                let (headers, body) = read_http_request(&mut stream).await;
                assert!(headers.starts_with("PUT "));
                assert_eq!(body.len(), expected_len);
                assert!(body.iter().all(|&byte| byte == 73));
                stream
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nETag: \"slow-put\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await
                    .unwrap();
                assert!(
                    tokio::time::timeout(Duration::from_millis(100), listener.accept())
                        .await
                        .is_err(),
                    "slow PUT should not trigger a retry or readback"
                );
            });
            let conn = prod_connection(endpoint, Duration::from_secs(4));
            let started = std::time::Instant::now();
            let result = conn
                .put_class("slow", payload, None, data, !data)
                .await
                .unwrap();
            assert!(matches!(result, PutResult::Applied(ref e) if e == "\"slow-put\""));
            assert!(started.elapsed() > Duration::from_secs(2));
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn stalled_put_still_obeys_the_total_operation_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stalled, _) = listener.accept().await.unwrap();
            let (headers, _) = read_http_request(&mut stalled).await;
            assert!(headers.starts_with("PUT "));
            // Keep the PUT response pending. Immutable creates cannot
            // recover ownership with a second readback request.
            assert!(
                tokio::time::timeout(Duration::from_secs(2), listener.accept())
                    .await
                    .is_err()
            );
        });
        let conn = prod_connection(endpoint, Duration::from_secs(1));
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            conn.put_data("stalled", b"payload".to_vec(), None),
        )
        .await
        .expect("PUT must remain bounded by its total timeout");
        assert!(result.is_err());
        tokio::time::timeout(Duration::from_secs(3), server)
            .await
            .expect("mock PUT server must finish")
            .unwrap();
    }

    #[tokio::test]
    async fn get_body_stream_times_out_when_stalled() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nETag: \"stalled\"\r\nContent-Length: 100\r\n\r\nabc",
                )
                .await
                .unwrap();
            let _ = done_rx.await;
        });

        let conn = prod_connection(endpoint, Duration::from_millis(600));
        let started = std::time::Instant::now();
        let err = conn.get("stalled", 1024).await.err().unwrap();
        assert!(
            err.to_string().contains("timed out"),
            "unexpected error: {err}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "stalled body took too long: {:?}",
            started.elapsed()
        );
        let _ = done_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn hung_first_attempt_times_out_and_retries_successfully() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let (mut first, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut first).await;
            // Hold the first attempt open so operation_attempt_timeout triggers a retry.
            let (mut second, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut second).await;
            second
                .write_all(
                    b"HTTP/1.1 200 OK\r\nETag: \"e2\"\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                )
                .await
                .unwrap();
            let _ = done_rx.await;
            drop(first);
        });

        let conn = prod_connection(endpoint, Duration::from_secs(3));
        let stored = conn.get("retry-me", 1024).await.unwrap().unwrap();
        assert_eq!(stored.bytes, b"ok");
        assert_eq!(stored.etag, "\"e2\"");
        let _ = done_tx.send(());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn deterministic_put_client_errors_skip_readback_while_ambiguous_errors_readback() {
        for status in ["400 Bad Request", "403 Forbidden", "404 Not Found"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let requests = Arc::new(AtomicUsize::new(0));
            let count = requests.clone();
            let server_status = status.to_owned();
            let server = tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = listener.accept().await else {
                        break;
                    };
                    count.fetch_add(1, Ordering::SeqCst);
                    let _ = read_http_request(&mut stream).await;
                    let response = format!(
                        "HTTP/1.1 {server_status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                }
            });

            let conn = prod_connection(endpoint, Duration::from_secs(5));
            assert!(conn.put("denied", b"data".to_vec(), None).await.is_err());
            assert_eq!(
                requests.load(Ordering::SeqCst),
                1,
                "expected no GET readback for {status}"
            );
            server.abort();
        }

        // 412 and 500 remain eligible for exact-byte readback confirmation.
        for status in ["412 Precondition Failed", "500 Internal Server Error"] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let (headers, _) = read_http_request(&mut stream).await;
                    if headers.starts_with("PUT ") {
                        let response = format!(
                            "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        );
                        stream.write_all(response.as_bytes()).await.unwrap();
                    } else if headers.starts_with("GET ") {
                        stream
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nETag: \"confirmed\"\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata",
                            )
                            .await
                            .unwrap();
                        return true;
                    }
                }
            });

            let conn = prod_connection(endpoint, Duration::from_secs(5));
            // An identical payload at the losing address is not a grant.
            if status.starts_with("412") {
                assert!(matches!(
                    conn.put_immutable("revision", b"data".to_vec())
                        .await
                        .unwrap(),
                    PutResult::Conflict
                ));
                assert!(matches!(
                    conn.put_data("pack", b"data".to_vec(), None).await.unwrap(),
                    PutResult::Conflict
                ));
            }
            let res = conn.put("ambiguous", b"data".to_vec(), None).await.unwrap();
            assert!(matches!(res, PutResult::Applied(ref e) if e == "\"confirmed\""));
            assert!(server.await.unwrap());
        }
    }

    #[tokio::test]
    async fn retries_429_throttling_with_adaptive_retry() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for response in [
                "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nx-amz-bucket-region: us-east-1\r\nConnection: close\r\n\r\n",
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _ = read_http_request(&mut stream).await;
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });

        let conn = prod_connection(endpoint, Duration::from_secs(5));
        conn.check_bucket().await.unwrap();
        server.await.unwrap();
    }
    #[tokio::test]
    async fn a_late_304_does_not_replace_a_newer_cached_put() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let c = Connection::test_client(&format!("http://{}", listener.local_addr().unwrap()));
        c.metadata_cache
            .lock()
            .unwrap()
            .insert("meta", b"old", "\"v1\"");
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let (published_tx, published_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut delayed, _) = listener.accept().await.unwrap();
            let (headers, _) = read_http_request(&mut delayed).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("if-none-match: \"v1\"")
            );
            seen_tx.send(()).unwrap();
            let (mut put, _) = listener.accept().await.unwrap();
            let (_, body) = read_http_request(&mut put).await;
            assert_eq!(body, b"new");
            put.write_all(b"HTTP/1.1 200 OK\r\nETag: \"v2\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            published_rx.await.unwrap();
            delayed.write_all(b"HTTP/1.1 304 Not Modified\r\nETag: \"v1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            let (mut fresh, _) = listener.accept().await.unwrap();
            let (headers, _) = read_http_request(&mut fresh).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("if-none-match: \"v2\"")
            );
            fresh.write_all(b"HTTP/1.1 304 Not Modified\r\nETag: \"v2\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        });
        let old = {
            let c = c.clone();
            tokio::spawn(async move { c.get("meta", 3).await.unwrap().unwrap() })
        };
        seen_rx.await.unwrap();
        c.put("meta", b"new".to_vec(), Some("\"v1\""))
            .await
            .unwrap();
        published_tx.send(()).unwrap();
        assert_eq!(
            old.await.unwrap().bytes,
            b"old",
            "the overlapping read may observe v1"
        );
        assert_eq!(c.get("meta", 3).await.unwrap().unwrap().bytes, b"new");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn immutable_metadata_does_not_evict_the_conditional_root_cache() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let c = Connection::test_client(&format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            for _ in 0..131 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let (headers, body) = read_http_request(&mut stream).await;
                assert!(headers.starts_with("PUT "));
                assert_eq!(body.len(), 4);
                stream.write_all(b"HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
            }
            let (mut immutable, _) = listener.accept().await.unwrap();
            let (headers, _) = read_http_request(&mut immutable).await;
            assert!(!headers.to_ascii_lowercase().contains("if-none-match:"));
            immutable.write_all(b"HTTP/1.1 200 OK\r\nETag: \"v1\"\r\nContent-Length: 4\r\nConnection: close\r\n\r\npage").await.unwrap();
            let (mut root, _) = listener.accept().await.unwrap();
            let (headers, _) = read_http_request(&mut root).await;
            assert!(
                headers
                    .to_ascii_lowercase()
                    .contains("if-none-match: \"v1\"")
            );
            root.write_all(b"HTTP/1.1 304 Not Modified\r\nETag: \"v1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
        });
        c.put("root", b"root".to_vec(), None).await.unwrap();
        for i in 0..130 {
            c.put_immutable(&format!("pages/{i}"), b"page".to_vec())
                .await
                .unwrap();
        }
        assert_eq!(
            c.get_immutable("pages/0", 4).await.unwrap().unwrap().bytes,
            b"page"
        );
        assert_eq!(c.get("root", 4).await.unwrap().unwrap().bytes, b"root");
        server.await.unwrap();
    }
}

#[cfg(test)]
mod directory_tests {
    use super::*;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    #[tokio::test]
    async fn delimiter_listing_accepts_prefix_only_pages_and_advances_continuation() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connection =
            Connection::test_client(&format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            for index in 0..2 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                    let count = stream.read(&mut buffer).await.unwrap();
                    assert!(count > 0);
                    request.extend_from_slice(&buffer[..count]);
                }
                let request = String::from_utf8(request).unwrap();
                assert!(request.contains("delimiter=%2F") || request.contains("delimiter=/"));
                if index == 1 {
                    assert!(request.contains("continuation-token=next"));
                }
                let body = if index == 0 {
                    "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>next</NextContinuationToken><CommonPrefixes><Prefix>unit/namespace/</Prefix></CommonPrefixes></ListBucketResult>"
                } else {
                    "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>unit/header</Key><ETag>tag</ETag><Size>1</Size></Contents></ListBucketResult>"
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let first = connection.list_directory("unit/", None).await.unwrap();
        assert!(first.page.objects.is_empty());
        assert_eq!(first.prefixes, ["unit/namespace/"]);
        let second = connection
            .list_directory("unit/", first.page.next.as_deref())
            .await
            .unwrap();
        assert_eq!(second.page.objects[0].key, "unit/header");
        assert!(second.page.next.is_none());
        server.await.unwrap();
    }
}
