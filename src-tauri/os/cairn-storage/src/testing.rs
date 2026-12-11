//! Test backends for storage consumers: [`MemoryBackend`], an in-memory
//! [`BlobBackend`] with fault switches, and [`MockS3`], a stateful S3 server
//! that a real [`S3Backend`] talks to over loopback.
//!
//! Both keep the content-addressing contract the production transport keeps:
//! an upload under a `blobs/sha256/<ab>/<hash>` key whose bytes do not hash to
//! the key is refused with [`StorageError::Integrity`] and nothing is stored.
use crate::backend::{
    blob_hash, BlobBackend, BlobMeta, ByteRange, ByteStream, ContinuationToken, ListEntry,
    ListPage, StorageError, StorageOperation,
};
use crate::s3::{S3Backend, S3Options};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

type GetHook = Box<dyn Fn(&str) + Send + Sync>;

/// An in-memory backend. Every switch is read on each call, so a test can
/// turn a fault on and off between operations.
#[derive(Default)]
pub struct MemoryBackend {
    objects: Mutex<BTreeMap<String, Bytes>>,
    /// Every call fails with [`StorageError::Offline`].
    pub offline: AtomicBool,
    /// Every call fails as a signer refusal.
    pub refuse_signing: AtomicBool,
    /// Every put fails with [`StorageError::AmbiguousOutcome`] (and stores
    /// nothing).
    pub ambiguous_put: AtomicBool,
    /// Every call fails with a 503 [`StorageError::RemoteStatus`].
    pub server_error: AtomicBool,
    /// Puts answer `Ok` but store nothing, as a lost write would look.
    pub drop_puts: AtomicBool,
    /// After this many more puts, every put fails with
    /// [`StorageError::Offline`].
    pub fail_puts_after: Mutex<Option<usize>>,
    /// HEAD and put of these keys fail with [`StorageError::Offline`].
    pub offline_keys: Mutex<std::collections::BTreeSet<String>>,
    /// Every put waits this long before it answers.
    pub put_delay: Mutex<std::time::Duration>,
    /// A HEAD of a present object reports this length instead of its own.
    pub head_length_override: Mutex<Option<u64>>,
    get_hook: Mutex<Option<GetHook>>,
    pub gets: AtomicUsize,
    pub heads: AtomicUsize,
    pub puts: AtomicUsize,
    pub deletes: AtomicUsize,
}

impl MemoryBackend {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.objects.lock().unwrap().get(key).cloned()
    }

    pub fn insert(&self, key: &str, bytes: impl Into<Bytes>) {
        self.objects
            .lock()
            .unwrap()
            .insert(key.to_owned(), bytes.into());
    }

    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }

    /// Run `hook` with the key at the start of every GET, before it answers.
    pub fn on_get(&self, hook: impl Fn(&str) + Send + Sync + 'static) {
        *self.get_hook.lock().unwrap() = Some(Box::new(hook));
    }

    fn fault(&self, operation: StorageOperation) -> Result<(), StorageError> {
        if self.offline.load(Ordering::SeqCst) {
            return Err(StorageError::Offline);
        }
        if self.refuse_signing.load(Ordering::SeqCst) {
            return Err(StorageError::Signing(crate::signing::SignerError::Denied(
                "This consumer cannot use secret slot s3.test.".into(),
            )));
        }
        if self.server_error.load(Ordering::SeqCst) {
            return Err(StorageError::RemoteStatus {
                operation,
                status: 503,
                code: None,
            });
        }
        Ok(())
    }

    fn store(&self, key: &str, bytes: Bytes) -> Result<(), StorageError> {
        if let Some(hash) = blob_hash(key) {
            if format!("{:x}", Sha256::digest(&bytes)) != hash {
                return Err(StorageError::Integrity);
            }
        }
        if !self.drop_puts.load(Ordering::SeqCst) {
            self.insert(key, bytes);
        }
        Ok(())
    }
}

#[async_trait]
impl BlobBackend for MemoryBackend {
    async fn head(&self, key: &str) -> Result<Option<BlobMeta>, StorageError> {
        self.heads.fetch_add(1, Ordering::SeqCst);
        self.fault(StorageOperation::Head)?;
        if self.offline_keys.lock().unwrap().contains(key) {
            return Err(StorageError::Offline);
        }
        let length = self.object(key).map(|bytes| bytes.len() as u64);
        let length =
            length.map(|length| self.head_length_override.lock().unwrap().unwrap_or(length));
        Ok(length.map(|length| BlobMeta {
            length,
            etag: None,
            metadata: BTreeMap::new(),
        }))
    }

    async fn get_bytes(&self, key: &str) -> Result<Option<Bytes>, StorageError> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        if let Some(hook) = self.get_hook.lock().unwrap().as_ref() {
            hook(key);
        }
        self.fault(StorageOperation::Get)?;
        Ok(self.object(key))
    }

    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError> {
        Ok(self.get_bytes(key).await?.map(|bytes| {
            Box::pin(futures_util::stream::once(async move { Ok(bytes) })) as ByteStream
        }))
    }

    async fn get_range(&self, key: &str, range: ByteRange) -> Result<Option<Bytes>, StorageError> {
        let Some(bytes) = self.get_bytes(key).await? else {
            return Ok(None);
        };
        let end = usize::try_from(range.end()).unwrap_or(usize::MAX);
        if end >= bytes.len() {
            return Err(StorageError::Protocol("range length"));
        }
        Ok(Some(bytes.slice(range.start() as usize..=end)))
    }

    async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), StorageError> {
        let len = bytes.len() as u64;
        self.put_stream(
            key,
            Box::pin(futures_util::stream::once(async move { Ok(bytes) })),
            Some(len),
        )
        .await
    }

    async fn put_stream(
        &self,
        key: &str,
        mut stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        self.fault(StorageOperation::Put)?;
        if self.offline_keys.lock().unwrap().contains(key) {
            return Err(StorageError::Offline);
        }
        let delay = *self.put_delay.lock().unwrap();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        {
            let mut remaining = self.fail_puts_after.lock().unwrap();
            match *remaining {
                Some(0) => return Err(StorageError::Offline),
                Some(n) => *remaining = Some(n - 1),
                None => {}
            }
        }
        let mut body = BytesMut::new();
        while let Some(chunk) = stream.next().await {
            body.extend_from_slice(&chunk.map_err(|_| StorageError::InputStream)?);
        }
        if length.is_some_and(|length| length != body.len() as u64) {
            return Err(StorageError::InvalidInput("declared length"));
        }
        if self.ambiguous_put.load(Ordering::SeqCst) {
            return Err(StorageError::AmbiguousOutcome);
        }
        self.store(key, body.freeze())
    }

    async fn delete(&self, key: &str) -> Result<(), StorageError> {
        self.deletes.fetch_add(1, Ordering::SeqCst);
        self.fault(StorageOperation::Delete)?;
        self.objects.lock().unwrap().remove(key);
        Ok(())
    }

    async fn list_prefix(
        &self,
        prefix: &str,
        token: Option<&ContinuationToken>,
        max_keys: u32,
    ) -> Result<ListPage, StorageError> {
        self.fault(StorageOperation::Get)?;
        let objects = self.objects.lock().unwrap();
        let after = token.map(|token| token.as_str().to_owned());
        let mut matching = objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .filter(|(key, _)| {
                after
                    .as_ref()
                    .is_none_or(|after| key.as_str() > after.as_str())
            });
        let entries: Vec<ListEntry> = matching
            .by_ref()
            .take(max_keys as usize)
            .map(|(key, bytes)| ListEntry {
                key: key.clone(),
                meta: BlobMeta {
                    length: bytes.len() as u64,
                    etag: None,
                    metadata: BTreeMap::new(),
                },
            })
            .collect();
        let next_token = match (matching.next(), entries.last()) {
            (Some(_), Some(last)) => Some(ContinuationToken::new(last.key.clone())?),
            _ => None,
        };
        Ok(ListPage {
            entries,
            next_token,
        })
    }
}

/// A stateful S3 server on loopback: single and multipart PUT, GET, HEAD,
/// DELETE and a one-page `ListObjectsV2`, path-style under bucket `bucket`.
/// Every request's `x-amz-content-sha256` must match its body. The server stops
/// when the handle drops.
pub struct MockS3 {
    state: Arc<MockState>,
    endpoint: url::Url,
    server: tokio::task::JoinHandle<()>,
}

#[derive(Default)]
struct MockState {
    objects: Mutex<BTreeMap<String, Bytes>>,
    uploads: Mutex<BTreeMap<String, BTreeMap<u32, Bytes>>>,
    next_upload: AtomicUsize,
    requests: Mutex<Vec<(String, String)>>,
}

impl Drop for MockS3 {
    fn drop(&mut self) {
        self.server.abort();
    }
}

const MOCK_BUCKET: &str = "bucket";

impl MockS3 {
    pub async fn start() -> Self {
        let state = Arc::new(MockState::default());
        let app = axum::Router::new()
            .fallback(mock_handle)
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint =
            url::Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            state,
            endpoint,
            server,
        }
    }

    /// A path-style backend for this server, signed with static test keys.
    pub fn backend(&self, options: S3Options) -> S3Backend {
        let signer = Arc::new(crate::signing::StaticCredentialsSigner::new(
            "test-access",
            "test-secret",
            None,
        ));
        S3Backend::new(
            self.endpoint.clone(),
            MOCK_BUCKET.into(),
            "region".into(),
            true,
            signer,
            options,
        )
        .unwrap()
    }

    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.state.objects.lock().unwrap().get(key).cloned()
    }

    /// Every request seen, as `(method, path?query)`.
    pub fn requests(&self) -> Vec<(String, String)> {
        self.state.requests.lock().unwrap().clone()
    }

    /// Multipart uploads created and neither completed nor aborted.
    pub fn open_uploads(&self) -> usize {
        self.state.uploads.lock().unwrap().len()
    }
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(byte) = u8::from_str_radix(&text[i + 1..i + 3], 16) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn reply(
    status: u16,
    headers: &[(&str, String)],
    body: impl Into<axum::body::Body>,
) -> axum::response::Response {
    let mut response = axum::response::Response::builder().status(status);
    for (name, value) in headers {
        response = response.header(*name, value);
    }
    response.body(body.into()).unwrap()
}

fn no_such_key() -> axum::response::Response {
    reply(404, &[], "<Error><Code>NoSuchKey</Code></Error>")
}

async fn mock_handle(
    axum::extract::State(state): axum::extract::State<Arc<MockState>>,
    request: axum::extract::Request,
) -> axum::response::Response {
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    assert_eq!(
        parts.headers["x-amz-content-sha256"],
        format!("{:x}", Sha256::digest(&body)),
        "the signed payload hash must match the body"
    );
    let path = parts.uri.path().to_owned();
    let query: BTreeMap<String, String> = parts
        .uri
        .query()
        .unwrap_or("")
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(name), percent_decode(value))
        })
        .collect();
    state.requests.lock().unwrap().push((
        parts.method.to_string(),
        parts
            .uri
            .path_and_query()
            .map(|pq| pq.to_string())
            .unwrap_or_default(),
    ));
    let Some(rest) = path.strip_prefix(&format!("/{MOCK_BUCKET}/")) else {
        return reply(404, &[], "<Error><Code>NoSuchBucket</Code></Error>");
    };
    let key = percent_decode(rest);
    let method = parts.method.as_str();
    if key.is_empty() {
        return match method {
            "HEAD" => reply(200, &[], ""),
            "GET" => list(&state, &query),
            _ => reply(400, &[], "<Error><Code>InvalidRequest</Code></Error>"),
        };
    }
    match (method, query.get("uploadId")) {
        ("POST", None) if query.contains_key("uploads") => {
            let id = format!(
                "upload-{}",
                state.next_upload.fetch_add(1, Ordering::SeqCst)
            );
            state
                .uploads
                .lock()
                .unwrap()
                .insert(id.clone(), BTreeMap::new());
            reply(
                200,
                &[],
                format!("<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"),
            )
        }
        ("PUT", Some(id)) => {
            let number: u32 = query["partNumber"].parse().unwrap();
            let mut uploads = state.uploads.lock().unwrap();
            let Some(parts) = uploads.get_mut(id) else {
                return reply(404, &[], "<Error><Code>NoSuchUpload</Code></Error>");
            };
            let etag = format!("\"{:x}\"", Sha256::digest(&body));
            parts.insert(number, body);
            reply(200, &[("etag", etag)], "")
        }
        ("POST", Some(id)) => {
            let Some(parts) = state.uploads.lock().unwrap().remove(id) else {
                return reply(404, &[], "<Error><Code>NoSuchUpload</Code></Error>");
            };
            let mut object = BytesMut::new();
            for part in parts.values() {
                object.extend_from_slice(part);
            }
            state.objects.lock().unwrap().insert(key, object.freeze());
            reply(
                200,
                &[],
                "<CompleteMultipartUploadResult><ETag>\"mock\"</ETag></CompleteMultipartUploadResult>",
            )
        }
        ("DELETE", Some(id)) => {
            state.uploads.lock().unwrap().remove(id);
            reply(204, &[], "")
        }
        ("PUT", None) => {
            state.objects.lock().unwrap().insert(key, body);
            reply(200, &[("etag", "\"mock\"".into())], "")
        }
        ("GET", None) => match state.objects.lock().unwrap().get(&key) {
            Some(bytes) => reply(
                200,
                &[("content-length", bytes.len().to_string())],
                bytes.clone(),
            ),
            None => no_such_key(),
        },
        ("HEAD", None) => match state.objects.lock().unwrap().get(&key) {
            Some(bytes) => reply(
                200,
                &[
                    ("content-length", bytes.len().to_string()),
                    ("etag", "\"mock\"".into()),
                ],
                "",
            ),
            None => reply(404, &[], ""),
        },
        ("DELETE", None) => {
            state.objects.lock().unwrap().remove(&key);
            reply(204, &[], "")
        }
        _ => reply(400, &[], "<Error><Code>InvalidRequest</Code></Error>"),
    }
}

fn list(state: &MockState, query: &BTreeMap<String, String>) -> axum::response::Response {
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let max: usize = query
        .get("max-keys")
        .and_then(|value| value.parse().ok())
        .unwrap_or(1000);
    let after = query.get("continuation-token").cloned();
    let objects = state.objects.lock().unwrap();
    let matching: Vec<_> = objects
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .filter(|(key, _)| {
            after
                .as_ref()
                .is_none_or(|after| key.as_str() > after.as_str())
        })
        .collect();
    let truncated = matching.len() > max;
    let mut body = String::from("<ListBucketResult>");
    body.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
    let page = &matching[..matching.len().min(max)];
    if truncated {
        if let Some((last, _)) = page.last() {
            body.push_str(&format!(
                "<NextContinuationToken>{last}</NextContinuationToken>"
            ));
        }
    }
    for (key, bytes) in page {
        body.push_str(&format!(
            "<Contents><Key>{key}</Key><Size>{}</Size></Contents>",
            bytes.len()
        ));
    }
    body.push_str("</ListBucketResult>");
    reply(200, &[], body)
}
