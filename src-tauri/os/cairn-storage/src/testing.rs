//! Test backends for storage consumers: [`MemoryBackend`], an in-memory
//! [`BlobBackend`] with fault switches, and [`MockS3`], a stateful S3 server
//! that a real [`S3Backend`] talks to over loopback.
//!
//! [`MemoryBackend`] keeps the content-addressing contract the production
//! transport keeps: an upload under a `blobs/sha256/<ab>/<hash>` key whose
//! bytes do not hash to the key is refused with [`StorageError::Integrity`]
//! and nothing is stored.
//!
//! [`MockS3`] speaks the subset [`S3Backend`] uses, path-style: HEAD and GET
//! of an object (with ranges), PUT, CopyObject, multipart create, part, part
//! copy (with source ranges), complete and abort, DELETE, ListObjectsV2 with continuation tokens and `LastModified`,
//! and HEAD of the bucket. Every request's SigV4 signature is recomputed from
//! what arrived on the wire with the static test credentials, so drift between
//! the signer and the request it signed fails the request. It records each
//! request both as sent ([`MockS3::requests`]) and by operation and key
//! ([`MockS3::operations`]), and takes faults: fail the Nth part upload, fail
//! multipart completion, fail a PUT or GET whose key contains a substring,
//! answer a CopyObject 200 with an `<Error>` body, or corrupt a stored object.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use axum::Router;
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};

use crate::backend::{
    blob_hash, BlobBackend, BlobMeta, ByteRange, ByteStream, ContinuationToken, ListEntry,
    ListPage, StorageError, StorageOperation,
};
use crate::s3::{S3Backend, S3Options};
use crate::signing::StaticCredentialsSigner;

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
    pub copies: AtomicUsize,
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

    /// Verifies a content key at EOF, as S3's stream does. `get_bytes`
    /// returns what is stored unverified, so a test can plant corruption for
    /// its caller's own check.
    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError> {
        Ok(self.get_bytes(key).await?.map(|bytes| {
            let stream: ByteStream = Box::pin(futures_util::stream::once(async move { Ok(bytes) }));
            match blob_hash(key) {
                Some(hash) => crate::backend::verified_stream(stream, hash.to_owned()),
                None => stream,
            }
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

    /// Copies through the put path's store, so a content-key destination
    /// whose bytes do not hash to it is refused.
    async fn copy(&self, src_key: &str, dst_key: &str) -> Result<(), StorageError> {
        self.copies.fetch_add(1, Ordering::SeqCst);
        self.fault(StorageOperation::Put)?;
        let Some(bytes) = self.object(src_key) else {
            return Err(StorageError::not_found(StorageOperation::Head));
        };
        self.store(dst_key, bytes)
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
                last_modified: None,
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

pub const BUCKET: &str = "bucket";
pub const REGION: &str = "region";
const ACCESS_KEY: &str = "test-access";
const SECRET_KEY: &str = "test-secret";
/// The largest request body the server accepts.
const MAX_BODY: usize = 256 * 1024 * 1024;

/// What a request did.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Op {
    HeadBucket,
    Head,
    Get,
    Put,
    Copy,
    CreateMultipart,
    UploadPart,
    UploadPartCopy,
    CompleteMultipart,
    AbortMultipart,
    Delete,
    List,
}

#[derive(Debug, Clone)]
pub struct Stored {
    pub bytes: Bytes,
    pub last_modified: DateTime<Utc>,
}

#[derive(Debug, Default)]
pub struct Faults {
    /// Fail the Nth part upload (1-based, counted across all uploads).
    pub fail_upload_part: Option<usize>,
    pub fail_complete: bool,
    /// Fail any single PUT or multipart create whose key contains this.
    pub fail_put_containing: Option<String>,
    /// Fail any GET whose key contains this.
    pub fail_get_containing: Option<String>,
    /// Answer every CopyObject 200 with an `<Error>` body, copying nothing,
    /// as S3 can when a copy fails after its response has started.
    pub copy_error_body: bool,
}

#[derive(Default)]
struct Inner {
    objects: BTreeMap<String, Stored>,
    uploads: BTreeMap<String, (String, BTreeMap<u32, Bytes>)>,
    next_upload: u64,
    requests: Vec<(Op, String)>,
    /// Every request as sent: `(method, path?query)`.
    raw: Vec<(String, String)>,
    parts_seen: usize,
    faults: Faults,
    /// The secret key signatures verify against; the static test key when
    /// empty.
    secret_key: String,
}

/// The server, and a handle on its state. Dropping it stops the server.
pub struct MockS3 {
    inner: Arc<Mutex<Inner>>,
    endpoint: url::Url,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for MockS3 {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl MockS3 {
    pub async fn start() -> Self {
        let inner = Arc::new(Mutex::new(Inner::default()));
        let app = Router::new().fallback(handle).with_state(inner.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint =
            url::Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            inner,
            endpoint,
            server,
        }
    }

    /// Options with the multipart and copy thresholds and the part size at
    /// 5 MiB, so a few megabytes exercise multipart upload and copy, and no
    /// retry delay.
    pub fn small_part_options() -> S3Options {
        S3Options {
            multipart_threshold: 5 * 1024 * 1024,
            part_size: 5 * 1024 * 1024,
            copy_threshold: 5 * 1024 * 1024,
            retry_base: Duration::ZERO,
            ..S3Options::default()
        }
    }

    /// A mock whose requests verify against `secret_key`, for a caller that
    /// signs with its own credentials.
    pub async fn start_with_secret(secret_key: &str) -> Self {
        let mock = Self::start().await;
        mock.inner.lock().unwrap().secret_key = secret_key.to_string();
        mock
    }

    /// Where the mock listens (path-style, bucket [`BUCKET`], region
    /// [`REGION`]), for a caller that brings its own signer.
    pub fn endpoint(&self) -> &url::Url {
        &self.endpoint
    }

    /// A backend signed with the static test credentials.
    pub fn backend(&self, options: S3Options) -> S3Backend {
        S3Backend::new(
            self.endpoint.clone(),
            BUCKET.into(),
            REGION.into(),
            true,
            Arc::new(StaticCredentialsSigner::new(ACCESS_KEY, SECRET_KEY, None)),
            options,
        )
        .unwrap()
    }

    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.inner
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|stored| stored.bytes.clone())
    }

    /// Every stored key, sorted.
    pub fn keys(&self) -> Vec<String> {
        self.inner.lock().unwrap().objects.keys().cloned().collect()
    }

    pub fn insert(&self, key: &str, bytes: impl Into<Bytes>, last_modified: DateTime<Utc>) {
        self.inner.lock().unwrap().objects.insert(
            key.into(),
            Stored {
                bytes: bytes.into(),
                last_modified,
            },
        );
    }

    /// Set every stored object's modification time, so a test can age them
    /// past a grace period.
    pub fn age_all(&self, last_modified: DateTime<Utc>) {
        for stored in self.inner.lock().unwrap().objects.values_mut() {
            stored.last_modified = last_modified;
        }
    }

    /// Flip one byte of a stored object.
    pub fn corrupt(&self, key: &str) {
        let mut inner = self.inner.lock().unwrap();
        let stored = inner.objects.get_mut(key).expect("object to corrupt");
        let mut bytes = stored.bytes.to_vec();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xff;
        stored.bytes = bytes.into();
    }

    pub fn set_faults(&self, faults: Faults) {
        let mut inner = self.inner.lock().unwrap();
        inner.faults = faults;
        inner.parts_seen = 0;
    }

    /// Every request so far, by operation and key (a listing's key is its
    /// prefix).
    pub fn operations(&self) -> Vec<(Op, String)> {
        self.inner.lock().unwrap().requests.clone()
    }

    /// Every request so far, as sent: `(method, path?query)`.
    pub fn requests(&self) -> Vec<(String, String)> {
        self.inner.lock().unwrap().raw.clone()
    }

    pub fn clear_requests(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.requests.clear();
        inner.raw.clear();
    }

    /// Requests of `op` on keys starting with `prefix`.
    pub fn count(&self, op: Op, prefix: &str) -> usize {
        self.inner
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(seen, key)| *seen == op && key.starts_with(prefix))
            .count()
    }

    /// Keys written by a single PUT, a CopyObject or a completed multipart
    /// upload, in order.
    pub fn written_keys(&self) -> Vec<String> {
        self.inner
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|(op, _)| matches!(op, Op::Put | Op::Copy | Op::CompleteMultipart))
            .map(|(_, key)| key.clone())
            .collect()
    }

    pub fn open_uploads(&self) -> usize {
        self.inner.lock().unwrap().uploads.len()
    }
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Ok(byte) = u8::from_str_radix(&raw[index + 1..index + 3], 16) {
                out.push(byte);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn respond(status: StatusCode, headers: &[(&str, String)], body: impl Into<Body>) -> Response {
    let mut response = Response::builder().status(status);
    for (name, value) in headers {
        response = response.header(*name, value);
    }
    response.body(body.into()).unwrap()
}

fn error(status: StatusCode, code: &str) -> Response {
    respond(
        status,
        &[],
        format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>"),
    )
}

fn etag(bytes: &[u8]) -> String {
    format!("\"{:x}\"", Sha256::digest(bytes))
}

/// The bytes a copy request names: its source object, sliced to its
/// `x-amz-copy-source-range` when it has one.
fn copy_source(inner: &Inner, headers: &HeaderMap) -> Result<Bytes, Box<Response>> {
    let source = headers["x-amz-copy-source"].to_str().unwrap();
    let key = percent_decode(
        source
            .strip_prefix(&format!("/{BUCKET}/"))
            .expect("copy source in the test bucket"),
    );
    let Some(stored) = inner.objects.get(&key) else {
        return Err(Box::new(error(StatusCode::NOT_FOUND, "NoSuchKey")));
    };
    let Some(range) = headers.get("x-amz-copy-source-range") else {
        return Ok(stored.bytes.clone());
    };
    let range = range.to_str().unwrap().strip_prefix("bytes=").unwrap();
    let (start, end) = range.split_once('-').unwrap();
    let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
    if start > end || end >= stored.bytes.len() {
        return Err(Box::new(error(
            StatusCode::RANGE_NOT_SATISFIABLE,
            "InvalidRange",
        )));
    }
    Ok(stored.bytes.slice(start..=end))
}

async fn handle(State(state): State<Arc<Mutex<Inner>>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let body = to_bytes(body, MAX_BODY).await.unwrap();
    let target = parts.uri.to_string();
    let secret = match state.lock().unwrap().secret_key.as_str() {
        "" => SECRET_KEY.to_string(),
        key => key.to_string(),
    };
    verify_signature(&parts.method, &target, &parts.headers, &body, &secret);
    let (path, query) = target.split_once('?').unwrap_or((&target, ""));
    let query: BTreeMap<String, String> = query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(name), percent_decode(value))
        })
        .collect();
    let bucket_root = format!("/{BUCKET}/");
    let key = if path == format!("/{BUCKET}") {
        String::new()
    } else {
        percent_decode(
            path.strip_prefix(&bucket_root)
                .expect("path-style request for the test bucket"),
        )
    };
    let mut inner = state.lock().unwrap();
    let method = parts.method.clone();
    let copy = parts.headers.contains_key("x-amz-copy-source");
    let op = match (&method, key.is_empty()) {
        (&Method::HEAD, true) => Op::HeadBucket,
        (&Method::GET, true) => Op::List,
        (&Method::HEAD, false) => Op::Head,
        (&Method::GET, false) => Op::Get,
        (&Method::POST, _) if query.contains_key("uploads") => Op::CreateMultipart,
        (&Method::POST, _) => Op::CompleteMultipart,
        (&Method::PUT, _) if query.contains_key("partNumber") && copy => Op::UploadPartCopy,
        (&Method::PUT, _) if query.contains_key("partNumber") => Op::UploadPart,
        (&Method::PUT, _) if copy => Op::Copy,
        (&Method::PUT, _) => Op::Put,
        (&Method::DELETE, _) if query.contains_key("uploadId") => Op::AbortMultipart,
        (&Method::DELETE, _) => Op::Delete,
        _ => return error(StatusCode::METHOD_NOT_ALLOWED, "MethodNotAllowed"),
    };
    let logged_key = if op == Op::List {
        query.get("prefix").cloned().unwrap_or_default()
    } else {
        key.clone()
    };
    inner.requests.push((op, logged_key));
    inner.raw.push((method.to_string(), target.clone()));
    let now = Utc::now();
    match op {
        Op::HeadBucket => respond(StatusCode::OK, &[], Body::empty()),
        Op::Head => match inner.objects.get(&key) {
            Some(stored) => respond(
                StatusCode::OK,
                &[
                    ("content-length", stored.bytes.len().to_string()),
                    ("etag", etag(&stored.bytes)),
                ],
                Body::empty(),
            ),
            None => respond(StatusCode::NOT_FOUND, &[], Body::empty()),
        },
        Op::Get => {
            if inner
                .faults
                .fail_get_containing
                .as_deref()
                .is_some_and(|needle| key.contains(needle))
            {
                return error(StatusCode::BAD_REQUEST, "InvalidRequest");
            }
            let Some(stored) = inner.objects.get(&key) else {
                return error(StatusCode::NOT_FOUND, "NoSuchKey");
            };
            if let Some(range) = parts.headers.get("range") {
                let range = range.to_str().unwrap().strip_prefix("bytes=").unwrap();
                let (start, end) = range.split_once('-').unwrap();
                let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
                let slice = stored.bytes.slice(start..=end.min(stored.bytes.len() - 1));
                return respond(
                    StatusCode::PARTIAL_CONTENT,
                    &[
                        ("content-length", slice.len().to_string()),
                        (
                            "content-range",
                            format!("bytes {start}-{end}/{}", stored.bytes.len()),
                        ),
                    ],
                    slice,
                );
            }
            respond(
                StatusCode::OK,
                &[("content-length", stored.bytes.len().to_string())],
                stored.bytes.clone(),
            )
        }
        Op::Put => {
            if inner
                .faults
                .fail_put_containing
                .as_deref()
                .is_some_and(|needle| key.contains(needle))
            {
                return error(StatusCode::BAD_REQUEST, "InvalidRequest");
            }
            let tag = etag(&body);
            inner.objects.insert(
                key,
                Stored {
                    bytes: body,
                    last_modified: now,
                },
            );
            respond(StatusCode::OK, &[("etag", tag)], Body::empty())
        }
        Op::Copy => {
            if inner.faults.copy_error_body {
                return error(StatusCode::OK, "InternalError");
            }
            let bytes = match copy_source(&inner, &parts.headers) {
                Ok(bytes) => bytes,
                Err(response) => return *response,
            };
            let tag = etag(&bytes);
            inner.objects.insert(
                key,
                Stored {
                    bytes,
                    last_modified: now,
                },
            );
            respond(
                StatusCode::OK,
                &[],
                format!(
                    "<CopyObjectResult><LastModified>{}</LastModified><ETag>{}</ETag></CopyObjectResult>",
                    now.to_rfc3339(),
                    xml_escape(&tag)
                ),
            )
        }
        Op::UploadPartCopy => {
            let bytes = match copy_source(&inner, &parts.headers) {
                Ok(bytes) => bytes,
                Err(response) => return *response,
            };
            let number: u32 = query["partNumber"].parse().unwrap();
            let tag = etag(&bytes);
            match inner.uploads.get_mut(&query["uploadId"]) {
                Some((_, parts)) => {
                    parts.insert(number, bytes);
                    respond(
                        StatusCode::OK,
                        &[],
                        format!(
                            "<CopyPartResult><LastModified>{}</LastModified><ETag>{}</ETag></CopyPartResult>",
                            now.to_rfc3339(),
                            xml_escape(&tag)
                        ),
                    )
                }
                None => error(StatusCode::NOT_FOUND, "NoSuchUpload"),
            }
        }
        Op::CreateMultipart => {
            if inner
                .faults
                .fail_put_containing
                .as_deref()
                .is_some_and(|needle| key.contains(needle))
            {
                return error(StatusCode::BAD_REQUEST, "InvalidRequest");
            }
            inner.next_upload += 1;
            let id = format!("upload-{}", inner.next_upload);
            inner.uploads.insert(id.clone(), (key, BTreeMap::new()));
            respond(
                StatusCode::OK,
                &[],
                format!(
                    "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
                ),
            )
        }
        Op::UploadPart => {
            inner.parts_seen += 1;
            if inner.faults.fail_upload_part == Some(inner.parts_seen) {
                return error(StatusCode::BAD_REQUEST, "InvalidRequest");
            }
            let number: u32 = query["partNumber"].parse().unwrap();
            let tag = etag(&body);
            match inner.uploads.get_mut(&query["uploadId"]) {
                Some((_, parts)) => {
                    parts.insert(number, body);
                    respond(StatusCode::OK, &[("etag", tag)], Body::empty())
                }
                None => error(StatusCode::NOT_FOUND, "NoSuchUpload"),
            }
        }
        Op::CompleteMultipart => {
            if inner.faults.fail_complete {
                return error(StatusCode::BAD_REQUEST, "InvalidRequest");
            }
            let Some((upload_key, parts)) = inner.uploads.remove(&query["uploadId"]) else {
                return error(StatusCode::NOT_FOUND, "NoSuchUpload");
            };
            let listed = String::from_utf8_lossy(&body);
            let mut assembled = Vec::new();
            for piece in listed.split("<PartNumber>").skip(1) {
                let number: u32 = piece.split('<').next().unwrap().parse().unwrap();
                assembled.extend_from_slice(&parts[&number]);
            }
            let bytes = Bytes::from(assembled);
            let tag = etag(&bytes);
            inner.objects.insert(
                upload_key,
                Stored {
                    bytes,
                    last_modified: now,
                },
            );
            respond(
                StatusCode::OK,
                &[],
                format!(
                    "<CompleteMultipartUploadResult><ETag>{}</ETag></CompleteMultipartUploadResult>",
                    xml_escape(&tag)
                ),
            )
        }
        Op::AbortMultipart => {
            inner.uploads.remove(&query["uploadId"]);
            respond(StatusCode::NO_CONTENT, &[], Body::empty())
        }
        Op::Delete => {
            inner.objects.remove(&key);
            respond(StatusCode::NO_CONTENT, &[], Body::empty())
        }
        Op::List => {
            let prefix = query.get("prefix").cloned().unwrap_or_default();
            let max: usize = query
                .get("max-keys")
                .and_then(|max| max.parse().ok())
                .unwrap_or(1000);
            let after = query.get("continuation-token").cloned();
            let matching: Vec<(&String, &Stored)> = inner
                .objects
                .iter()
                .filter(|(key, _)| key.starts_with(&prefix))
                .filter(|(key, _)| after.as_ref().is_none_or(|after| *key > after))
                .collect();
            let truncated = matching.len() > max;
            let page = &matching[..matching.len().min(max)];
            let mut xml = String::from("<ListBucketResult>");
            xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
            if truncated {
                let last = page.last().unwrap().0;
                xml.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    xml_escape(last)
                ));
            }
            for (key, stored) in page {
                xml.push_str(&format!(
                    "<Contents><Key>{}</Key><Size>{}</Size><LastModified>{}</LastModified></Contents>",
                    xml_escape(key),
                    stored.bytes.len(),
                    stored.last_modified.to_rfc3339()
                ));
            }
            xml.push_str("</ListBucketResult>");
            respond(StatusCode::OK, &[], xml)
        }
    }
}

/// Recompute the SigV4 signature from the request as received, with
/// `secret_key`, and panic on a mismatch.
fn verify_signature(
    method: &Method,
    target: &str,
    headers: &HeaderMap,
    body: &[u8],
    secret_key: &str,
) {
    use hmac::{Hmac, Mac};
    fn hmac(key: &[u8], value: &[u8]) -> Vec<u8> {
        let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
        mac.update(value);
        mac.finalize().into_bytes().to_vec()
    }
    let auth = headers["authorization"].to_str().unwrap();
    let names = auth
        .split("SignedHeaders=")
        .nth(1)
        .unwrap()
        .split(',')
        .next()
        .unwrap();
    let expected = auth.split("Signature=").nth(1).unwrap();
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut pairs = query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|pair| {
            if pair.contains('=') {
                pair.to_string()
            } else {
                format!("{pair}=")
            }
        })
        .collect::<Vec<_>>();
    pairs.sort();
    let canonical_headers = names
        .split(';')
        .map(|name| {
            let values = headers
                .get_all(name)
                .iter()
                .map(|v| {
                    v.to_str()
                        .unwrap()
                        .split_whitespace()
                        .collect::<Vec<_>>()
                        .join(" ")
                })
                .collect::<Vec<_>>()
                .join(",");
            format!("{name}:{values}\n")
        })
        .collect::<String>();
    let canonical = format!(
        "{method}\n{path}\n{}\n{canonical_headers}\n{names}\n{:x}",
        pairs.join("&"),
        Sha256::digest(body)
    );
    let date = headers["x-amz-date"].to_str().unwrap();
    let scope = format!("{}/{REGION}/s3/aws4_request", &date[..8]);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{:x}",
        Sha256::digest(canonical.as_bytes())
    );
    let key = hmac(
        format!("AWS4{secret_key}").as_bytes(),
        &date.as_bytes()[..8],
    );
    let key = hmac(&key, REGION.as_bytes());
    let key = hmac(&key, b"s3");
    let key = hmac(&key, b"aws4_request");
    let actual = hmac(&key, to_sign.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    assert_eq!(
        expected, actual,
        "SigV4 signature mismatch for {method} {target}"
    );
}

/// The current time, for tests that build snapshot ids around `now`.
pub fn now() -> DateTime<Utc> {
    DateTime::<Utc>::from(SystemTime::now())
}
