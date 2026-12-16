//! Redirect-free S3 transport. Uploads bound retained data to threshold + one input
//! chunk + two part buffers (the read buffer and replayable request buffer).
//! Callers must bound their own stream chunk size. Byte APIs retain their whole
//! input/output, and a FileContentStore caller can additionally retain its staging
//! copy. ETag bookkeeping is bounded to 10,000 entries. Concurrent
//! uploads are gated. Configure bucket lifecycle cleanup for orphaned multipart
//! uploads: a lost create response cannot provide an ID for client cleanup.
mod multipart;
mod xml;
use crate::backend::*;
use crate::signing::{S3RequestSigner, SignableS3Request};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use reqwest::{header::HeaderMap, Method, Response, StatusCode, Url};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::sync::Semaphore;

#[derive(Clone)]
pub struct S3Options {
    pub multipart_threshold: usize,
    pub part_size: usize,
    /// The largest object a copy moves with one CopyObject (at most S3's
    /// 5 GiB limit); a larger one copies as UploadPartCopy parts.
    pub copy_threshold: u64,
    /// Uploads and copies in flight at once.
    pub concurrent_uploads: usize,
    pub max_attempts: u32,
    pub retry_base: Duration,
    /// Total deadline for control exchanges (not bulk object transfers).
    pub request_timeout: Duration,
    /// Maximum time without upload or download progress.
    pub idle_timeout: Duration,
    pub max_response_bytes: usize,
    pub clock: fn() -> SystemTime,
}
impl Default for S3Options {
    fn default() -> Self {
        Self {
            multipart_threshold: 64 * 1024 * 1024,
            part_size: 8 * 1024 * 1024,
            copy_threshold: 5 * 1024 * 1024 * 1024,
            concurrent_uploads: 2,
            max_attempts: 4,
            retry_base: Duration::from_millis(100),
            request_timeout: Duration::from_secs(120),
            idle_timeout: Duration::from_secs(120),
            max_response_bytes: 16 * 1024 * 1024,
            clock: SystemTime::now,
        }
    }
}
#[derive(Clone)]
struct ControlDeadline(tokio::time::Instant);

#[derive(Clone)]
pub struct S3Backend {
    client: reqwest::Client,
    endpoint: Url,
    bucket: String,
    region: String,
    path_style: bool,
    signer: Arc<dyn S3RequestSigner>,
    options: S3Options,
    uploads: Arc<Semaphore>,
}
impl S3Backend {
    pub fn new(
        endpoint: Url,
        bucket: String,
        region: String,
        path_style: bool,
        signer: Arc<dyn S3RequestSigner>,
        options: S3Options,
    ) -> Result<Self, StorageError> {
        if !matches!(endpoint.scheme(), "http" | "https")
            || endpoint.host_str().is_none()
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || endpoint.path() != "/"
            || bucket.is_empty()
            || matches!(bucket.as_str(), "." | "..")
            || region.is_empty()
            || bucket
                .bytes()
                .any(|b| !b.is_ascii_alphanumeric() && b != b'-' && b != b'.')
            || region
                .bytes()
                .any(|b| !b.is_ascii_alphanumeric() && !matches!(b, b'.' | b'_' | b'-'))
            || options.part_size < 5 * 1024 * 1024
            || options.part_size > 5usize * 1024 * 1024 * 1024
            || options.multipart_threshold == 0
            || options.multipart_threshold as u64 > 5 * 1024 * 1024 * 1024
            || options.copy_threshold == 0
            || options.copy_threshold > 5 * 1024 * 1024 * 1024
            || options.concurrent_uploads == 0
            || options.concurrent_uploads > 1024
            || options.request_timeout.is_zero()
            || options.idle_timeout.is_zero()
            || options.max_response_bytes > 64 * 1024 * 1024
            || options.max_attempts == 0
            || options.max_attempts > 10
            || options.max_response_bytes == 0
        {
            return Err(StorageError::InvalidInput("S3 configuration"));
        }
        if !path_style
            && (endpoint
                .host_str()
                .unwrap()
                .parse::<std::net::IpAddr>()
                .is_ok()
                || bucket.split('.').any(|s| {
                    s.is_empty()
                        || s.starts_with('-')
                        || s.ends_with('-')
                        || s.len() > 63
                        || s.bytes()
                            .any(|b| !b.is_ascii_lowercase() && !b.is_ascii_digit() && b != b'-')
                }))
        {
            return Err(StorageError::InvalidInput("virtual hosted bucket"));
        }
        let client = cairn_tls::client_builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| StorageError::Offline)?;
        let uploads = Arc::new(Semaphore::new(options.concurrent_uploads));
        Ok(Self {
            client,
            endpoint,
            bucket,
            region,
            path_style,
            signer,
            options,
            uploads,
        })
    }
    /// This backend signing through `signer` instead, sharing its client and
    /// its upload gate: the same remote, used under another signer.
    pub fn with_signer(&self, signer: Arc<dyn S3RequestSigner>) -> Self {
        Self {
            signer,
            ..self.clone()
        }
    }

    /// The unsigned URL that addresses object `key` on this backend, path-style
    /// or virtual-hosted as configured: what a presigned request for it names.
    pub fn object_url(&self, key: &str) -> Result<Url, StorageError> {
        if key.is_empty() {
            return Err(StorageError::InvalidInput("object key"));
        }
        self.url(key, &[])
    }

    /// The region requests to this backend are signed for.
    pub fn region(&self) -> &str {
        &self.region
    }

    fn url(&self, key: &str, query: &[(&str, String)]) -> Result<Url, StorageError> {
        let encoded = if key.is_empty() {
            String::new()
        } else {
            crate::keys::encode_key(key).map_err(|_| StorageError::InvalidInput("object key"))?
        };
        let mut url = self.endpoint.clone();
        if self.path_style {
            url.set_path(&format!("/{}/{encoded}", self.bucket));
        } else {
            url.set_host(Some(&format!(
                "{}.{}",
                self.bucket,
                self.endpoint.host_str().unwrap()
            )))
            .map_err(|_| StorageError::InvalidInput("bucket host"))?;
            url.set_path(&format!("/{encoded}"));
        }
        if !query.is_empty() {
            url.set_query(Some(
                &query
                    .iter()
                    .map(|(k, v)| {
                        format!(
                            "{}={}",
                            crate::keys::percent_encode(k.as_bytes(), false),
                            crate::keys::percent_encode(v.as_bytes(), false)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("&"),
            ));
        }
        Ok(url)
    }
    async fn request(
        &self,
        method: Method,
        key: &str,
        query: &[(&str, String)],
        headers: HeaderMap,
        body: Bytes,
        replay: bool,
    ) -> Result<Response, StorageError> {
        let operation = match method {
            Method::HEAD => StorageOperation::Head,
            Method::GET => StorageOperation::Get,
            Method::PUT => StorageOperation::Put,
            Method::POST => StorageOperation::Post,
            _ => StorageOperation::Delete,
        };
        let url = self.url(key, query)?;
        let control = method != Method::PUT && (method != Method::GET || key.is_empty());
        for attempt in 0..self.options.max_attempts {
            let request = SignableS3Request {
                method: method.clone(),
                url: url.clone(),
                region: self.region.clone(),
                headers: headers.clone(),
                payload_sha256: format!("{:x}", Sha256::digest(&body)),
                payload_len: body.len() as u64,
                signing_time: (self.options.clock)(),
            };
            // A signing failure returns at once and is never retried: a
            // refused grant or a locked store answers the same on every
            // attempt, and each attempt would journal another slot use.
            let signed = self
                .signer
                .sign_request(&request)
                .await
                .map_err(|error| match error {
                    crate::signing::SignerError::InvalidRequest(_)
                    | crate::signing::SignerError::InvalidTtl
                    | crate::signing::SignerError::Expired => {
                        StorageError::InvalidInput("signing request")
                    }
                    error @ (crate::signing::SignerError::Unavailable(_)
                    | crate::signing::SignerError::Denied(_)) => StorageError::Signing(error),
                })?;
            let mut sent_headers = headers.clone();
            sent_headers.extend(signed.into_headers());
            // Each control attempt gets one deadline spanning send, response
            // headers and (via the response extension) the body read.
            let deadline = if control {
                Some(ControlDeadline(
                    tokio::time::Instant::now()
                        .checked_add(self.options.request_timeout)
                        .ok_or(StorageError::InvalidInput("control timeout"))?,
                ))
            } else {
                None
            };
            let builder = self
                .client
                .request(method.clone(), url.clone())
                .headers(sent_headers);
            let result = self
                .send_attempt(
                    builder,
                    body.clone(),
                    method == Method::PUT,
                    deadline.as_ref().map(|deadline| deadline.0),
                )
                .await;
            let mut response = match result {
                Ok(response) => response,
                Err(_) if !replay => return Err(StorageError::AmbiguousOutcome),
                Err(_) if attempt + 1 < self.options.max_attempts => {
                    self.delay(attempt, None).await;
                    continue;
                }
                Err(_) if operation == StorageOperation::Put => {
                    return Err(StorageError::AmbiguousOutcome);
                }
                Err(_) => return Err(StorageError::Offline),
            };
            if let Some(deadline) = deadline {
                response.extensions_mut().insert(deadline);
            }
            if matches!(response.status().as_u16(), 401 | 403) {
                return Err(StorageError::Authentication);
            }
            if !replay && transient(response.status()) {
                return Err(StorageError::AmbiguousOutcome);
            }
            if replay && transient(response.status()) && attempt + 1 < self.options.max_attempts {
                let retry = response
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| {
                        s.parse::<u64>().ok().map(Duration::from_secs).or_else(|| {
                            httpdate::parse_http_date(s)
                                .ok()
                                .and_then(|t| t.duration_since((self.options.clock)()).ok())
                        })
                    })
                    .map(|d| d.min(Duration::from_secs(30)));
                self.delay(attempt, retry).await;
                continue;
            }
            if !response.status().is_success()
                && !matches!(
                    response.status().as_u16(),
                    404 | 301 | 302 | 303 | 307 | 308
                )
            {
                let status = response.status();
                let bytes = self.bounded(response).await?;
                let code = xml::error_code(&bytes);
                if !replay
                    && matches!(
                        code.as_deref(),
                        Some(
                            "SlowDown"
                                | "Throttling"
                                | "ThrottlingException"
                                | "RequestLimitExceeded"
                        )
                    )
                {
                    return Err(StorageError::AmbiguousOutcome);
                }
                if matches!(status.as_u16(), 401 | 403) {
                    return Err(StorageError::Authentication);
                }
                if replay
                    && matches!(
                        code.as_deref(),
                        Some(
                            "SlowDown"
                                | "Throttling"
                                | "ThrottlingException"
                                | "RequestLimitExceeded"
                        )
                    )
                    && attempt + 1 < self.options.max_attempts
                {
                    self.delay(attempt, None).await;
                    continue;
                }
                if code.as_deref() == Some("NoSuchBucket") {
                    return Err(StorageError::Protocol("bucket not found"));
                }
                return Err(StorageError::RemoteStatus {
                    operation,
                    status: status.as_u16(),
                    code: code.as_deref().and_then(RemoteCode::parse),
                });
            }
            return Ok(response);
        }
        Err(StorageError::Offline)
    }
    async fn delay(&self, attempt: u32, retry: Option<Duration>) {
        let backoff = self
            .options
            .retry_base
            .saturating_mul(1 << attempt.min(8))
            .min(Duration::from_secs(30));
        let jitter = if self.options.retry_base.is_zero() {
            0
        } else {
            (self.options.clock)()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .subsec_nanos() as u64
                % 31
        };
        tokio::time::sleep(
            retry
                .unwrap_or(backoff.saturating_add(Duration::from_millis(jitter)))
                .min(Duration::from_secs(30)),
        )
        .await;
    }
    /// One attempt up to response headers. Uploads may take any total time while
    /// the transport keeps consuming the body; other requests and every header
    /// wait get `idle_timeout`. A control `deadline` additionally caps the whole
    /// attempt, so slow headers cannot outlast `request_timeout`.
    async fn send_attempt(
        &self,
        builder: reqwest::RequestBuilder,
        body: Bytes,
        upload: bool,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Response, ()> {
        let idle = self.options.idle_timeout;
        let exchange = async move {
            if !upload {
                return tokio::time::timeout(idle, builder.body(body).send())
                    .await
                    .ok()
                    .and_then(Result::ok);
            }
            // Reqwest's read timeout runs from before the request is written, so
            // it would bound upload time. Content-Length keeps the streamed body
            // non-chunked, which S3 requires for PUT.
            let length = body.len();
            let (stream, progress) = progress_body(body);
            let send = builder
                .header(reqwest::header::CONTENT_LENGTH, length)
                .body(reqwest::Body::wrap_stream(stream))
                .send();
            await_progress(send, progress, idle)
                .await
                .and_then(Result::ok)
        };
        match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, exchange)
                .await
                .ok()
                .flatten(),
            None => exchange.await,
        }
        .ok_or(())
    }

    fn response_stream(&self, response: Response) -> ByteStream {
        let idle = self.options.idle_timeout;
        Box::pin(futures_util::stream::unfold(
            (response.bytes_stream(), false),
            move |(mut stream, done)| async move {
                if done {
                    return None;
                }
                match tokio::time::timeout(idle, stream.next()).await {
                    Ok(Some(Ok(bytes))) => Some((Ok(bytes), (stream, false))),
                    Ok(None) => None,
                    _ => Some((Err(StorageError::Offline), (stream, true))),
                }
            },
        ))
    }

    async fn bounded(&self, response: Response) -> Result<Bytes, StorageError> {
        self.bounded_body(response, true).await
    }

    async fn bounded_body(&self, response: Response, control: bool) -> Result<Bytes, StorageError> {
        // A response from `request` carries its attempt's deadline; a control
        // body without one (never expected) still gets a fresh bound.
        let deadline = response
            .extensions()
            .get::<ControlDeadline>()
            .map(|deadline| deadline.0)
            .or_else(|| {
                control
                    .then(|| tokio::time::Instant::now().checked_add(self.options.request_timeout))
                    .flatten()
            });
        let mut stream = self.response_stream(response);
        let collect = async {
            let mut result = BytesMut::new();
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                if result.len().saturating_add(chunk.len()) > self.options.max_response_bytes {
                    return Err(StorageError::Protocol("response too large"));
                }
                result.extend_from_slice(&chunk);
            }
            Ok(result.freeze())
        };
        if let Some(deadline) = deadline {
            tokio::time::timeout_at(deadline, collect)
                .await
                .map_err(|_| StorageError::Offline)?
        } else {
            collect.await
        }
    }
    async fn checked(
        &self,
        response: Response,
        operation: StorageOperation,
    ) -> Result<Response, StorageError> {
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }
        // Never retain server text, URLs, headers, or arbitrary error codes.
        let bytes = self.bounded(response).await?;
        let code = xml::error_code(&bytes);
        if status == StatusCode::FORBIDDEN || status == StatusCode::UNAUTHORIZED {
            return Err(StorageError::Authentication);
        }
        if code.as_deref() == Some("NoSuchBucket") {
            return Err(StorageError::Protocol("bucket not found"));
        }
        Err(StorageError::RemoteStatus {
            operation,
            status: status.as_u16(),
            code: code.as_deref().and_then(RemoteCode::parse),
        })
    }
    async fn ensure_bucket(&self) -> Result<(), StorageError> {
        let bucket = self
            .request(Method::HEAD, "", &[], HeaderMap::new(), Bytes::new(), true)
            .await?;
        if bucket.status() == StatusCode::NOT_FOUND {
            return Err(StorageError::Protocol("bucket not found"));
        }
        self.checked(bucket, StorageOperation::Head).await?;
        Ok(())
    }

    async fn optional(
        &self,
        response: Response,
        operation: StorageOperation,
    ) -> Result<Option<Response>, StorageError> {
        if response.status() == StatusCode::NOT_FOUND {
            let bytes = self.bounded(response).await?;
            if bytes.is_empty() {
                // HEAD has no error body, and some compatible servers omit GET
                // error bodies too. Confirm the bucket rather than hide its loss.
                self.ensure_bucket().await?;
                return Ok(None);
            }
            return match xml::error_code(&bytes).as_deref() {
                Some("NoSuchKey") => Ok(None),
                Some("NoSuchUpload") if operation == StorageOperation::Delete => Ok(None),
                Some("NoSuchBucket") => Err(StorageError::Protocol("bucket not found")),
                _ => Err(StorageError::Protocol("invalid missing-object response")),
            };
        }
        self.checked(response, operation).await.map(Some)
    }
}
fn object_key(key: &str) -> Result<(), StorageError> {
    if key.is_empty() {
        return Err(StorageError::InvalidInput("object key"));
    }
    Ok(())
}

/// Upload chunk size, and so the granularity of upload progress.
const UPLOAD_CHUNK: usize = 64 * 1024;

/// Splits an upload body into chunks and signals each time the transport pulls
/// one. Hyper pulls the next chunk only after the previous one fits its bounded
/// write buffer, so pulls stop once a stalled peer lets the socket buffers fill.
/// The sender drops when the body is exhausted.
fn progress_body(
    body: Bytes,
) -> (
    impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static,
    tokio::sync::watch::Receiver<()>,
) {
    let (progress, observed) = tokio::sync::watch::channel(());
    let stream =
        futures_util::stream::unfold((body, progress), |(mut bytes, progress)| async move {
            if bytes.is_empty() {
                return None;
            }
            let chunk = bytes.split_to(bytes.len().min(UPLOAD_CHUNK));
            progress.send_replace(());
            Some((Ok(chunk), (bytes, progress)))
        });
    (stream, observed)
}

/// Drives `send` until it completes, or returns `None` once `idle` passes with
/// neither completion nor a body pull. After the body ends, the same window
/// bounds the wait for response headers.
async fn await_progress<F: std::future::Future>(
    send: F,
    mut progress: tokio::sync::watch::Receiver<()>,
    idle: Duration,
) -> Option<F::Output> {
    tokio::pin!(send);
    let mut body_open = true;
    loop {
        tokio::select! {
            output = &mut send => return Some(output),
            changed = progress.changed(), if body_open => body_open = changed.is_ok(),
            () = tokio::time::sleep(idle) => return None,
        }
    }
}

fn transient(s: StatusCode) -> bool {
    matches!(s.as_u16(), 429 | 500 | 502 | 503 | 504)
}
fn meta(headers: &HeaderMap) -> Result<BlobMeta, StorageError> {
    let length = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse().ok())
        .ok_or(StorageError::Protocol("missing content length"))?;
    let etag = headers
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let metadata = headers
        .iter()
        .filter_map(|(k, v)| {
            k.as_str()
                .strip_prefix("x-amz-meta-")
                .and_then(|k| v.to_str().ok().map(|v| (k.to_owned(), v.to_owned())))
        })
        .collect::<BTreeMap<_, _>>();
    Ok(BlobMeta {
        length,
        etag,
        metadata,
    })
}
#[async_trait]
impl BlobBackend for S3Backend {
    async fn head(&self, key: &str) -> Result<Option<BlobMeta>, StorageError> {
        object_key(key)?;
        let response = self
            .request(Method::HEAD, key, &[], HeaderMap::new(), Bytes::new(), true)
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            self.ensure_bucket().await?;
            return Ok(None);
        }
        self.checked(response, StorageOperation::Head)
            .await
            .map(|r| Some(meta(r.headers())))
            .and_then(|m| m.transpose())
    }
    async fn get_bytes(&self, key: &str) -> Result<Option<Bytes>, StorageError> {
        let Some(mut stream) = self.get_stream(key).await? else {
            return Ok(None);
        };
        let mut bytes = BytesMut::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            bytes.extend_from_slice(&chunk);
        }
        Ok(Some(bytes.freeze()))
    }
    async fn get_stream(&self, key: &str) -> Result<Option<ByteStream>, StorageError> {
        object_key(key)?;
        let response = self
            .request(Method::GET, key, &[], HeaderMap::new(), Bytes::new(), true)
            .await?;
        let Some(response) = self.optional(response, StorageOperation::Get).await? else {
            return Ok(None);
        };
        if response.status() != StatusCode::OK {
            return Err(StorageError::Protocol("GET status"));
        }
        let stream = self.response_stream(response);
        Ok(Some(match blob_hash(key) {
            Some(hash) => verified_stream(stream, hash.to_owned()),
            None => stream,
        }))
    }
    async fn get_range(&self, key: &str, range: ByteRange) -> Result<Option<Bytes>, StorageError> {
        object_key(key)?;
        let mut headers = HeaderMap::new();
        headers.insert(
            "range",
            format!("bytes={}-{}", range.start(), range.end())
                .parse()
                .unwrap(),
        );
        let response = self
            .request(Method::GET, key, &[], headers, Bytes::new(), true)
            .await?;
        let Some(response) = self.optional(response, StorageOperation::Get).await? else {
            return Ok(None);
        };
        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(StorageError::Protocol("range status"));
        }
        let content_range = response
            .headers()
            .get("content-range")
            .and_then(|v| v.to_str().ok())
            .ok_or(StorageError::Protocol("content range"))?;
        let expected = format!("bytes {}-{}/", range.start(), range.end());
        let total = content_range
            .strip_prefix(&expected)
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(StorageError::Protocol("content range"))?;
        if total <= range.end() || meta(response.headers())?.length != range.len() {
            return Err(StorageError::Protocol("range length"));
        }
        let bytes = self.bounded_body(response, false).await?;
        if bytes.len() as u64 != range.len() {
            return Err(StorageError::Protocol("range body length"));
        }
        Ok(Some(bytes))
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
        stream: ByteStream,
        length: Option<u64>,
    ) -> Result<(), StorageError> {
        let _permit = self
            .uploads
            .acquire()
            .await
            .map_err(|_| StorageError::Offline)?;
        self.upload(key, stream, length).await
    }
    async fn delete(&self, key: &str) -> Result<(), StorageError> {
        object_key(key)?;
        let response = self
            .request(
                Method::DELETE,
                key,
                &[],
                HeaderMap::new(),
                Bytes::new(),
                true,
            )
            .await?;
        self.optional(response, StorageOperation::Delete).await?;
        Ok(())
    }
    async fn copy(&self, src_key: &str, dst_key: &str) -> Result<(), StorageError> {
        let _permit = self
            .uploads
            .acquire()
            .await
            .map_err(|_| StorageError::Offline)?;
        self.copy_object(src_key, dst_key).await
    }
    async fn list_prefix(
        &self,
        prefix: &str,
        token: Option<&ContinuationToken>,
        max_keys: u32,
    ) -> Result<ListPage, StorageError> {
        if !(1..=1000).contains(&max_keys) {
            return Err(StorageError::InvalidInput("list page size"));
        }
        let mut query = vec![
            ("list-type", "2".into()),
            ("prefix", prefix.into()),
            ("max-keys", max_keys.to_string()),
        ];
        if let Some(token) = token {
            query.push(("continuation-token", token.as_str().into()));
        }
        let response = self
            .request(
                Method::GET,
                "",
                &query,
                HeaderMap::new(),
                Bytes::new(),
                true,
            )
            .await?;
        let bytes = self
            .bounded(self.checked(response, StorageOperation::Get).await?)
            .await?;
        let page = xml::list(&bytes)?;
        if page.entries.len() > max_keys as usize {
            return Err(StorageError::Protocol("oversized list page"));
        }
        Ok(page)
    }
}

#[cfg(test)]
mod copy_tests;
#[cfg(test)]
mod tests;
