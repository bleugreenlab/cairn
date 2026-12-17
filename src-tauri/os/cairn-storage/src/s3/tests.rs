use super::*;
use axum::{
    body::{to_bytes, Body},
    extract::{Request, State},
    response::Response as AxumResponse,
    Router,
};
use std::{collections::VecDeque, sync::Mutex};
type Reply = (u16, Vec<(&'static str, &'static str)>, &'static str);
#[derive(Default)]
struct Mock {
    replies: Mutex<VecDeque<Reply>>,
    seen: Mutex<Vec<(Method, String, HeaderMap, Bytes)>>,
    changed: tokio::sync::Notify,
}
async fn handle(State(state): State<Arc<Mock>>, request: Request) -> AxumResponse {
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, 32 * 1024 * 1024).await.unwrap();
    assert_wire_signature(
        &parts.method,
        &parts.uri.to_string(),
        &parts.headers,
        &bytes,
    );
    assert_eq!(
        parts.headers["x-amz-content-sha256"],
        format!("{:x}", Sha256::digest(&bytes))
    );
    assert!(parts.headers["authorization"]
        .to_str()
        .unwrap()
        .starts_with("AWS4-HMAC-SHA256 "));
    state
        .seen
        .lock()
        .unwrap()
        .push((parts.method, parts.uri.to_string(), parts.headers, bytes));
    state.changed.notify_one();
    let (status, headers, body) = state
        .replies
        .lock()
        .unwrap()
        .pop_front()
        .expect("unexpected request");
    let mut response = AxumResponse::builder().status(status);
    for (name, value) in headers {
        response = response.header(name, value);
    }
    response.body(Body::from(body)).unwrap()
}
struct Server(tokio::task::JoinHandle<()>);
impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}
async fn serve(app: Router, options: S3Options) -> (S3Backend, Server) {
    let signer = Arc::new(crate::signing::StaticCredentialsSigner::new(
        "test-access",
        "test-secret",
        None,
    ));
    serve_signed(app, options, signer).await
}
async fn serve_signed(
    app: Router,
    options: S3Options,
    signer: Arc<dyn S3RequestSigner>,
) -> (S3Backend, Server) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let server = Server(tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    }));
    let backend = S3Backend::new(
        endpoint,
        "bucket".into(),
        "region".into(),
        true,
        signer,
        options,
    )
    .unwrap();
    (backend, server)
}
fn test_options() -> S3Options {
    S3Options {
        retry_base: Duration::ZERO,
        clock: || SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        ..S3Options::default()
    }
}
async fn setup(replies: Vec<Reply>) -> (S3Backend, Arc<Mock>, Server) {
    let state = Arc::new(Mock {
        replies: Mutex::new(replies.into()),
        ..Mock::default()
    });
    let app = Router::new().fallback(handle).with_state(state.clone());
    let (backend, server) = serve(app, test_options()).await;
    (backend, state, server)
}
fn ok(body: &'static str) -> Reply {
    (200, vec![], body)
}
fn created() -> Reply {
    ok("<InitiateMultipartUploadResult><UploadId>opaque+/id</UploadId></InitiateMultipartUploadResult>")
}
fn part() -> Reply {
    (200, vec![("etag", "\"part&tag\"")], "")
}
fn completed() -> Reply {
    ok("<CompleteMultipartUploadResult><ETag>\"not-a-hash\"</ETag></CompleteMultipartUploadResult>")
}
/// A signer that refuses every request with a fixed error, counting calls.
struct Refusing {
    error: crate::signing::SignerError,
    calls: std::sync::atomic::AtomicUsize,
}
#[async_trait]
impl S3RequestSigner for Refusing {
    async fn sign_request(
        &self,
        _: &SignableS3Request,
    ) -> Result<crate::signing::SignedS3Headers, crate::signing::SignerError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Err(self.error.clone())
    }
    async fn presign_url(
        &self,
        _: &crate::signing::PresignS3Request,
    ) -> Result<crate::signing::PresignedUrl, crate::signing::SignerError> {
        unimplemented!()
    }
}

/// A refused or unavailable signer ends the operation at its first call with
/// its own sentence: nothing is sent and nothing is retried, so a refused
/// grant costs one slot use per operation, not one per attempt.
#[tokio::test]
async fn a_signing_refusal_is_returned_at_once_and_never_retried() {
    use crate::signing::SignerError;
    for error in [
        SignerError::Denied("This consumer cannot use secret slot s3.cairn.".into()),
        SignerError::Unavailable("The secret store cannot answer: locked".into()),
    ] {
        let state = Arc::new(Mock::default());
        let app = Router::new().fallback(handle).with_state(state.clone());
        let signer = Arc::new(Refusing {
            error: error.clone(),
            calls: Default::default(),
        });
        let (backend, _server) = serve_signed(app, test_options(), signer.clone()).await;
        let refused = backend.get_bytes("x").await.unwrap_err();
        assert_eq!(refused.to_string(), error.to_string());
        assert!(matches!(refused, StorageError::Signing(ref e) if *e == error));
        assert_eq!(signer.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(state.seen.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn object_wire_encoding_ranges_and_errors() {
    let (backend, state, _server) = setup(vec![
        ok(""),
        ok("abc"),
        (206, vec![("content-range", "bytes 1-2/3")], "bc"),
        (403, vec![], "sensitive"),
        (302, vec![("location", "http://invalid/")], ""),
    ])
    .await;
    backend
        .put_bytes("雪/a +%?#", Bytes::from_static(b"abc"))
        .await
        .unwrap();
    assert_eq!(backend.get_bytes("x").await.unwrap().unwrap(), "abc");
    assert_eq!(
        backend
            .get_range("x", ByteRange::new(1, 2).unwrap())
            .await
            .unwrap()
            .unwrap(),
        "bc"
    );
    assert!(matches!(
        backend.get_bytes("x").await,
        Err(StorageError::Authentication)
    ));
    assert!(matches!(
        backend.get_bytes("x").await,
        Err(StorageError::RemoteStatus { status: 302, .. })
    ));
    let seen = state.seen.lock().unwrap();
    assert_eq!(seen[0].1, "/bucket/%E9%9B%AA/a%20%2B%25%3F%23");
    assert_eq!(seen[0].3, "abc");
    assert_eq!(seen[2].2["range"], "bytes=1-2");
}
#[tokio::test]
async fn integrity_eof_and_prepublication() {
    let hash = format!("{:x}", Sha256::digest(b"abc"));
    let key = format!("namespace/{}", crate::keys::blob_key(&hash).unwrap());
    let (backend, state, _server) = setup(vec![ok("bad")]).await;
    assert!(matches!(
        backend.put_bytes(&key, Bytes::from_static(b"bad")).await,
        Err(StorageError::Integrity)
    ));
    let mut stream = backend.get_stream(&key).await.unwrap().unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap(), "bad");
    assert!(matches!(
        stream.next().await.unwrap(),
        Err(StorageError::Integrity)
    ));
    assert!(stream.next().await.is_none());
    let bad: ByteStream = Box::pin(futures_util::stream::iter([Ok(Bytes::from_static(b"abc"))]));
    assert!(matches!(
        backend.put_stream("x", bad, Some(4)).await,
        Err(StorageError::InvalidInput(_))
    ));
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let input = reads.clone();
    let endless: ByteStream = Box::pin(futures_util::stream::repeat_with(move || {
        input.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Bytes::from_static(b"x"))
    }));
    assert!(matches!(
        backend.put_stream("x", endless, Some(3)).await,
        Err(StorageError::InvalidInput(_))
    ));
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 4);
    assert_eq!(state.seen.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn multipart_replays_identical_parts_and_escapes_completion() {
    let (mut backend, state, _server) = setup(vec![
        created(),
        (503, vec![], ""),
        part(),
        part(),
        completed(),
    ])
    .await;
    // Internal tiny thresholds do not relax production constructor validation.
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    backend
        .put_bytes("x", Bytes::from_static(b"abcdef"))
        .await
        .unwrap();
    let seen = state.seen.lock().unwrap();
    assert_eq!(seen.len(), 5);
    assert_eq!(seen[1].3, seen[2].3);
    assert_eq!(seen[1].3, "abcd");
    assert_eq!(seen[3].3, "ef");
    assert!(seen[1].1.contains("uploadId=opaque%2B%2Fid"));
    assert!(std::str::from_utf8(&seen[4].3)
        .unwrap()
        .contains("&quot;part&amp;tag&quot;"));
}
#[tokio::test]
async fn multipart_error_aborts_without_publishing() {
    let (mut backend, state, _server) = setup(vec![
        created(),
        part(),
        part(),
        ok("<Error><Code>InternalError</Code></Error>"),
        (204, vec![], ""),
    ])
    .await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    assert!(backend
        .put_bytes("x", Bytes::from_static(b"abcdef"))
        .await
        .is_err());
    assert_eq!(state.seen.lock().unwrap().last().unwrap().0, Method::DELETE);
    let (mut backend, state, _server) =
        setup(vec![created(), part(), part(), (204, vec![], "")]).await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    let stream: ByteStream = Box::pin(futures_util::stream::iter([Ok(Bytes::from_static(
        b"abcdef",
    ))]));
    assert!(backend.put_stream("x", stream, Some(9)).await.is_err());
    assert_eq!(state.seen.lock().unwrap().last().unwrap().0, Method::DELETE);
}
#[tokio::test]
async fn list_pages_and_missing_bucket_are_not_absence() {
    let (backend, state, _server) = setup(vec![
        ok("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>true</IsTruncated><NextContinuationToken>a&amp;b</NextContinuationToken><Contents><Key>a&amp;b</Key><Size>3</Size></Contents></ListBucketResult>"),
        ok("<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"),
        ok("<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a</Key><Size>1</Size></Contents><Contents><Key>b</Key><Size>1</Size></Contents></ListBucketResult>"),
        (404, vec![], ""), (404, vec![], ""),
    ]).await;
    let token = ContinuationToken::new("a+b/=".to_owned()).unwrap();
    let page = backend.list_prefix("a b", Some(&token), 2).await.unwrap();
    assert_eq!(page.entries[0].key, "a&b");
    assert_eq!(
        page.next_token.as_ref().map(ContinuationToken::as_str),
        Some("a&b")
    );
    let last = backend
        .list_prefix("a b", page.next_token.as_ref(), 2)
        .await
        .unwrap();
    assert!(last.entries.is_empty() && last.next_token.is_none());
    {
        let seen = state.seen.lock().unwrap();
        assert!(seen[0].1.contains("prefix=a%20b"));
        assert!(seen[1].1.contains("continuation-token=a%26b"));
    }
    assert!(matches!(
        backend.list_prefix("", None, 1).await,
        Err(StorageError::Protocol("oversized list page"))
    ));
    assert!(matches!(
        backend.head("x").await,
        Err(StorageError::Protocol("bucket not found"))
    ));
}
#[test]
fn xml_rejects_truncation_and_bad_pagination() {
    assert!(
        xml::list(b"<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>").is_err()
    );
    assert!(xml::list(b"<ListBucketResult><IsTruncated>false</IsTruncated>").is_err());
    let nested = format!("{}{}", "<nested>".repeat(129), "</nested>".repeat(129));
    assert!(matches!(
        xml::list(nested.as_bytes()),
        Err(StorageError::Protocol("XML nesting limit"))
    ));
    assert!(ContinuationToken::new(String::new()).is_err());
    assert!(ContinuationToken::new(format!("unsafe{}value", char::from(10))).is_err());
}

#[tokio::test]
async fn ambiguous_create_and_complete_are_never_replayed() {
    let (mut backend, state, _server) = setup(vec![ok("<broken")]).await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    assert!(matches!(
        backend.put_bytes("x", Bytes::from_static(b"abcdef")).await,
        Err(StorageError::AmbiguousOutcome)
    ));
    assert_eq!(state.seen.lock().unwrap().len(), 1);
    let (mut backend, state, _server) = setup(vec![
        created(),
        part(),
        part(),
        ok("<broken"),
        (204, vec![], ""),
    ])
    .await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    assert!(matches!(
        backend.put_bytes("x", Bytes::from_static(b"abcdef")).await,
        Err(StorageError::AmbiguousOutcome)
    ));
    assert_eq!(state.seen.lock().unwrap().len(), 5);
    for replies in [
        vec![(503, vec![], "")],
        vec![
            created(),
            part(),
            part(),
            (500, vec![], ""),
            (204, vec![], ""),
        ],
    ] {
        let (mut backend, state, _server) = setup(replies).await;
        backend.options.multipart_threshold = 3;
        backend.options.part_size = 4;
        assert!(matches!(
            backend.put_bytes("x", Bytes::from_static(b"abcdef")).await,
            Err(StorageError::AmbiguousOutcome)
        ));
        assert!(matches!(state.seen.lock().unwrap().len(), 1 | 5));
    }
}
#[tokio::test]
async fn part_failure_cleanup_failure_preserves_primary() {
    let (mut backend, state, _server) = setup(vec![
        created(),
        (403, vec![], "secret"),
        (403, vec![], "secret"),
    ])
    .await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    let error = backend
        .put_bytes("x", Bytes::from_static(b"abcdef"))
        .await
        .unwrap_err();
    assert!(
        matches!(error,StorageError::CleanupFailed{primary} if matches!(*primary,StorageError::Authentication))
    );
    assert_eq!(state.seen.lock().unwrap().len(), 3);
}
#[tokio::test]
async fn input_failure_and_hash_failure_abort_before_completion() {
    let (mut backend, state, _server) = setup(vec![created(), part(), (204, vec![], "")]).await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    let stream: ByteStream = Box::pin(futures_util::stream::iter([
        Ok(Bytes::from_static(b"abcd")),
        Err(StorageError::InputStream),
    ]));
    assert!(matches!(
        backend.put_stream("x", stream, None).await,
        Err(StorageError::InputStream)
    ));
    assert_eq!(state.seen.lock().unwrap().last().unwrap().0, Method::DELETE);
    let key = crate::keys::blob_key(&"a".repeat(64)).unwrap();
    let (mut backend, state, _server) =
        setup(vec![created(), part(), part(), (204, vec![], "")]).await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    assert!(matches!(
        backend.put_bytes(&key, Bytes::from_static(b"abcdef")).await,
        Err(StorageError::Integrity)
    ));
    assert_eq!(
        state
            .seen
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.0 == Method::POST)
            .count(),
        1
    );
}
#[tokio::test]
async fn explicit_throttling_retries_and_bad_ranges_fail() {
    let (backend, state, _server) = setup(vec![
        (400, vec![], "<Error><Code>SlowDown</Code></Error>"),
        ok("abc"),
        (200, vec![], "abc"),
        (206, vec![("content-range", "bytes 0-1/3")], "ab"),
    ])
    .await;
    assert_eq!(backend.get_bytes("x").await.unwrap().unwrap(), "abc");
    assert_eq!(state.seen.lock().unwrap().len(), 2);
    assert!(backend
        .get_range("x", ByteRange::new(1, 2).unwrap())
        .await
        .is_err());
    assert!(backend
        .get_range("x", ByteRange::new(1, 2).unwrap())
        .await
        .is_err());
}

async fn wait_requests(state: &Mock, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let changed = state.changed.notified();
            if state.seen.lock().unwrap().len() >= count {
                break;
            }
            changed.await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn cancellation_keeps_cleanup_owner() {
    let (mut backend, state, _server) = setup(vec![created(), part(), (204, vec![], "")]).await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    let stream: ByteStream = Box::pin(
        futures_util::stream::once(async { Ok(Bytes::from_static(b"abcd")) })
            .chain(futures_util::stream::pending()),
    );
    let upload = tokio::spawn(async move { backend.put_stream("x", stream, None).await });
    wait_requests(&state, 2).await;
    upload.abort();
    let _ = upload.await;
    wait_requests(&state, 3).await;
    assert_eq!(state.seen.lock().unwrap()[2].0, Method::DELETE);
}
#[tokio::test]
async fn get_midbody_error_never_restarts_exposed_stream() {
    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(2);
    sender.send(Ok(Bytes::from_static(b"abc"))).await.unwrap();
    let receiver = Arc::new(Mutex::new(Some(receiver)));
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = Router::new().fallback({
        let count = count.clone();
        move || {
            let receiver = receiver.clone();
            let count = count.clone();
            async move {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let receiver = receiver.lock().unwrap().take().unwrap();
                let stream = futures_util::stream::unfold(receiver, |mut r| async move {
                    r.recv().await.map(|v| (v, r))
                });
                AxumResponse::builder()
                    .status(200)
                    .body(Body::from_stream(stream))
                    .unwrap()
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let _server = Server(tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap()
    }));
    let signer = Arc::new(crate::signing::StaticCredentialsSigner::new(
        "test-access",
        "test-secret",
        None,
    ));
    let backend = S3Backend::new(
        endpoint,
        "bucket".into(),
        "region".into(),
        true,
        signer,
        S3Options::default(),
    )
    .unwrap();
    let mut stream = backend.get_stream("x").await.unwrap().unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap(), "abc");
    sender
        .send(Err(std::io::Error::other("private failure")))
        .await
        .unwrap();
    assert!(matches!(
        stream.next().await.unwrap(),
        Err(StorageError::Offline)
    ));
    assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// Independently reconstruct the canonical request from HTTP bytes, not the
/// signer's input. This detects drift in Host, request target and headers.
fn assert_wire_signature(method: &Method, target: &str, headers: &HeaderMap, body: &[u8]) {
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
    let scope = format!("{}/region/s3/aws4_request", &date[..8]);
    let to_sign = format!(
        "AWS4-HMAC-SHA256\n{date}\n{scope}\n{:x}",
        Sha256::digest(canonical.as_bytes())
    );
    let key = hmac(b"AWS4test-secret", &date.as_bytes()[..8]);
    let key = hmac(&key, b"region");
    let key = hmac(&key, b"s3");
    let key = hmac(&key, b"aws4_request");
    let actual = hmac(&key, to_sign.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    assert_eq!(expected, actual);
}
#[tokio::test]
async fn upload_does_not_drain_unbounded_input_before_parts() {
    let (mut backend, state, _server) =
        setup(vec![created(), (403, vec![], ""), (204, vec![], "")]).await;
    backend.options.multipart_threshold = 3;
    backend.options.part_size = 4;
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let input = reads.clone();
    let stream: ByteStream = Box::pin(futures_util::stream::repeat_with(move || {
        input.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(Bytes::from_static(b"a"))
    }));
    assert!(matches!(
        backend.put_stream("x", stream, None).await,
        Err(StorageError::Authentication)
    ));
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 4);
    assert_eq!(state.seen.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn absent_objects_are_distinct_from_forbidden_and_malformed_errors() {
    let (backend, state, _server) = setup(vec![
        (404, vec![], "<Error><Code>NoSuchKey</Code></Error>"),
        (404, vec![], "<Error><Code>NoSuchBucket</Code></Error>"),
        (404, vec![], "not XML"),
        (404, vec![], "<Error><Code>NoSuchKey</Code></Error>"),
        (
            200,
            vec![("etag", "\"server-value\""), ("x-amz-meta-user", "value")],
            "abc",
        ),
    ])
    .await;
    assert!(backend.get_bytes("x").await.unwrap().is_none());
    assert!(matches!(
        backend.get_bytes("x").await,
        Err(StorageError::Protocol("bucket not found"))
    ));
    assert!(matches!(
        backend.get_bytes("x").await,
        Err(StorageError::Protocol(_))
    ));
    backend.delete("x").await.unwrap();
    let meta = backend.head("x").await.unwrap().unwrap();
    assert_eq!(meta.length, 3);
    assert_eq!(meta.etag.as_deref(), Some("\"server-value\""));
    assert_eq!(meta.metadata.get("user").map(String::as_str), Some("value"));
    let seen = state.seen.lock().unwrap();
    assert_eq!(
        seen[0].2["host"],
        format!("127.0.0.1:{}", backend.endpoint.port().unwrap())
    );
}
#[tokio::test]
async fn virtual_host_url_and_production_part_validation() {
    let (mut backend, state, _server) = setup(vec![]).await;
    assert!(backend.head("").await.is_err());
    assert!(backend.get_bytes("").await.is_err());
    assert!(backend.get_stream("").await.is_err());
    assert!(backend
        .get_range("", ByteRange::new(0, 1).unwrap())
        .await
        .is_err());
    assert!(backend.delete("").await.is_err());
    assert!(backend.put_bytes("", Bytes::new()).await.is_err());
    assert!(backend
        .put_stream("", Box::pin(futures_util::stream::empty()), None)
        .await
        .is_err());
    assert!(state.seen.lock().unwrap().is_empty());
    backend.endpoint = Url::parse("http://s3.example:9000/").unwrap();
    backend.path_style = false;
    assert_eq!(
        backend.url("a +%", &[]).unwrap().as_str(),
        "http://bucket.s3.example:9000/a%20%2B%25"
    );
    for bucket in [".", ".."] {
        assert!(S3Backend::new(
            backend.endpoint.clone(),
            bucket.into(),
            "region".into(),
            true,
            backend.signer.clone(),
            S3Options::default()
        )
        .is_err());
    }
    let options = S3Options {
        part_size: 4,
        ..S3Options::default()
    };
    assert!(S3Backend::new(
        backend.endpoint.clone(),
        "bucket".into(),
        "region".into(),
        false,
        backend.signer.clone(),
        options
    )
    .is_err());
}

// Timing tests use real sockets and wall-clock bounds with wide margins: a
// trickle tick is an eighth of the idle window, and assertions only require a
// bound to have been honoured or exceeded, never a tight upper limit.
const REQUEST: Duration = Duration::from_millis(200);
const IDLE: Duration = Duration::from_millis(400);
const TICK: Duration = Duration::from_millis(50);
const EMPTY_LIST: &str = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";

async fn timed(app: Router) -> (S3Backend, Server) {
    let mut options = test_options();
    options.max_attempts = 1;
    options.request_timeout = REQUEST;
    options.idle_timeout = IDLE;
    serve(app, options).await
}
/// One byte every `TICK`, `count` times.
fn ticks(
    count: usize,
) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static {
    futures_util::stream::iter(0..count).then(|_| async {
        tokio::time::sleep(TICK).await;
        Ok(Bytes::from_static(b"x"))
    })
}

#[tokio::test]
async fn bulk_download_outlasts_both_bounds_while_progressing() {
    let app = Router::new().fallback(|| async { Body::from_stream(ticks(12)) });
    let (backend, _server) = timed(app).await;
    let start = std::time::Instant::now();
    assert_eq!(
        backend.get_bytes("x").await.unwrap().unwrap(),
        "x".repeat(12)
    );
    // Longer than request_timeout and idle_timeout together, so neither is a
    // total deadline on an object body.
    assert!(start.elapsed() >= REQUEST + IDLE);
}

#[tokio::test]
async fn stalled_download_body_and_headers_end_at_idle() {
    let app = Router::new()
        .fallback(|| async { Body::from_stream(ticks(2).chain(futures_util::stream::pending())) });
    let (backend, _server) = timed(app).await;
    let mut stream = backend.get_stream("x").await.unwrap().unwrap();
    for _ in 0..2 {
        assert_eq!(stream.next().await.unwrap().unwrap(), "x");
    }
    let stalled = std::time::Instant::now();
    assert!(matches!(
        stream.next().await.unwrap(),
        Err(StorageError::Offline)
    ));
    assert!(stalled.elapsed() >= IDLE);
    assert!(stream.next().await.is_none());

    let app = Router::new().fallback(std::future::pending::<&'static str>);
    let (backend, _server) = timed(app).await;
    let start = std::time::Instant::now();
    assert!(matches!(
        backend.get_bytes("x").await,
        Err(StorageError::Offline)
    ));
    // Object header waits use idle_timeout, not the shorter control deadline.
    assert!(start.elapsed() >= IDLE);
}

#[tokio::test]
async fn control_exchanges_end_at_request_timeout() {
    // A body that never goes idle is still cut at the control deadline.
    let app = Router::new().fallback(|| async { Body::from_stream(ticks(40)) });
    let (backend, _server) = timed(app).await;
    let start = std::time::Instant::now();
    assert!(matches!(
        backend.list_prefix("", None, 1).await,
        Err(StorageError::Offline)
    ));
    assert!(start.elapsed() >= REQUEST && start.elapsed() < TICK * 40);

    // Headers that arrive inside idle_timeout but after request_timeout fail:
    // the deadline covers the header wait, not only the body.
    let app = Router::new().fallback(|| async {
        tokio::time::sleep(REQUEST + Duration::from_millis(100)).await;
        EMPTY_LIST
    });
    let (backend, _server) = timed(app).await;
    let start = std::time::Instant::now();
    assert!(matches!(
        backend.list_prefix("", None, 1).await,
        Err(StorageError::Offline)
    ));
    assert!(start.elapsed() >= REQUEST);
}

#[tokio::test]
async fn upload_is_length_framed_and_its_header_wait_ends_at_idle() {
    let length = 3 * UPLOAD_CHUNK + 1;
    let received = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let app = Router::new().fallback({
        let received = received.clone();
        move |request: Request| {
            let received = received.clone();
            async move {
                assert_eq!(request.headers()["content-length"], length.to_string());
                assert!(request.headers().get("transfer-encoding").is_none());
                let body = to_bytes(request.into_body(), usize::MAX).await.unwrap();
                received.store(body.len(), std::sync::atomic::Ordering::SeqCst);
                std::future::pending::<&'static str>().await
            }
        }
    });
    let (backend, _server) = timed(app).await;
    let start = std::time::Instant::now();
    assert!(matches!(
        backend.put_bytes("x", Bytes::from(vec![7; length])).await,
        Err(StorageError::AmbiguousOutcome)
    ));
    assert!(start.elapsed() >= IDLE);
    assert_eq!(received.load(std::sync::atomic::Ordering::SeqCst), length);
}

/// Upload progress is a body pull by the transport; simulated here so the
/// result does not depend on socket buffer sizes.
#[tokio::test(start_paused = true)]
async fn upload_progress_resets_idle_until_the_body_or_response_stalls() {
    let idle = Duration::from_millis(100);
    let pace = Duration::from_millis(60);
    let body = || Bytes::from(vec![0; 10 * UPLOAD_CHUNK]);

    let (stream, progress) = progress_body(body());
    let start = tokio::time::Instant::now();
    let send = async move {
        let mut stream = Box::pin(stream);
        let mut chunks = 0;
        while stream.next().await.is_some() {
            chunks += 1;
            tokio::time::sleep(pace).await;
        }
        chunks
    };
    assert_eq!(await_progress(send, progress, idle).await, Some(10));
    assert_eq!(start.elapsed(), pace * 10);

    let (stream, progress) = progress_body(body());
    let start = tokio::time::Instant::now();
    let send = async move {
        let mut stream = Box::pin(stream);
        stream.next().await;
        tokio::time::sleep(pace).await;
        stream.next().await;
        std::future::pending::<()>().await
    };
    assert_eq!(await_progress(send, progress, idle).await, None);
    assert_eq!(start.elapsed(), pace + idle);

    let (stream, progress) = progress_body(body());
    let start = tokio::time::Instant::now();
    let send = async move {
        let mut stream = Box::pin(stream);
        while stream.next().await.is_some() {}
        tokio::time::sleep(idle + pace).await;
    };
    assert_eq!(await_progress(send, progress, idle).await, None);
    assert_eq!(start.elapsed(), idle);
}
