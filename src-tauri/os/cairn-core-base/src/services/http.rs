use reqwest::header::HeaderMap;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

pub struct HttpConfig {
    timeout: Duration,
    max_retries: u32,
    initial_backoff: Duration,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(30),
            max_retries: 3,
            initial_backoff: Duration::from_secs(1),
        }
    }
}

fn is_retryable_error(error: &reqwest::Error) -> bool {
    error.is_timeout() || error.is_connect() || error.is_request()
}

fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text.push_str(": ");
            text.push_str(&cause_text);
        }
        source = cause.source();
    }
    text
}

fn is_retryable_status(status: u16) -> bool {
    status == 429 || (500..600).contains(&status)
}

#[derive(Clone, PartialEq, Eq)]
pub struct RedirectTarget(String);

impl RedirectTarget {
    pub fn new(url: impl Into<String>) -> Self {
        Self(url.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn summary(&self) -> String {
        match reqwest::Url::parse(&self.0) {
            Ok(url) => format!(
                "{}://{}{}",
                url.scheme(),
                url.host_str().unwrap_or("<no host>"),
                url.path()
            ),
            Err(_) => "<unparseable redirect target>".to_string(),
        }
    }
}

impl std::fmt::Debug for RedirectTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.summary())
    }
}

#[derive(Debug, Clone, Default)]
pub struct HttpResponse {
    pub status: u16,
    pub body: Vec<u8>,
    pub location: Option<RedirectTarget>,
}

type HttpResultFuture<'a> =
    Pin<Box<dyn Future<Output = Result<HttpResponse, HttpError>> + Send + 'a>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    Connect,
    Resolve,
    NoRoute,
    Timeout,
    Reset,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpError {
    pub kind: TransportKind,
    pub detail: String,
}

impl HttpError {
    pub fn new(kind: TransportKind, detail: impl Into<String>) -> Self {
        Self {
            kind,
            detail: detail.into(),
        }
    }
}

impl std::fmt::Display for HttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl From<HttpError> for String {
    fn from(error: HttpError) -> Self {
        error.detail
    }
}

// WHY: hyper-util exposes DNS failures through the error message, not a public type.
pub fn transport_kind(
    is_timeout: bool,
    error: &(dyn std::error::Error + 'static),
) -> TransportKind {
    if is_timeout {
        return TransportKind::Timeout;
    }
    let mut node = Some(error);
    while let Some(error) = node {
        if error.to_string().starts_with("dns error") {
            return TransportKind::Resolve;
        }
        if let Some(io) = error.downcast_ref::<std::io::Error>() {
            use std::io::ErrorKind;
            match io.kind() {
                ErrorKind::TimedOut => return TransportKind::Timeout,
                ErrorKind::ConnectionRefused
                | ErrorKind::NotConnected
                | ErrorKind::AddrNotAvailable => return TransportKind::Connect,
                ErrorKind::HostUnreachable | ErrorKind::NetworkUnreachable => {
                    return TransportKind::NoRoute
                }
                ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe => return TransportKind::Reset,
                _ => {}
            }
        }
        node = error.source();
    }
    TransportKind::Other
}

fn reqwest_error(context: &str, error: reqwest::Error) -> HttpError {
    let kind = transport_kind(error.is_timeout(), &error);
    // WHY: reqwest includes the request URL in errors, and a redirect URL can be a credential.
    HttpError::new(
        kind,
        format!("{context}: {}", error_chain(&error.without_url())),
    )
}

impl HttpResponse {
    pub fn new(status: u16, body: Vec<u8>) -> Self {
        Self {
            status,
            body,
            location: None,
        }
    }

    pub fn redirect(status: u16, location: &str) -> Self {
        Self {
            status,
            body: Vec::new(),
            location: Some(RedirectTarget::new(location)),
        }
    }

    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }

    pub fn redirect_target(&self) -> Option<&RedirectTarget> {
        match self.status {
            301 | 302 | 303 | 307 | 308 => self.location.as_ref(),
            _ => None,
        }
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).to_string()
    }

    pub fn json<T: DeserializeOwned>(&self) -> Result<T, String> {
        serde_json::from_slice(&self.body).map_err(|e| format!("Failed to parse JSON: {}", e))
    }
}

pub trait HttpClient: Send + Sync {
    fn get(&self, url: &str, headers: HeaderMap) -> HttpResultFuture<'_>;

    fn post(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_>;

    fn put(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_>;

    // WHY: A retried PUT can answer for the first send's effect, so a caller that must know what
    // its own request did sends it once.
    fn put_once(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_>;

    fn patch(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_>;

    fn delete(&self, url: &str, headers: HeaderMap) -> HttpResultFuture<'_>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpMethod {
    Get,
    Post,
    Put,
    Patch,
    Delete,
}

impl HttpMethod {
    pub fn label(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Post => "POST",
            Self::Put => "PUT",
            Self::Patch => "PATCH",
            Self::Delete => "DELETE",
        }
    }

    fn reqwest_method(self) -> reqwest::Method {
        match self {
            Self::Get => reqwest::Method::GET,
            Self::Post => reqwest::Method::POST,
            Self::Put => reqwest::Method::PUT,
            Self::Patch => reqwest::Method::PATCH,
            Self::Delete => reqwest::Method::DELETE,
        }
    }
}

pub struct RealHttpClient {
    client: reqwest::Client,
    config: HttpConfig,
}

impl RealHttpClient {
    pub fn new() -> Self {
        Self::with_config(HttpConfig::default())
    }

    fn with_config(config: HttpConfig) -> Self {
        Self {
            client: cairn_tls::client_builder()
                .timeout(config.timeout)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("Failed to create HTTP client"),
            config,
        }
    }

    async fn to_response(resp: reqwest::Response) -> Result<HttpResponse, HttpError> {
        let status = resp.status().as_u16();
        let location = resp
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .map(RedirectTarget::new);
        let body = resp
            .bytes()
            .await
            .map_err(|e| reqwest_error("Failed to read response", e))?
            .to_vec();
        Ok(HttpResponse {
            status,
            body,
            location,
        })
    }

    async fn with_retry<F, Fut>(
        config: &HttpConfig,
        max_retries: u32,
        operation: F,
    ) -> Result<HttpResponse, HttpError>
    where
        F: Fn() -> Fut,
        Fut: std::future::Future<Output = Result<reqwest::Response, reqwest::Error>>,
    {
        let mut attempts = 0;

        loop {
            attempts += 1;

            match operation().await {
                Ok(resp) => {
                    let status = resp.status().as_u16();
                    if is_retryable_status(status) && attempts <= max_retries {
                        let backoff = config.initial_backoff * 2u32.pow(attempts - 1);
                        tokio::time::sleep(backoff).await;
                        continue;
                    }
                    return Self::to_response(resp).await;
                }
                Err(e) => {
                    if is_retryable_error(&e) && attempts <= max_retries {
                        let backoff = config.initial_backoff * 2u32.pow(attempts - 1);
                        tokio::time::sleep(backoff).await;
                        continue;
                    }
                    return Err(reqwest_error("Request failed", e));
                }
            }
        }
    }

    fn request(
        &self,
        method: HttpMethod,
        url: &str,
        body: Option<Value>,
        headers: HeaderMap,
        max_retries: u32,
    ) -> HttpResultFuture<'_> {
        let url = url.to_string();
        Box::pin(async move {
            Self::with_retry(&self.config, max_retries, || {
                let request = self
                    .client
                    .request(method.reqwest_method(), &url)
                    .headers(headers.clone());
                let request = match &body {
                    Some(body) => request
                        .header("Content-Type", "application/json")
                        .json(body),
                    None => request,
                };
                request.send()
            })
            .await
            .map_err(|e| HttpError {
                detail: format!("{} request failed: {}", method.label(), e.detail),
                ..e
            })
        })
    }
}

impl Default for RealHttpClient {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpClient for RealHttpClient {
    fn get(&self, url: &str, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.request(HttpMethod::Get, url, None, headers, self.config.max_retries)
    }

    fn post(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.request(
            HttpMethod::Post,
            url,
            Some(body),
            headers,
            self.config.max_retries,
        )
    }

    fn put(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.request(
            HttpMethod::Put,
            url,
            Some(body),
            headers,
            self.config.max_retries,
        )
    }

    fn put_once(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.request(HttpMethod::Put, url, Some(body), headers, 0)
    }

    fn patch(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.request(
            HttpMethod::Patch,
            url,
            Some(body),
            headers,
            self.config.max_retries,
        )
    }

    fn delete(&self, url: &str, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.request(
            HttpMethod::Delete,
            url,
            None,
            headers,
            self.config.max_retries,
        )
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub struct MockHttpClient {
    responses: std::sync::Mutex<Vec<(String, HttpResponse)>>,
    sequences: std::sync::Mutex<Vec<(String, std::collections::VecDeque<HttpResponse>)>>,
    requests: std::sync::Mutex<Vec<RecordedRequest>>,
    failures: std::sync::Mutex<Vec<(String, HttpError)>>,
}

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Clone)]
pub struct RecordedRequest {
    pub method: HttpMethod,
    pub url: String,
    pub headers: HeaderMap,
    pub body: Option<Value>,
}

#[cfg(any(test, feature = "test-utils"))]
impl RecordedRequest {
    pub fn is_authenticated(&self) -> bool {
        self.headers.contains_key(reqwest::header::AUTHORIZATION)
    }

    pub fn authorization(&self) -> Option<&str> {
        self.headers
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl MockHttpClient {
    pub fn new() -> Self {
        Self {
            responses: std::sync::Mutex::new(Vec::new()),
            sequences: std::sync::Mutex::new(Vec::new()),
            requests: std::sync::Mutex::new(Vec::new()),
            failures: std::sync::Mutex::new(Vec::new()),
        }
    }

    pub fn fail_to(self, url_contains: &str, kind: TransportKind, detail: &str) -> Self {
        self.failures
            .lock()
            .unwrap()
            .push((url_contains.to_string(), HttpError::new(kind, detail)));
        self
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }

    pub fn respond_to(self, url_contains: &str, response: HttpResponse) -> Self {
        self.add_response(url_contains, response);
        self
    }

    pub fn add_response(&self, url_contains: &str, response: HttpResponse) {
        self.responses
            .lock()
            .unwrap()
            .push((url_contains.to_string(), response));
    }

    pub fn respond_to_sequence(self, url_contains: &str, responses: Vec<HttpResponse>) -> Self {
        self.sequences
            .lock()
            .unwrap()
            .push((url_contains.to_string(), responses.into()));
        self
    }

    fn find_response(&self, url: &str) -> Result<HttpResponse, HttpError> {
        if let Some((_, error)) = self
            .failures
            .lock()
            .unwrap()
            .iter()
            .find(|(pattern, _)| url.contains(pattern.as_str()))
        {
            return Err(error.clone());
        }
        {
            let responses = self.responses.lock().unwrap();
            for (pattern, response) in responses.iter() {
                if url.contains(pattern) {
                    return Ok(response.clone());
                }
            }
        }
        let mut sequences = self.sequences.lock().unwrap();
        for (pattern, queue) in sequences.iter_mut() {
            if url.contains(pattern.as_str()) {
                if queue.len() > 1 {
                    return Ok(queue.pop_front().unwrap());
                }
                if let Some(last) = queue.front() {
                    return Ok(last.clone());
                }
            }
        }
        Err(HttpError::new(
            TransportKind::Other,
            format!("No mock response configured for URL: {}", url),
        ))
    }

    fn response_future(
        &self,
        method: HttpMethod,
        url: &str,
        headers: HeaderMap,
        body: Option<Value>,
    ) -> HttpResultFuture<'_> {
        self.requests.lock().unwrap().push(RecordedRequest {
            method,
            url: url.to_string(),
            headers,
            body,
        });
        let result = self.find_response(url);
        Box::pin(async move { result })
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl Default for MockHttpClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl HttpClient for MockHttpClient {
    fn get(&self, url: &str, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.response_future(HttpMethod::Get, url, headers, None)
    }

    fn post(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.response_future(HttpMethod::Post, url, headers, Some(body))
    }

    fn put(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.response_future(HttpMethod::Put, url, headers, Some(body))
    }

    fn put_once(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.response_future(HttpMethod::Put, url, headers, Some(body))
    }

    fn patch(&self, url: &str, body: Value, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.response_future(HttpMethod::Patch, url, headers, Some(body))
    }

    fn delete(&self, url: &str, headers: HeaderMap) -> HttpResultFuture<'_> {
        self.response_future(HttpMethod::Delete, url, headers, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_response_is_success_200() {
        let resp = HttpResponse::new(200, vec![]);
        assert!(resp.is_success());
    }

    #[test]
    fn http_response_is_success_299() {
        let resp = HttpResponse::new(299, vec![]);
        assert!(resp.is_success());
    }

    #[test]
    fn http_response_not_success_300() {
        let resp = HttpResponse::new(300, vec![]);
        assert!(!resp.is_success());
    }

    #[test]
    fn http_response_not_success_199() {
        let resp = HttpResponse::new(199, vec![]);
        assert!(!resp.is_success());
    }

    #[tokio::test]
    async fn put_once_reaches_the_server_once_where_put_retries() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/merge", listener.local_addr().unwrap());
        let served = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = served.clone();
        let server = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request).await;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 502 Bad Gateway\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                    )
                    .await;
            }
        });
        let client = RealHttpClient::with_config(HttpConfig {
            timeout: Duration::from_secs(5),
            max_retries: 1,
            initial_backoff: Duration::from_millis(1),
        });
        let requests = || served.load(std::sync::atomic::Ordering::SeqCst);

        let once = client
            .put_once(&url, serde_json::json!({}), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!((once.status, requests()), (502, 1));
        client
            .put(&url, serde_json::json!({}), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(requests(), 3);
        server.abort();
    }

    #[derive(Debug)]
    struct Wrapped(
        &'static str,
        Box<dyn std::error::Error + Send + Sync + 'static>,
    );
    impl std::fmt::Display for Wrapped {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }
    impl std::error::Error for Wrapped {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&*self.1)
        }
    }

    fn io(kind: std::io::ErrorKind, text: &'static str) -> Wrapped {
        Wrapped(
            "error sending request",
            Box::new(Wrapped(
                "client error (Connect)",
                Box::new(std::io::Error::new(kind, text)),
            )),
        )
    }

    #[test]
    fn transport_kinds_are_read_from_the_error_chain() {
        use std::io::ErrorKind;
        for (error, kind) in [
            (
                io(ErrorKind::ConnectionRefused, "refused"),
                TransportKind::Connect,
            ),
            (
                io(ErrorKind::NetworkUnreachable, "down"),
                TransportKind::NoRoute,
            ),
            (
                io(ErrorKind::HostUnreachable, "down"),
                TransportKind::NoRoute,
            ),
            (io(ErrorKind::TimedOut, "slow"), TransportKind::Timeout),
            (
                io(ErrorKind::ConnectionReset, "reset"),
                TransportKind::Reset,
            ),
            (
                Wrapped(
                    "error sending request",
                    Box::new(Wrapped(
                        "dns error",
                        Box::new(std::io::Error::other("failed to lookup address")),
                    )),
                ),
                TransportKind::Resolve,
            ),
            (
                io(
                    ErrorKind::InvalidData,
                    "invalid peer certificate: UnknownIssuer",
                ),
                TransportKind::Other,
            ),
            (
                Wrapped(
                    "error sending request",
                    Box::new(std::io::Error::other(
                        "unsuccessful tunnel: 407 Proxy Authentication Required",
                    )),
                ),
                TransportKind::Other,
            ),
        ] {
            assert_eq!(transport_kind(false, &error), kind, "{error:?}");
        }
        assert_eq!(
            transport_kind(true, &io(ErrorKind::InvalidData, "x")),
            TransportKind::Timeout
        );
    }

    #[test]
    fn is_retryable_status_429() {
        assert!(is_retryable_status(429));
    }

    #[test]
    fn is_retryable_status_5xx() {
        assert!(is_retryable_status(500));
        assert!(is_retryable_status(599));
    }

    #[test]
    fn is_retryable_status_not_4xx() {
        assert!(!is_retryable_status(400));
    }

    #[test]
    fn is_retryable_status_not_2xx() {
        assert!(!is_retryable_status(200));
        assert!(!is_retryable_status(201));
        assert!(!is_retryable_status(204));
    }

    #[test]
    fn is_retryable_status_not_3xx() {
        assert!(!is_retryable_status(301));
        assert!(!is_retryable_status(302));
        assert!(!is_retryable_status(304));
    }
}
