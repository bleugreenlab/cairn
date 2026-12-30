use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_common::protocol::{CallbackRequest, CallbackResponse};
use cairn_mcp_server::output::{
    http_status_error_message, truncate_chars, CallbackFailure, CallbackFailureKind,
};
use cairn_mcp_server::{CairnMcpServer, CallbackOutcome, CallbackSink, Caller};

use cairn_common::callback_contract::{socket_timeout, stated_answer_bound_ms};

pub(crate) struct Credential {
    token: std::sync::Mutex<Option<String>>,
    reread: Option<fn() -> Option<String>>,
}

impl Credential {
    pub(crate) fn fixed(token: Option<String>) -> Self {
        Self {
            token: std::sync::Mutex::new(token),
            reread: None,
        }
    }

    pub(crate) fn reread_with(token: Option<String>, reread: fn() -> Option<String>) -> Self {
        Self {
            token: std::sync::Mutex::new(token),
            reread: Some(reread),
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Option<String>> {
        self.token
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    // WHY: this server can outlive the secret it read at start, since the runner may replace
    // it. An unchanged file means the refusal was about something else.
    fn replaced(&self, refused: &Option<String>) -> Option<String> {
        let current = self.reread.and_then(|reread| reread())?;
        if refused.as_ref() == Some(&current) {
            return None;
        }
        *self.held() = Some(current.clone());
        Some(current)
    }
}

pub(crate) fn fixed_server(
    callback_url: String,
    cwd: String,
    run_id: Option<String>,
    credential: Credential,
) -> CairnMcpServer {
    CairnMcpServer::new(
        Arc::new(HttpCallbackSink {
            label: callback_url.clone(),
            callback_url,
            socket: None,
            credential,
            #[cfg(test)]
            timeout_override: None,
        }),
        Caller::Fixed { run_id, cwd },
    )
}

#[cfg(unix)]
pub(crate) fn fixed_server_on_socket(
    socket: std::path::PathBuf,
    cwd: String,
    run_id: Option<String>,
) -> CairnMcpServer {
    CairnMcpServer::new(
        Arc::new(HttpCallbackSink {
            callback_url: SOCKET_CALLBACK_URL.to_string(),
            label: socket.display().to_string(),
            socket: Some(socket),
            credential: Credential::fixed(None),
            #[cfg(test)]
            timeout_override: None,
        }),
        Caller::Fixed { run_id, cwd },
    )
}

#[cfg(unix)]
const SOCKET_CALLBACK_URL: &str = "http://localhost/api/mcp";

pub(crate) fn callback_socket() -> Option<std::path::PathBuf> {
    #[cfg(unix)]
    {
        std::env::var_os(cairn_common::auth::CALLBACK_SOCKET_ENV)
            .filter(|path| !path.is_empty())
            .map(std::path::PathBuf::from)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

struct HttpCallbackSink {
    callback_url: String,
    label: String,
    socket: Option<std::path::PathBuf>,
    credential: Credential,
    #[cfg(test)]
    timeout_override: Option<Duration>,
}

impl HttpCallbackSink {
    async fn post(
        &self,
        client: &reqwest::Client,
        request: &CallbackRequest,
        token: &Option<String>,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let mut post = client.post(self.callback_url.as_str()).json(request);
        if let Some(token) = token {
            post = post.header("Authorization", format!("Bearer {token}"));
        }
        post.send().await
    }

    async fn send(
        &self,
        client: &reqwest::Client,
        request: &CallbackRequest,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let token = self.credential.held().clone();
        let response = self.post(client, request, &token).await?;
        if response.status() != reqwest::StatusCode::UNAUTHORIZED {
            return Ok(response);
        }
        match self.credential.replaced(&token) {
            Some(current) => self.post(client, request, &Some(current)).await,
            None => Ok(response),
        }
    }

    fn socket_bound(&self, request: &CallbackRequest) -> Duration {
        #[cfg(test)]
        if let Some(bound) = self.timeout_override {
            return bound;
        }
        socket_timeout(request)
    }
}

fn failed(result: String, kind: CallbackFailureKind, elapsed: Duration) -> CallbackOutcome {
    CallbackOutcome {
        result,
        failure: Some(CallbackFailure { kind, elapsed }),
        ..Default::default()
    }
}

// WHY: reqwest's Display is the same "error sending request" for every class, so the class comes from the source chain.
fn send_failure_kind(error: &reqwest::Error) -> CallbackFailureKind {
    if error.is_connect() {
        return CallbackFailureKind::Connect;
    }
    if error.is_timeout() {
        return CallbackFailureKind::Timeout;
    }
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            if matches!(
                io.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
            ) {
                return CallbackFailureKind::Reset;
            }
        }
        if cause
            .to_string()
            .contains("connection closed before message completed")
        {
            return CallbackFailureKind::Reset;
        }
        source = cause.source();
    }
    if error.is_body() {
        return CallbackFailureKind::RequestBody;
    }
    CallbackFailureKind::Request
}

fn source_chain(error: &reqwest::Error) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        let text = cause.to_string();
        if !parts.iter().any(|part| part == &text) {
            parts.push(text);
        }
        source = cause.source();
    }
    if parts.is_empty() {
        "no further cause".to_string()
    } else {
        parts.join(": ")
    }
}

fn send_failure(error: &reqwest::Error, elapsed: Duration) -> (CallbackFailureKind, String) {
    let kind = send_failure_kind(error);
    let text = format!(
        "Error calling Tauri: {}: {} [after {:.1}s; {}]",
        kind.word(),
        source_chain(error),
        elapsed.as_secs_f64(),
        error
    );
    (kind, text)
}

impl CallbackSink for HttpCallbackSink {
    fn describe(&self) -> &str {
        &self.label
    }

    fn call<'a>(
        &'a self,
        request: &'a CallbackRequest,
    ) -> cairn_mcp_server::BoxFuture<'a, CallbackOutcome> {
        Box::pin(async move {
            let started = Instant::now();
            #[allow(unused_mut)]
            let mut builder = reqwest::Client::builder().timeout(self.socket_bound(request));
            #[cfg(unix)]
            if let Some(socket) = &self.socket {
                builder = builder.unix_socket(socket.as_path());
            }
            let client = match builder.build() {
                Ok(client) => client,
                Err(e) => {
                    tracing::error!("Failed to build HTTP client: {}", e);
                    return failed(
                        format!("Error building HTTP client: {}", e),
                        CallbackFailureKind::ClientBuild,
                        started.elapsed(),
                    );
                }
            };
            let mut request = request.clone();
            request.answer_bound_ms = stated_answer_bound_ms(&request);
            let request = &request;

            let request_bytes = serde_json::to_vec(request).map(|v| v.len()).unwrap_or(0);
            match self.send(&client, request).await {
                Ok(resp) => {
                    let status = resp.status();
                    let http_ok = status.is_success();
                    match resp.text().await {
                        // WHY: a proxy's or the body limit's answer (413) is no CallbackResponse; a 401 the runner
                        // writes is one, and its sentence is the only account of why.
                        Ok(text) if !http_ok => {
                            tracing::error!(
                                "MCP callback returned HTTP {} for tool {}: {}",
                                status,
                                request.tool,
                                truncate_chars(&text, 500)
                            );
                            let mut message = http_status_error_message(
                                status.as_u16(),
                                status.canonical_reason().unwrap_or("error"),
                                request_bytes,
                            );
                            if let Some(refusal) = serde_json::from_str::<CallbackResponse>(&text)
                                .ok()
                                .map(|response| response.result)
                                .filter(|result| !result.trim().is_empty())
                            {
                                message.push_str(" The runner said: ");
                                message.push_str(&refusal);
                            }
                            failed(
                                message,
                                CallbackFailureKind::HttpStatus(status.as_u16()),
                                started.elapsed(),
                            )
                        }
                        Ok(text) => match serde_json::from_str::<CallbackResponse>(&text) {
                            Ok(r) => CallbackOutcome {
                                result: r.result,
                                reminder_images: r.reminder_images,
                                reminders: r.reminders,
                                transport_ok: http_ok,
                                failure: None,
                                refusal: r.refusal,
                            },
                            Err(e) => {
                                tracing::error!(
                                    "Failed to parse response (status {}): {} - body: {}",
                                    status,
                                    e,
                                    truncate_chars(&text, 500)
                                );
                                failed(
                                    format!(
                                        "Error parsing response: {} (body: {})",
                                        e,
                                        truncate_chars(&text, 200)
                                    ),
                                    CallbackFailureKind::ResponseParse,
                                    started.elapsed(),
                                )
                            }
                        },
                        Err(e) => {
                            let (_, detail) = send_failure(&e, started.elapsed());
                            failed(
                                format!("Error reading response body: {detail}"),
                                CallbackFailureKind::ResponseBody,
                                started.elapsed(),
                            )
                        }
                    }
                }
                Err(e) => {
                    let elapsed = started.elapsed();
                    let (kind, text) = send_failure(&e, elapsed);
                    tracing::error!("MCP callback for tool {} failed: {text}", request.tool);
                    let stopped = (kind == CallbackFailureKind::Connect)
                        .then(|| crate::cli::operator_stop_explanation(&self.callback_url))
                        .flatten();
                    failed(stopped.unwrap_or(text), kind, elapsed)
                }
            }
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    fn sink(url: String, timeout: Option<Duration>) -> HttpCallbackSink {
        HttpCallbackSink {
            label: url.clone(),
            callback_url: url,
            socket: None,
            credential: Credential::fixed(None),
            timeout_override: timeout,
        }
    }

    pub(crate) async fn read_loopback_request(
        stream: tokio::net::TcpStream,
    ) -> (tokio::net::TcpStream, String, Vec<u8>) {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut reader = BufReader::new(stream);
        let mut head = String::new();
        assert_ne!(reader.read_line(&mut head).await.unwrap(), 0);
        let mut length = 0;
        loop {
            let mut header = String::new();
            assert_ne!(reader.read_line(&mut header).await.unwrap(), 0);
            if header == "\r\n" {
                break;
            }
            head.push_str(&header);
            if let Some((name, value)) = header.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap();
                }
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).await.unwrap();
        (reader.into_inner(), head, body)
    }

    #[tokio::test]
    async fn a_bucket_commit_can_wait_for_verification() {
        use cairn_common::callback_contract::{host_answer_bound, relay_timeout, HostAnswerBound};
        use tokio::io::AsyncWriteExt;

        let mut payload = serde_json::json!({"changes": [{
            "target": "cairn://p/p/t/buckets/b/a.bin",
            "mode": "patch",
            "payload": {"commit": "u-1"}
        }]});
        cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
        let request = CallbackRequest {
            tool: "write".into(),
            payload,
            ..Default::default()
        };
        assert_eq!(
            host_answer_bound(&request),
            HostAnswerBound::Bounded(Duration::from_secs(720))
        );
        assert_eq!(relay_timeout(&request), Duration::from_secs(780));
        assert_eq!(socket_timeout(&request), Duration::from_secs(795));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let sink = sink(
            format!("http://{}/api/mcp", listener.local_addr().unwrap()),
            None,
        );
        let received = || async {
            tokio::time::timeout(Duration::from_secs(10), async {
                let (stream, _) = listener.accept().await.unwrap();
                read_loopback_request(stream).await
            })
            .await
            .expect("the callback reached the loopback server")
        };
        let answers_late = async {
            let (mut stream, head, bytes) = received().await;
            assert!(head.starts_with("POST /api/mcp "));
            let seen: CallbackRequest = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(seen.tool, request.tool);
            assert_eq!(seen.payload, request.payload);
            assert_eq!(seen.answer_bound_ms, Some(720_000));
            tokio::time::pause();
            tokio::time::sleep(relay_timeout(&request)).await;
            tokio::time::resume();
            let body = r#"{"result":"{\"applied\":[{\"data\":{\"size\":8}}]}"}"#;
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        };
        let (answered, ()) = tokio::join!(sink.call(&request), answers_late);
        assert!(answered.transport_ok, "{}", answered.result);
        assert_eq!(
            crate::bucket::write_data(&answered.result).unwrap()["size"],
            8
        );

        let sent = tokio::time::Instant::now();
        let never_answers = async {
            let _held = received().await;
            tokio::time::pause();
            std::future::pending::<()>().await
        };
        let silent = tokio::select! {
            silent = sink.call(&request) => silent,
            () = never_answers => unreachable!(),
        };
        assert_eq!(
            kind(&silent),
            CallbackFailureKind::Timeout,
            "{}",
            silent.result
        );
        let waited = sent.elapsed();
        assert!(
            (Duration::from_secs(795)..Duration::from_secs(796)).contains(&waited),
            "gave up after {waited:?}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_socket_call_carries_no_credential_and_is_answered() {
        use tokio::io::AsyncWriteExt;
        // WHY: macOS caps a socket path at 104 bytes.
        let dir = std::path::PathBuf::from(format!("/tmp/cs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("s");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut seen = Vec::new();
            let mut buf = [0u8; 4096];
            while !seen.windows(4).any(|w| w == b"\r\n\r\n") {
                let read = stream.read(&mut buf).await.unwrap();
                assert!(read > 0, "the request ended early");
                seen.extend_from_slice(&buf[..read]);
            }
            let body = br#"{"result":"answered"}"#;
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            stream.write_all(body).await.unwrap();
            String::from_utf8_lossy(&seen).to_ascii_lowercase()
        });
        let sink = HttpCallbackSink {
            callback_url: SOCKET_CALLBACK_URL.to_string(),
            label: path.display().to_string(),
            socket: Some(path.clone()),
            credential: Credential::fixed(None),
            timeout_override: Some(Duration::from_secs(10)),
        };
        assert_eq!(sink.describe(), path.display().to_string());
        let answered = sink.call(&request()).await;
        assert!(answered.failure.is_none(), "{}", answered.result);
        assert_eq!(answered.result, "answered");
        let head = server.await.unwrap();
        assert!(head.starts_with("post /api/mcp "), "{head}");
        assert!(!head.contains("authorization"), "{head}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_replaced_secret_is_reread_once_and_a_second_refusal_is_reported() {
        use tokio::io::AsyncWriteExt;

        for (accepted, requests) in [("new", 2), ("neither", 2)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/api/mcp", listener.local_addr().unwrap());
            let server = cairn_common::task::spawn(async move {
                let mut seen = Vec::new();
                for _ in 0..requests {
                    let (stream, _) = listener.accept().await.unwrap();
                    let (mut stream, head, _) = read_loopback_request(stream).await;
                    let token = ["old", "new"]
                        .into_iter()
                        .find(|token| head.contains(&format!("Bearer {token}\r\n")))
                        .unwrap();
                    seen.push(token);
                    let (status, body) = if token == accepted {
                        ("200 OK", r#"{"result":"answered"}"#)
                    } else {
                        ("401 Unauthorized", r#"{"result":"Invalid token"}"#)
                    };
                    stream
                        .write_all(
                            format!(
                                "HTTP/1.1 {status}\r\ncontent-type: application/json\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await
                        .unwrap();
                }
                seen
            });
            let mut sink = sink(url, Some(Duration::from_secs(10)));
            sink.credential =
                Credential::reread_with(Some("old".into()), || Some("new".to_string()));
            let outcome = sink.call(&request()).await;
            assert_eq!(server.await.unwrap(), ["old", "new"]);
            assert_eq!(outcome.failure.is_none(), accepted == "new");
            if accepted != "new" {
                assert!(
                    outcome.result.contains("Invalid token"),
                    "{}",
                    outcome.result
                );
                assert!(
                    sink.credential.replaced(&Some("new".into())).is_none(),
                    "an unchanged file earns no further request"
                );
            }
        }
    }

    fn request() -> CallbackRequest {
        CallbackRequest {
            cwd: "/tmp".into(),
            tool: "run".into(),
            payload: serde_json::json!({"commands": [{"command": "true"}]}),
            ..Default::default()
        }
    }

    async fn refused_url() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{addr}/api/mcp")
    }

    async fn serving<F>(respond: F) -> String
    where
        F: FnOnce(
                tokio::net::TcpStream,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
            + Send
            + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 64];
            let _ = stream.read(&mut buf).await;
            respond(stream).await;
        });
        format!("http://{addr}/api/mcp")
    }

    async fn outcome(url: String, timeout: Option<Duration>) -> CallbackOutcome {
        sink(url, timeout).call(&request()).await
    }

    fn kind(outcome: &CallbackOutcome) -> CallbackFailureKind {
        outcome.failure.expect("a failure").kind
    }

    #[tokio::test]
    async fn a_refusal_answered_at_200_carries_its_class() {
        use tokio::io::AsyncWriteExt;
        for (body, expected) in [
            (
                r#"{"result":"This run is no longer served.","refusal":"run_not_served"}"#,
                Some(cairn_common::protocol::RefusalClass::RunNotServed),
            ),
            (r#"{"result":"ok"}"#, None),
        ] {
            let url = serving(move |mut stream| {
                Box::pin(async move {
                    let _ = stream
                        .write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                                body.len()
                            )
                            .as_bytes(),
                        )
                        .await;
                })
            })
            .await;
            let answered = outcome(url, Some(Duration::from_secs(10))).await;
            assert!(answered.transport_ok, "{}", answered.result);
            assert_eq!(answered.refusal, expected, "{body}");
        }
    }

    #[tokio::test]
    async fn a_refused_connection_is_connect() {
        let refused = outcome(refused_url().await, None).await;
        assert_eq!(kind(&refused), CallbackFailureKind::Connect);
        assert!(!refused.transport_ok);
    }

    #[tokio::test]
    async fn a_peer_that_accepts_then_drops_is_reset() {
        let url = serving(|stream| Box::pin(async move { drop(stream) })).await;
        let dropped = outcome(url, None).await;
        assert_eq!(
            kind(&dropped),
            CallbackFailureKind::Reset,
            "{}",
            dropped.result
        );
    }

    #[tokio::test]
    async fn a_peer_that_never_answers_is_timeout() {
        let url = serving(|stream| {
            Box::pin(async move {
                std::future::pending::<()>().await;
                drop(stream);
            })
        })
        .await;
        let silent = outcome(url, Some(Duration::from_millis(100))).await;
        assert_eq!(
            kind(&silent),
            CallbackFailureKind::Timeout,
            "{}",
            silent.result
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_linger_zero_close_is_reset() {
        use std::os::fd::AsRawFd;
        let url = serving(|stream| {
            Box::pin(async move {
                let linger = libc::linger {
                    l_onoff: 1,
                    l_linger: 0,
                };
                // SAFETY: a valid socket fd and a correctly sized option value.
                unsafe {
                    libc::setsockopt(
                        stream.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_LINGER,
                        &linger as *const libc::linger as *const libc::c_void,
                        std::mem::size_of::<libc::linger>() as libc::socklen_t,
                    );
                }
                drop(stream);
            })
        })
        .await;
        let reset = outcome(url, None).await;
        assert_eq!(kind(&reset), CallbackFailureKind::Reset, "{}", reset.result);
    }

    #[tokio::test]
    async fn every_class_renders_distinctly_with_its_cause_and_elapsed() {
        let refused = outcome(refused_url().await, None).await;
        let dropped = outcome(
            serving(|stream| Box::pin(async move { drop(stream) })).await,
            None,
        )
        .await;
        let silent = outcome(
            serving(|stream| {
                Box::pin(async move {
                    std::future::pending::<()>().await;
                    drop(stream);
                })
            })
            .await,
            Some(Duration::from_millis(100)),
        )
        .await;
        let renderings = [&refused, &dropped, &silent].map(|o| o.result.clone());
        for (text, class) in renderings.iter().zip(["connect", "reset", "timeout"]) {
            if class == "connect" && !text.starts_with("Error calling Tauri:") {
                continue;
            }
            assert!(
                text.starts_with(&format!("Error calling Tauri: {class}: ")),
                "{text}"
            );
            assert!(text.contains("[after "), "{text}");
            assert!(text.contains("error sending request for url"), "{text}");
            let cause = text
                .split_once(&format!("{class}: "))
                .map(|(_, rest)| rest)
                .unwrap();
            assert!(!cause.starts_with("no further cause"), "{text}");
        }
        assert_ne!(renderings[0], renderings[1]);
        assert_ne!(renderings[1], renderings[2]);
        assert_ne!(renderings[0], renderings[2]);
    }

    #[tokio::test]
    async fn a_non_2xx_answer_is_http_status() {
        let url = serving(|mut stream| {
            Box::pin(async move {
                use tokio::io::AsyncWriteExt;
                let _ = stream
                    .write_all(
                        b"HTTP/1.1 504 Gateway Timeout\r\ncontent-length: 2\r\nconnection: close\r\n\r\nno",
                    )
                    .await;
            })
        })
        .await;
        let gateway = outcome(url, None).await;
        assert_eq!(kind(&gateway), CallbackFailureKind::HttpStatus(504));
        assert!(
            !gateway.result.contains("The runner said"),
            "{}",
            gateway.result
        );
    }

    #[tokio::test]
    async fn a_refusal_the_runner_writes_reaches_the_caller() {
        let url = serving(|mut stream| {
            Box::pin(async move {
                use tokio::io::AsyncWriteExt;
                // WHY: closing with request bytes unread resets the connection before the answer arrives.
                let mut seen = Vec::new();
                let mut buf = [0u8; 4096];
                while !seen.ends_with(b"}") {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => seen.extend_from_slice(&buf[..n]),
                    }
                }
                let body = r#"{"result":"the machine credential speaks for no run"}"#;
                let head = format!(
                    "HTTP/1.1 401 Unauthorized\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(body.as_bytes()).await;
            })
        })
        .await;
        let refused = outcome(url, None).await;
        assert_eq!(kind(&refused), CallbackFailureKind::HttpStatus(401));
        assert!(refused.result.contains("HTTP 401"), "{}", refused.result);
        assert!(
            refused
                .result
                .ends_with("The runner said: the machine credential speaks for no run"),
            "{}",
            refused.result
        );
    }

    #[tokio::test]
    async fn the_request_states_the_bound_its_socket_was_sized_from() {
        let (tx, rx) = tokio::sync::oneshot::channel::<String>();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let mut seen = String::new();
            while !seen.contains("answer_bound_ms") {
                let n = stream.read(&mut buf).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                seen.push_str(&String::from_utf8_lossy(&buf[..n]));
            }
            let _ = tx.send(seen);
        });
        let _ = outcome(
            format!("http://{addr}/api/mcp"),
            Some(Duration::from_millis(500)),
        )
        .await;
        let body = rx.await.unwrap();
        let expected = stated_answer_bound_ms(&request()).unwrap();
        assert!(
            body.contains(&format!("\"answer_bound_ms\":{expected}")),
            "{body}"
        );
    }
}
