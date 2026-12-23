use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{json, Value};

const OPENAI_API: &str = "api.openai.com";

pub const FAKE_TEXT: &str = "Hello from fake";
const FAKE_CHUNKS: [&str; 3] = ["Hello", " from", " fake"];

#[derive(Debug, Clone)]
pub enum Mode {
    Normal,
    Reply(String),
    Slow,
    Http(u16),
    Failed(&'static str),
    Disconnect,
    Tool {
        needle: &'static str,
        arguments: &'static str,
    },
    Custom {
        name: &'static str,
        input: String,
    },
    Held(Gate, Box<Mode>),
}

#[derive(Clone, Default)]
pub struct Gate(Arc<(Mutex<bool>, Condvar)>);

impl Gate {
    pub fn open(&self) {
        let (opened, changed) = &*self.0;
        *opened.lock().unwrap() = true;
        changed.notify_all();
    }

    fn wait(&self, at_most: Duration) {
        let (opened, changed) = &*self.0;
        let guard = opened.lock().unwrap();
        let _ = changed.wait_timeout_while(guard, at_most, |opened| !*opened);
    }
}

impl std::fmt::Debug for Gate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Gate")
    }
}

#[derive(Debug, Clone)]
pub struct Served {
    pub body: Value,
    pub mode: String,
    pub marker: Option<String>,
    pub input_tail: String,
    pub tools: Vec<String>,
}

#[derive(Default)]
struct State {
    queue: VecDeque<Mode>,
    marked: Vec<(String, VecDeque<Mode>)>,
    served: Vec<Served>,
    egress: Vec<String>,
    counter: usize,
    reject_auth: bool,
    websocket_overload: bool,
    split_overload_body: bool,
    openai_tls: Option<Arc<rustls::ServerConfig>>,
}

pub struct FakeResponses {
    addr: String,
    state: Arc<Mutex<State>>,
}

impl FakeResponses {
    pub fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?.to_string();
        let state = Arc::new(Mutex::new(State::default()));
        let shared = state.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let state = shared.clone();
                std::thread::spawn(move || {
                    let _ = serve(Box::<TcpStream>::new(stream), &state);
                });
            }
        });
        Ok(Self { addr, state })
    }

    pub fn base_url(&self) -> String {
        format!("http://{}/v1", self.addr)
    }

    pub fn proxy_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn queue(&self, modes: impl IntoIterator<Item = Mode>) {
        self.state.lock().unwrap().queue.extend(modes);
    }

    // WHY: Codex resends the thread's first prompt in every later request, so one marker routes the whole thread.
    pub fn queue_for(&self, marker: &str, modes: impl IntoIterator<Item = Mode>) {
        let mut state = self.state.lock().unwrap();
        match state.marked.iter_mut().find(|(known, _)| known == marker) {
            Some((_, queue)) => queue.extend(modes),
            None => state
                .marked
                .push((marker.to_string(), modes.into_iter().collect())),
        }
    }

    pub fn reject_auth(&self) {
        self.state.lock().unwrap().reject_auth = true;
    }

    pub fn overload_websocket_upgrades(&self) {
        self.state.lock().unwrap().websocket_overload = true;
    }

    pub fn split_websocket_overload_body(&self) {
        self.state.lock().unwrap().split_overload_body = true;
    }

    pub fn answer_for_openai(&self) -> Result<String, String> {
        let (tls, ca) = openai_identity()?;
        self.state.lock().unwrap().openai_tls = Some(Arc::new(tls));
        Ok(ca)
    }

    pub fn served(&self) -> Vec<Served> {
        self.state.lock().unwrap().served.clone()
    }

    pub fn egress(&self) -> Vec<String> {
        self.state.lock().unwrap().egress.clone()
    }
}

fn openai_identity() -> Result<(rustls::ServerConfig, String), String> {
    let text = |error: rcgen::Error| error.to_string();
    let ca_key = rcgen::KeyPair::generate().map_err(text)?;
    let mut ca = rcgen::CertificateParams::new(Vec::new()).map_err(text)?;
    ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_pem = ca.self_signed(&ca_key).map_err(text)?.pem();
    let issuer = rcgen::Issuer::new(ca, ca_key);
    let key = rcgen::KeyPair::generate().map_err(text)?;
    let certificate = rcgen::CertificateParams::new(vec![OPENAI_API.to_string()])
        .and_then(|params| params.signed_by(&key, &issuer))
        .map_err(text)?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|error| error.to_string())?
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        )
        .map_err(|error| error.to_string())?;
    Ok((config, ca_pem))
}

trait Duplex: Read + Write {}

impl<T: Read + Write> Duplex for T {}

struct TlsStream(rustls::StreamOwned<rustls::ServerConnection, Box<dyn Duplex>>);

impl Read for TlsStream {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(into)
    }
}

impl Write for TlsStream {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.write(data)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

// WHY: a TLS client reads a body that ends without close_notify as truncated.
impl Drop for TlsStream {
    fn drop(&mut self) {
        self.0.conn.send_close_notify();
        let _ = self.0.flush();
    }
}

fn sse(event: &str, payload: Value) -> Vec<u8> {
    let mut payload = payload;
    payload["type"] = json!(event);
    format!("event: {event}\ndata: {payload}\n\n").into_bytes()
}

fn usage() -> Value {
    json!({
        "input_tokens": 12, "input_tokens_details": {"cached_tokens": 0},
        "output_tokens": 3, "output_tokens_details": {"reasoning_tokens": 0},
        "total_tokens": 15
    })
}

fn tool_names(tools: &Value, namespace: Option<&str>, into: &mut Vec<String>) {
    for tool in tools.as_array().into_iter().flatten() {
        let name = tool
            .get("name")
            .or_else(|| tool.get("type"))
            .and_then(Value::as_str);
        match tool.get("tools") {
            Some(nested) => tool_names(nested, name, into),
            None => {
                if let Some(name) = name {
                    into.push(match namespace {
                        Some(namespace) => format!("{namespace}/{name}"),
                        None => name.to_string(),
                    });
                }
            }
        }
    }
}

fn respond(stream: &mut dyn Write, status: u16, reason: &str, body: &str) -> std::io::Result<()> {
    // WHY: the client's tungstenite reader sees only body bytes buffered with the refused upgrade's headers.
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes())?;
    stream.flush()
}

fn serve(stream: Box<dyn Duplex>, state: &Mutex<State>) -> std::io::Result<()> {
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line)?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let target = parts.next().unwrap_or_default().to_string();
    let mut content_length = 0usize;
    let mut websocket_upgrade = false;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header)? == 0 || header == "\r\n" || header == "\n" {
            break;
        }
        if let Some((name, value)) = header.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                content_length = value.trim().parse().unwrap_or(0);
            } else if name.trim().eq_ignore_ascii_case("upgrade") {
                websocket_upgrade = value.trim().eq_ignore_ascii_case("websocket");
            }
        }
    }

    let openai_tls = state.lock().unwrap().openai_tls.clone();
    if let Some(tls) = openai_tls
        .clone()
        .filter(|_| method == "CONNECT" && target == format!("{OPENAI_API}:443"))
    {
        let mut stream = reader.into_inner();
        stream.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")?;
        stream.flush()?;
        let connection = rustls::ServerConnection::new(tls).map_err(std::io::Error::other)?;
        let stream = TlsStream(rustls::StreamOwned::new(connection, stream));
        return serve(Box::new(stream), state);
    }
    if method == "CONNECT" || target.starts_with("http://") || target.starts_with("https://") {
        state
            .lock()
            .unwrap()
            .egress
            .push(format!("{method} {target}"));
        return respond(&mut reader.into_inner(), 403, "Forbidden", "");
    }

    let mut body = vec![0u8; content_length];
    reader.read_exact(&mut body)?;
    let mut stream = reader.into_inner();
    if state.lock().unwrap().reject_auth {
        state.lock().unwrap().served.push(Served {
            body: Value::Null,
            mode: format!("Unauthorized {method} {target}"),
            marker: None,
            input_tail: String::new(),
            tools: Vec::new(),
        });
        return respond(
            &mut stream,
            401,
            "Unauthorized",
            r#"{"error":{"message":"Your authentication token has expired. Please try signing in again.","type":"invalid_request_error","code":"token_expired"}}"#,
        );
    }
    if method == "GET"
        && target.trim_end_matches('/').ends_with("/responses")
        && websocket_upgrade
        && state.lock().unwrap().websocket_overload
    {
        let body = r#"{"error":{"code":"server_is_overloaded","message":"contract overload"}}"#;
        let headers = format!(
            "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 350\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len(),
        );
        let split_body = state.lock().unwrap().split_overload_body;
        if split_body {
            stream.write_all(headers.as_bytes())?;
            stream.flush()?;
            std::thread::sleep(Duration::from_secs(2));
            stream.write_all(body.as_bytes())?;
        } else {
            let response = headers + body;
            stream.write_all(response.as_bytes())?;
        }
        return stream.flush();
    }
    // WHY: Codex falls back from its WebSocket to HTTP at once on 426, but retries other refusals first.
    if openai_tls.is_some() && websocket_upgrade {
        return respond(&mut stream, 426, "Upgrade Required", "");
    }
    if method != "POST" || !target.trim_end_matches('/').ends_with("/responses") {
        return respond(
            &mut stream,
            404,
            "Not Found",
            r#"{"error":{"message":"not found"}}"#,
        );
    }

    let request: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let mut tools = Vec::new();
    tool_names(&request["tools"], None, &mut tools);
    let input = request["input"].to_string();
    let input_tail: String = {
        let chars: Vec<char> = input.chars().collect();
        chars[chars.len().saturating_sub(4000)..].iter().collect()
    };
    let text = String::from_utf8_lossy(&body);
    let (mode, n) = {
        let mut state = state.lock().unwrap();
        state.counter += 1;
        let (marker, mode) = match state
            .marked
            .iter_mut()
            .find(|(marker, _)| text.contains(marker.as_str()))
        {
            Some((marker, queue)) => (
                Some(marker.clone()),
                queue.pop_front().unwrap_or(Mode::Normal),
            ),
            None => (None, state.queue.pop_front().unwrap_or(Mode::Normal)),
        };
        state.served.push(Served {
            body: request.clone(),
            mode: format!("{mode:?}"),
            marker,
            input_tail,
            tools: tools.clone(),
        });
        (mode, state.counter)
    };
    let mode = match mode {
        Mode::Held(gate, then) => {
            gate.wait(Duration::from_secs(60));
            *then
        }
        mode => mode,
    };

    if let Mode::Http(status) = mode {
        let body = json!({"error": {"type": "server_error", "code": null,
            "message": format!("fake {status} from the contract provider")}});
        return respond(&mut stream, status, "Error", &body.to_string());
    }

    stream.write_all(
        b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\nconnection: close\r\n\r\n",
    )?;
    let response_id = format!("resp_{n}");
    let message_id = format!("msg_{n}");
    stream.write_all(&sse(
        "response.created",
        json!({"response": {"id": response_id}}),
    ))?;
    stream.flush()?;

    let message_added = || {
        sse(
            "response.output_item.added",
            json!({"output_index": 0, "item": {"type": "message", "role": "assistant",
                "id": message_id, "content": []}}),
        )
    };
    let delta = |text: &str| {
        sse(
            "response.output_text.delta",
            json!({"item_id": message_id, "output_index": 0, "content_index": 0, "delta": text}),
        )
    };
    let completed = || {
        sse(
            "response.completed",
            json!({"response": {"id": response_id, "usage": usage()}}),
        )
    };

    match mode {
        Mode::Failed(code) => {
            stream.write_all(&sse(
                "response.failed",
                json!({"response": {"id": response_id, "error": {"code": code,
                    "message": format!("fake response.failed ({code}) from the contract provider")}}}),
            ))?;
        }
        Mode::Tool { needle, arguments } => {
            let name = tools
                .iter()
                .find(|name| name.contains(needle))
                .cloned()
                .unwrap_or_else(|| format!("no-offered-tool-matching-{needle}"));
            let mut item = json!({"type": "function_call", "id": format!("fc_{n}"),
                "call_id": format!("call_{n}"), "name": name, "arguments": arguments});
            if let Some((namespace, tool)) = name.split_once('/') {
                item["namespace"] = json!(namespace);
                item["name"] = json!(tool);
            }
            let mut added = item.clone();
            added["arguments"] = json!("");
            stream.write_all(&sse(
                "response.output_item.added",
                json!({"output_index": 0, "item": added}),
            ))?;
            stream.write_all(&sse(
                "response.output_item.done",
                json!({"output_index": 0, "item": item}),
            ))?;
            stream.write_all(&completed())?;
        }
        Mode::Custom { name, input } => {
            let item = json!({"type": "custom_tool_call", "id": format!("ctc_{n}"),
                "call_id": format!("call_{n}"), "name": name, "input": input});
            let mut added = item.clone();
            added["input"] = json!("");
            stream.write_all(&sse(
                "response.output_item.added",
                json!({"output_index": 0, "item": added}),
            ))?;
            stream.write_all(&sse(
                "response.output_item.done",
                json!({"output_index": 0, "item": item}),
            ))?;
            stream.write_all(&completed())?;
        }
        Mode::Slow => {
            stream.write_all(&message_added())?;
            for tick in 0..480 {
                stream.write_all(&delta(&format!("tick{tick} ")))?;
                stream.flush()?;
                std::thread::sleep(Duration::from_millis(250));
            }
        }
        Mode::Disconnect => {
            stream.write_all(&message_added())?;
            stream.write_all(&delta(FAKE_CHUNKS[0]))?;
        }
        Mode::Normal | Mode::Http(_) | Mode::Reply(_) | Mode::Held(..) => {
            let (chunks, full): (Vec<&str>, &str) = match &mode {
                Mode::Reply(reply) => (vec![reply.as_str()], reply.as_str()),
                _ => (FAKE_CHUNKS.to_vec(), FAKE_TEXT),
            };
            stream.write_all(&message_added())?;
            for chunk in chunks {
                stream.write_all(&delta(chunk))?;
            }
            stream.write_all(&sse(
                "response.output_item.done",
                json!({"output_index": 0, "item": {"type": "message", "role": "assistant",
                    "id": message_id, "content": [{"type": "output_text", "text": full,
                    "annotations": []}]}}),
            ))?;
            stream.write_all(&completed())?;
        }
    }
    stream.flush()
}
