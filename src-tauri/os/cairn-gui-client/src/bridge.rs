mod sign_in_return;

use std::collections::{HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use crate::approval::Approvals;
use crate::{ActiveBundle, Error, GuiClient, GuiSocket, InvokeResponse, LocalCommands};
use async_trait::async_trait;
use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use cairn_common::operator_floor::{
    may_need_signature, page_approvals, remote_page_exceptions, REMOTE_CLIENT_COMMANDS,
};
use cairn_common::preview_shell;
use cairn_common::remote_gui::{DeviceStatus, SIGN_IN_RETURN};
use futures::{SinkExt, StreamExt};
use rand::RngCore;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message as UpstreamMessage;

pub const SUBPROTOCOL: &str = "cairn-gui.v1";
pub const CODE_TTL: Duration = Duration::from_secs(60);
const MAX_BODY: usize = cairn_common::remote_gui::MAX_DESKTOP_INVOKE_BYTES;
const CURSOR_TABLE_CAPACITY: usize = 1024;
const MAX_SESSIONS: usize = 8;
const MAX_CODES: usize = 8;
const MAX_VISIBLE_IDS: usize = 256;
const MAX_ID_LEN: usize = 128;
const CSRF_HEADER: &str = "x-cairn-csrf";
const CODE_PREFIX: &str = "open-";
const VOICE_EVENT: &str = "voice-event";
const AUTHORIZE_CAPTURE: &str = "voice_authorize_capture";

#[async_trait]
pub trait Upstream: Send + Sync {
    async fn invoke(&self, command: &str, args: &Value) -> Result<InvokeResponse, Error>;
    async fn ask(&self, command: &str, args: &Value) -> Result<InvokeResponse, Error>;
    async fn events(&self, resume: Option<&str>) -> Result<Box<dyn UpstreamEvents>, Error>;
}

#[async_trait]
pub trait UpstreamEvents: Send {
    async fn next(&mut self) -> Option<String>;
    async fn send(&mut self, text: String) -> bool;
}

struct SocketEvents(GuiSocket);

#[async_trait]
impl UpstreamEvents for SocketEvents {
    async fn next(&mut self) -> Option<String> {
        loop {
            match self.0.next().await {
                Some(Ok(UpstreamMessage::Text(text))) => return Some(text.as_str().to_owned()),
                Some(Ok(UpstreamMessage::Ping(payload))) => {
                    let _ = self.0.send(UpstreamMessage::Pong(payload)).await;
                }
                Some(Ok(UpstreamMessage::Close(_))) | Some(Err(_)) | None => return None,
                Some(Ok(_)) => {}
            }
        }
    }

    async fn send(&mut self, text: String) -> bool {
        self.0.send(UpstreamMessage::text(text)).await.is_ok()
    }
}

#[async_trait]
impl Upstream for GuiClient {
    async fn invoke(&self, command: &str, args: &Value) -> Result<InvokeResponse, Error> {
        GuiClient::invoke(self, command, args).await
    }

    async fn ask(&self, command: &str, args: &Value) -> Result<InvokeResponse, Error> {
        GuiClient::ask(self, command, args).await
    }

    async fn events(&self, resume: Option<&str>) -> Result<Box<dyn UpstreamEvents>, Error> {
        let socket = GuiClient::events(self, resume).await?;
        Ok(Box::new(SocketEvents(socket)))
    }
}

pub struct Dead;

#[async_trait]
impl Upstream for Dead {
    async fn invoke(&self, _: &str, _: &Value) -> Result<InvokeResponse, Error> {
        Err(Error::DeviceKeyChanged)
    }

    async fn ask(&self, _: &str, _: &Value) -> Result<InvokeResponse, Error> {
        Err(Error::DeviceKeyChanged)
    }

    async fn events(&self, _: Option<&str>) -> Result<Box<dyn UpstreamEvents>, Error> {
        Err(Error::DeviceKeyChanged)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkState {
    Connected,
    Reconnecting,
    Offline,
    Revoked,
}

impl LinkState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Connected => "connected",
            Self::Reconnecting => "reconnecting",
            Self::Offline => "offline",
            Self::Revoked => "revoked",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    Unreachable,
    PinChanged,
    Expired,
    Revoked,
    KeyUnusable,
    ClientTooOld,
}

impl Cause {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unreachable => "unreachable",
            Self::PinChanged => "pinChanged",
            Self::Expired => "expired",
            Self::Revoked => "revoked",
            Self::KeyUnusable => "keyUnusable",
            Self::ClientTooOld => "clientTooOld",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkReport {
    pub state: LinkState,
    pub cause: Option<Cause>,
    pub reason: Option<String>,
}

impl LinkReport {
    pub fn connected() -> Self {
        Self {
            state: LinkState::Connected,
            cause: None,
            reason: None,
        }
    }
}

impl From<&Error> for LinkReport {
    fn from(error: &Error) -> Self {
        let (state, cause, reason) = match error {
            Error::Revoked => (
                LinkState::Revoked,
                Some(Cause::Revoked),
                "its access was revoked on the runner".into(),
            ),
            Error::Expired => (LinkState::Revoked, Some(Cause::Expired), error.to_string()),
            Error::DeviceKeyChanged => (
                LinkState::Revoked,
                Some(Cause::KeyUnusable),
                "its device key changed".into(),
            ),
            Error::MissingHostFacts | Error::ExecutorHost => {
                (LinkState::Revoked, Some(Cause::Revoked), error.to_string())
            }
            Error::Key(error) => (
                LinkState::Offline,
                Some(Cause::KeyUnusable),
                error.to_string(),
            ),
            Error::Offline(offline) => (
                LinkState::Offline,
                Some(if offline.refused_pin.is_some() {
                    Cause::PinChanged
                } else {
                    Cause::Unreachable
                }),
                offline.to_string(),
            ),
            Error::IncompatibleBundle(_) => (
                LinkState::Offline,
                Some(Cause::ClientTooOld),
                error.to_string(),
            ),
            other => (LinkState::Offline, None, other.to_string()),
        };
        Self {
            state,
            cause,
            reason: Some(reason),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Device {
    pub display_name: String,
    pub enrollment_id: String,
    pub key_backing: String,
}

pub struct Config {
    pub upstream: Arc<dyn Upstream>,
    pub approvals: Option<Arc<Approvals>>,
    pub local: Option<Arc<dyn LocalCommands>>,
    pub device: Device,
    pub bundle: Option<ActiveBundle>,
    pub link: LinkReport,
    pub status: Option<DeviceStatus>,
    pub code_ttl: Duration,
    pub preferred_port: Option<u16>,
}

struct PendingCode {
    expires: Instant,
    file: Option<PathBuf>,
}

impl PendingCode {
    fn discard(self) {
        if let Some(file) = self.file {
            let _ = std::fs::remove_file(file);
        }
    }
}

#[derive(Clone)]
struct Session {
    cookie: String,
    csrf: String,
}

struct CursorTable {
    next: u64,
    entries: VecDeque<(u64, String)>,
}

impl CursorTable {
    fn record(&mut self, cursor: String) -> u64 {
        self.next += 1;
        self.entries.push_back((self.next, cursor));
        if self.entries.len() > CURSOR_TABLE_CAPACITY {
            self.entries.pop_front();
        }
        self.next
    }

    fn resolve(&self, watermark: u64) -> Option<String> {
        self.entries
            .iter()
            .find(|(n, _)| *n == watermark)
            .map(|(_, cursor)| cursor.clone())
    }
}

struct Inner {
    returns: sign_in_return::Returns,
    host: String,
    origin: String,
    cookie_name: String,
    code_ttl: Duration,
    upstream: Arc<dyn Upstream>,
    approvals: Option<Arc<Approvals>>,
    local: Option<Arc<dyn LocalCommands>>,
    device: Device,
    bundle: RwLock<Option<ActiveBundle>>,
    link: RwLock<LinkReport>,
    status: RwLock<Option<DeviceStatus>>,
    codes: Mutex<HashMap<String, PendingCode>>,
    sessions: Mutex<Vec<Session>>,
    epoch: String,
    cursors: Mutex<CursorTable>,
    activity: Mutex<Instant>,
    sockets: AtomicUsize,
}

fn token() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

fn same(left: &str, right: &str) -> bool {
    left.len() == right.len()
        && left
            .bytes()
            .zip(right.bytes())
            .fold(0u8, |diff, (a, b)| diff | (a ^ b))
            == 0
}

fn json_response(status: StatusCode, body: Value) -> Response {
    let mut response = Response::new(Body::from(body.to_string()));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn refusal(status: StatusCode, message: &str) -> Response {
    json_response(status, json!({ "error": message }))
}

impl Inner {
    fn touch(&self) {
        *self.activity.lock().unwrap() = Instant::now();
    }

    fn set_link(&self, link: LinkReport) {
        *self.link.write().unwrap() = link;
    }

    fn session(&self, headers: &HeaderMap) -> Option<Session> {
        let sessions = self.sessions.lock().unwrap();
        headers
            .get_all(header::COOKIE)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .filter(|(name, _)| *name == self.cookie_name)
            .find_map(|(_, value)| {
                sessions
                    .iter()
                    .find(|session| same(&session.cookie, value))
                    .cloned()
            })
    }

    #[allow(clippy::result_large_err)]
    fn page_call(&self, headers: &HeaderMap) -> Result<(), Response> {
        let session = self
            .session(headers)
            .ok_or_else(|| refusal(StatusCode::UNAUTHORIZED, "no session"))?;
        headers
            .get(CSRF_HEADER)
            .and_then(|value| value.to_str().ok())
            .filter(|value| same(value, &session.csrf))
            .map(|_| ())
            .ok_or_else(|| refusal(StatusCode::FORBIDDEN, "missing or wrong CSRF token"))
    }

    fn mint_session(&self) -> Session {
        let session = Session {
            cookie: token(),
            csrf: token(),
        };
        let mut sessions = self.sessions.lock().unwrap();
        sessions.push(session.clone());
        if sessions.len() > MAX_SESSIONS {
            sessions.remove(0);
        }
        session
    }

    fn redeem(&self, code: &str) -> Option<Session> {
        let pending = self.codes.lock().unwrap().remove(code)?;
        let live = pending.expires > Instant::now();
        pending.discard();
        live.then(|| self.mint_session())
    }

    fn sweep(&self) {
        let now = Instant::now();
        let mut codes = self.codes.lock().unwrap();
        let expired: Vec<String> = codes
            .iter()
            .filter(|(_, pending)| pending.expires <= now)
            .map(|(code, _)| code.clone())
            .collect();
        for code in expired {
            if let Some(pending) = codes.remove(&code) {
                pending.discard();
            }
        }
    }

    fn issue_code(&self, file: Option<PathBuf>, code: String) {
        self.touch();
        self.sweep();
        let mut codes = self.codes.lock().unwrap();
        if codes.len() >= MAX_CODES {
            let oldest = codes
                .iter()
                .min_by_key(|(_, pending)| pending.expires)
                .map(|(code, _)| code.clone());
            if let Some(pending) = oldest.and_then(|code| codes.remove(&code)) {
                pending.discard();
            }
        }
        codes.insert(
            code,
            PendingCode {
                expires: Instant::now() + self.code_ttl,
                file,
            },
        );
    }

    fn bootstrap_url(&self, code: &str) -> String {
        format!("{}/_cairn/bootstrap?code={code}", self.origin)
    }

    fn issue_url(&self) -> String {
        let code = token();
        let url = self.bootstrap_url(&code);
        self.issue_code(None, code);
        url
    }

    #[cfg(unix)]
    fn issue_open_file(&self, root: &Path) -> io::Result<PathBuf> {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let code = token();
        let path = root.join(format!(
            "{CODE_PREFIX}{}.html",
            token().chars().take(22).collect::<String>()
        ));
        let page = format!(
            "<!doctype html><meta charset=utf-8><title>Cairn</title><script>location.replace(\"{}\")</script>\n",
            self.bootstrap_url(&code)
        );
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        file.write_all(page.as_bytes())?;
        self.issue_code(Some(path.clone()), code);
        Ok(path)
    }

    fn acts_as_desktop(&self) -> bool {
        self.status
            .read()
            .unwrap()
            .is_some_and(|status| status.acts_as_desktop)
    }

    fn failure(&self, error: Error) -> Response {
        let link = LinkReport::from(&error);
        self.set_link(link.clone());
        let status = match link.state {
            LinkState::Revoked => StatusCode::FORBIDDEN,
            LinkState::Offline if matches!(error, Error::Offline(_)) => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            _ => StatusCode::BAD_GATEWAY,
        };
        refusal(status, link.reason.as_deref().unwrap_or_default())
    }

    fn resume(&self, query: Option<&str>) -> (Option<String>, bool) {
        let param = |name: &str| {
            query.and_then(|query| {
                url::form_urlencoded::parse(query.as_bytes())
                    .find(|(key, _)| key == name)
                    .map(|(_, value)| value.into_owned())
            })
        };
        let Some(epoch) = param("epoch") else {
            return (None, false);
        };
        let cursor = (epoch == self.epoch)
            .then(|| param("watermark")?.parse::<u64>().ok())
            .flatten()
            .and_then(|n| self.cursors.lock().unwrap().resolve(n));
        let gap = cursor.is_none();
        (cursor, gap)
    }

    fn local_commands(&self) -> &[&'static str] {
        self.local.as_deref().map_or(&[], LocalCommands::commands)
    }

    fn translate(&self, text: &str, forced_gap: &mut bool) -> Option<String> {
        let Ok(mut frame) = serde_json::from_str::<Value>(text) else {
            return Some(text.to_owned());
        };
        let event = frame
            .get("event")
            .and_then(Value::as_str)
            .map(str::to_owned);
        // WHY: a runner's own voice service is not the one this window dictates to.
        if event.as_deref() == Some(VOICE_EVENT) {
            return None;
        }
        let Some(payload) = frame.get_mut("payload").and_then(Value::as_object_mut) else {
            return Some(text.to_owned());
        };
        let cursor = payload
            .remove("cursor")
            .and_then(|cursor| cursor.as_str().map(str::to_owned));
        match event.as_deref() {
            Some("low-data-v1") => {
                let watermark =
                    cursor.map_or(0, |cursor| self.cursors.lock().unwrap().record(cursor));
                let gap = payload.get("gap").and_then(Value::as_bool).unwrap_or(true);
                payload.insert("epoch".into(), json!(self.epoch));
                payload.insert("watermark".into(), json!(watermark));
                payload.insert("gap".into(), json!(gap || std::mem::take(forced_gap)));
            }
            Some("db-change-batch") => {
                if let Some(cursor) = cursor {
                    let watermark = self.cursors.lock().unwrap().record(cursor);
                    payload.insert("watermark".into(), json!(watermark));
                }
            }
            _ => {
                if let Some(cursor) = cursor {
                    payload.insert("cursor".into(), json!(cursor));
                }
                return Some(text.to_owned());
            }
        }
        Some(frame.to_string())
    }
}

#[derive(Clone)]
pub struct Bridge(Arc<Inner>);

impl Bridge {
    pub async fn bind(config: Config) -> io::Result<(Self, TcpListener)> {
        let listener = bind_loopback(config.preferred_port).await?;
        let port = listener.local_addr()?.port();
        let inner = Inner {
            returns: Default::default(),
            host: format!("127.0.0.1:{port}"),
            origin: format!("http://127.0.0.1:{port}"),
            cookie_name: format!("cairn_gui_{port}"),
            code_ttl: config.code_ttl,
            upstream: config.upstream,
            approvals: config.approvals,
            local: config.local,
            device: config.device,
            bundle: RwLock::new(config.bundle),
            link: RwLock::new(config.link),
            status: RwLock::new(config.status),
            codes: Mutex::default(),
            sessions: Mutex::default(),
            epoch: token(),
            cursors: Mutex::new(CursorTable {
                next: 0,
                entries: VecDeque::new(),
            }),
            activity: Mutex::new(Instant::now()),
            sockets: AtomicUsize::new(0),
        };
        Ok((Self(Arc::new(inner)), listener))
    }

    pub fn origin(&self) -> &str {
        &self.0.origin
    }

    pub fn issue_url(&self) -> String {
        self.0.issue_url()
    }

    #[cfg(unix)]
    pub fn issue_open_file(&self, root: &Path) -> io::Result<PathBuf> {
        self.0.issue_open_file(root)
    }

    pub fn set_bundle(&self, bundle: ActiveBundle) {
        *self.0.bundle.write().unwrap() = Some(bundle);
    }

    pub fn note(&self, error: &Error) {
        self.0.set_link(LinkReport::from(error));
    }

    pub fn connected(&self) {
        self.0.set_link(LinkReport::connected());
    }

    pub fn set_status(&self, status: DeviceStatus) {
        *self.0.status.write().unwrap() = Some(status);
    }

    pub fn link(&self) -> LinkReport {
        self.0.link.read().unwrap().clone()
    }

    pub fn status(&self) -> Option<DeviceStatus> {
        *self.0.status.read().unwrap()
    }

    pub fn idle_for(&self) -> Duration {
        if self.0.sockets.load(Ordering::SeqCst) > 0 {
            return Duration::ZERO;
        }
        self.0.activity.lock().unwrap().elapsed()
    }

    pub fn sweep(&self) {
        self.0.sweep();
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/_cairn/bootstrap", get(bootstrap))
            .route("/_cairn/session", get(session))
            .route("/_cairn/invoke", axum::routing::post(invoke))
            .route("/_cairn/events", get(events))
            .route(preview_shell::PATH, get(previews_shell))
            .route(SIGN_IN_RETURN, get(sign_in_return::arrive))
            .route(
                "/_cairn/sign-in-return",
                axum::routing::post(sign_in_return::take),
            )
            .fallback(get(assets))
            .layer(middleware::from_fn_with_state(self.0.clone(), boundary))
            .with_state(self.0.clone())
    }

    pub async fn serve(self, listener: TcpListener) -> io::Result<()> {
        axum::serve(listener, self.router()).await
    }
}

async fn bind_loopback(preferred: Option<u16>) -> io::Result<TcpListener> {
    if let Some(port) = preferred.filter(|port| *port != 0) {
        match TcpListener::bind(("127.0.0.1", port)).await {
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::AddrInUse | io::ErrorKind::PermissionDenied
                ) => {}
            bound => return bound,
        }
    }
    TcpListener::bind(("127.0.0.1", 0)).await
}

pub fn remove_stale_open_files(root: &Path) {
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(CODE_PREFIX) && name.ends_with(".html") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

async fn boundary(State(inner): State<Arc<Inner>>, request: Request, next: Next) -> Response {
    inner.touch();
    let headers = request.headers();
    let mut hosts = headers.get_all(header::HOST).iter();
    let host_ok = matches!(
        (hosts.next(), hosts.next()),
        (Some(host), None) if host.as_bytes() == inner.host.as_bytes()
    );
    if !host_ok {
        return refusal(StatusCode::MISDIRECTED_REQUEST, "unexpected Host");
    }
    if request.method() == Method::OPTIONS {
        return refusal(StatusCode::METHOD_NOT_ALLOWED, "no cross-origin access");
    }
    if request.method() != Method::GET || headers.contains_key(header::UPGRADE) {
        let mut origins = headers.get_all(header::ORIGIN).iter();
        let origin_ok = matches!(
            (origins.next(), origins.next()),
            (Some(origin), None) if origin.as_bytes() == inner.origin.as_bytes()
        );
        if !origin_ok {
            return refusal(StatusCode::FORBIDDEN, "unexpected Origin");
        }
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    response
}

async fn bootstrap(State(inner): State<Arc<Inner>>, uri: Uri) -> Response {
    let code = uri.query().and_then(|query| {
        url::form_urlencoded::parse(query.as_bytes())
            .find(|(key, _)| key == "code")
            .map(|(_, value)| value.into_owned())
    });
    let Some(session) = code.and_then(|code| inner.redeem(&code)) else {
        return refusal(
            StatusCode::FORBIDDEN,
            "this sign-in link was used or has expired",
        );
    };
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::SEE_OTHER;
    response
        .headers_mut()
        .insert(header::LOCATION, HeaderValue::from_static("/"));
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    if let Ok(cookie) = HeaderValue::from_str(&format!(
        "{}={}; HttpOnly; SameSite=Strict; Path=/",
        inner.cookie_name, session.cookie
    )) {
        response.headers_mut().insert(header::SET_COOKIE, cookie);
    }
    response
}

async fn session(State(inner): State<Arc<Inner>>, request: Request) -> Response {
    let Some(session) = inner.session(request.headers()) else {
        return refusal(StatusCode::UNAUTHORIZED, "no session");
    };
    let link = inner.link.read().unwrap().clone();
    let status = *inner.status.read().unwrap();
    let bundle = inner
        .bundle
        .read()
        .unwrap()
        .as_ref()
        .map(|bundle| bundle.manifest.bundle.clone());
    let commands: Vec<&str> = REMOTE_CLIENT_COMMANDS
        .iter()
        .map(|(name, ..)| *name)
        .chain(inner.approvals.iter().flat_map(|_| page_approvals()))
        .chain(inner.local_commands().iter().copied())
        .collect();
    let acts_as_desktop = inner.acts_as_desktop();
    let refusals: serde_json::Map<String, Value> = remote_page_exceptions()
        .filter(|(command, _)| acts_as_desktop && !inner.local_commands().contains(command))
        .map(|(command, reason)| (command.to_owned(), json!(reason)))
        .collect();
    let mut body = json!({
        "mode": "remoteGui",
        "capabilities": {
            "commands": commands,
            "planConfirm": true,
            "actsAsDesktop": acts_as_desktop,
            "dictation": inner.local_commands().contains(&AUTHORIZE_CAPTURE),
            "refusals": refusals,
        },
        "csrf": session.csrf,
        "device": {
            "displayName": inner.device.display_name,
            "enrollmentId": inner.device.enrollment_id,
            "keyBacking": inner.device.key_backing,
        },
        "state": link.state.as_str(),
        "cause": link.cause.map(Cause::as_str),
        "expiresAt": status.map(|status| status.expires_at),
        "lastActive": status.map(|status| status.last_active),
        "bundle": bundle,
    });
    if let Some(reason) = link.reason {
        body["reason"] = json!(reason);
    }
    json_response(StatusCode::OK, body)
}

fn command_allowed(command: &str) -> bool {
    REMOTE_CLIENT_COMMANDS
        .iter()
        .any(|(name, ..)| *name == command)
}

fn relay(reply: InvokeResponse) -> Response {
    let mut response = Response::new(Body::from(reply.body));
    *response.status_mut() = StatusCode::from_u16(reply.status).unwrap_or(StatusCode::BAD_GATEWAY);
    let headers = response.headers_mut();
    for (name, value) in [
        (header::CONTENT_TYPE, reply.content_type),
        (header::CONTENT_ENCODING, reply.content_encoding),
    ] {
        if let Some(value) = value.and_then(|value| HeaderValue::from_str(&value).ok()) {
            headers.insert(name, value);
        }
    }
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn invoke(State(inner): State<Arc<Inner>>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    if let Err(refused) = inner.page_call(&parts.headers) {
        return refused;
    }
    let Ok(bytes) = axum::body::to_bytes(body, MAX_BODY).await else {
        return refusal(StatusCode::PAYLOAD_TOO_LARGE, "request body is too large");
    };
    #[derive(Deserialize)]
    struct Call {
        command: String,
        #[serde(default)]
        args: Value,
    }
    let Ok(call) = serde_json::from_slice::<Call>(&bytes) else {
        return refusal(StatusCode::BAD_REQUEST, "expected {command, args}");
    };
    let args = if call.args.is_null() {
        json!({})
    } else {
        call.args
    };
    if let Some(local) = &inner.local {
        if local.commands().contains(&call.command.as_str()) {
            return relay(local.invoke(&call.command, args).await);
        }
    }
    let approvals = if inner.acts_as_desktop() {
        if let Some((_, reason)) =
            remote_page_exceptions().find(|(command, _)| *command == call.command)
        {
            return refusal(
                StatusCode::FORBIDDEN,
                &format!(
                    "{} is not available in a remote window: {reason}",
                    call.command
                ),
            );
        }
        inner
            .approvals
            .as_ref()
            .filter(|_| may_need_signature(&call.command, &args))
    } else {
        let approvals = inner
            .approvals
            .as_ref()
            .filter(|_| page_approvals().any(|name| name == call.command));
        if approvals.is_none() && !command_allowed(&call.command) {
            return refusal(
                StatusCode::FORBIDDEN,
                &format!("{} is not available from a remote GUI", call.command),
            );
        }
        approvals
    };
    let reply = match approvals {
        Some(approvals) => approvals.run(&call.command, args).await,
        None => inner.upstream.invoke(&call.command, &args).await,
    };
    match reply {
        Ok(reply) => {
            inner.set_link(LinkReport::connected());
            relay(reply)
        }
        Err(error) => inner.failure(error),
    }
}

fn offers_subprotocols(headers: &HeaderMap, csrf: &str) -> bool {
    let offered: Vec<&str> = headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .collect();
    offered.contains(&SUBPROTOCOL)
        && offered.iter().any(|protocol| {
            protocol
                .strip_prefix("csrf.")
                .is_some_and(|token| same(token, csrf))
        })
}

struct SocketGuard(Arc<Inner>);

impl SocketGuard {
    fn new(inner: Arc<Inner>) -> Self {
        inner.sockets.fetch_add(1, Ordering::SeqCst);
        Self(inner)
    }
}

impl Drop for SocketGuard {
    fn drop(&mut self) {
        self.0.sockets.fetch_sub(1, Ordering::SeqCst);
        self.0.touch();
    }
}

async fn events(State(inner): State<Arc<Inner>>, request: Request) -> Response {
    let (mut parts, _) = request.into_parts();
    let Some(session) = inner.session(&parts.headers) else {
        return refusal(StatusCode::UNAUTHORIZED, "no session");
    };
    if !offers_subprotocols(&parts.headers, &session.csrf) {
        return refusal(StatusCode::FORBIDDEN, "missing subprotocol or CSRF token");
    }
    let (resume, forced_gap) = inner.resume(parts.uri.query());
    let Ok(upgrade) = WebSocketUpgrade::from_request_parts(&mut parts, &()).await else {
        return refusal(StatusCode::BAD_REQUEST, "expected a WebSocket upgrade");
    };
    let upstream = match inner.upstream.events(resume.as_deref()).await {
        Ok(upstream) => {
            inner.set_link(LinkReport::connected());
            upstream
        }
        Err(error) => return inner.failure(error),
    };
    let guard = SocketGuard::new(inner.clone());
    upgrade
        .protocols([SUBPROTOCOL])
        .on_upgrade(move |socket| pump(inner, socket, upstream, forced_gap, guard))
}

fn visibility_frame(text: &str) -> Option<String> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct Visible {
        revision: u64,
        session_ids: Vec<String>,
        terminal_ids: Vec<String>,
    }
    let visible: Visible = serde_json::from_str(text).ok()?;
    let within = |ids: &[String]| {
        ids.len() <= MAX_VISIBLE_IDS && ids.iter().all(|id| id.len() <= MAX_ID_LEN)
    };
    (within(&visible.session_ids) && within(&visible.terminal_ids)).then(|| {
        json!({
            "revision": visible.revision,
            "sessionIds": visible.session_ids,
            "terminalIds": visible.terminal_ids,
        })
        .to_string()
    })
}

async fn local_event(events: &mut Option<broadcast::Receiver<String>>) -> String {
    if let Some(events) = events {
        loop {
            match events.recv().await {
                Ok(frame) => return frame,
                Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    }
    std::future::pending().await
}

async fn pump(
    inner: Arc<Inner>,
    mut socket: WebSocket,
    mut upstream: Box<dyn UpstreamEvents>,
    mut forced_gap: bool,
    _guard: SocketGuard,
) {
    let mut upstream_closed = false;
    let mut local = inner.local.as_ref().map(|local| local.events());
    // WHY: the page drops a connection whose first frame is not the runner's opening one.
    let mut opened = false;
    loop {
        tokio::select! {
            frame = local_event(&mut local), if opened => {
                if socket.send(Message::Text(frame.into())).await.is_err() {
                    break;
                }
            }
            frame = upstream.next() => {
                let Some(text) = frame else {
                    upstream_closed = true;
                    break;
                };
                let Some(out) = inner.translate(&text, &mut forced_gap) else {
                    continue;
                };
                if socket.send(Message::Text(out.into())).await.is_err() {
                    break;
                }
                opened = true;
            }
            message = socket.recv() => match message {
                Some(Ok(Message::Text(text))) => {
                    if let Some(frame) = visibility_frame(text.as_str()) {
                        if !upstream.send(frame).await {
                            upstream_closed = true;
                            break;
                        }
                    }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                Some(Ok(_)) => {}
            }
        }
    }
    if upstream_closed {
        let mut link = inner.link.write().unwrap();
        if link.state == LinkState::Connected {
            link.state = LinkState::Reconnecting;
        }
    }
    let _ = socket.close().await;
}

// WHY: the shell carries no data and its policy forces an opaque origin, so it needs no session.
async fn previews_shell() -> Response {
    (preview_shell::HEADERS, preview_shell::document()).into_response()
}

fn content_type(path: &str) -> &'static str {
    match path.rsplit_once('.').map(|(_, extension)| extension) {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("json" | "map") => "application/json",
        Some("svg") => "image/svg+xml",
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("webp") => "image/webp",
        Some("ico") => "image/x-icon",
        Some("woff2") => "font/woff2",
        Some("woff") => "font/woff",
        Some("wasm") => "application/wasm",
        Some("txt") => "text/plain; charset=utf-8",
        _ => "application/octet-stream",
    }
}

async fn assets(State(inner): State<Arc<Inner>>, uri: Uri, headers: HeaderMap) -> Response {
    let path = uri.path();
    if path.starts_with("/_cairn/") {
        return refusal(StatusCode::NOT_FOUND, "not found");
    }
    let Some(bundle) = inner.bundle.read().unwrap().clone() else {
        return refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "no GUI bundle is installed",
        );
    };
    let relative = path.trim_start_matches('/');
    let entry = bundle.manifest.entry.clone();
    let lookup = if relative.is_empty() {
        entry.as_str()
    } else {
        relative
    };
    let (asset, file) = match bundle.resolve(lookup) {
        Some((asset, file)) => (asset.clone(), file),
        None if !relative
            .rsplit('/')
            .next()
            .unwrap_or_default()
            .contains('.') =>
        {
            match bundle.resolve(&entry) {
                Some((asset, file)) => (asset.clone(), file),
                None => return refusal(StatusCode::NOT_FOUND, "not found"),
            }
        }
        None => return refusal(StatusCode::NOT_FOUND, "not found"),
    };
    let etag = format!("\"{}\"", asset.sha256);
    let cache = if asset.path != entry && asset.immutable {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    let mut response = if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == etag)
    {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NOT_MODIFIED;
        response
    } else {
        match tokio::fs::read(&file).await {
            Ok(bytes) => {
                let mut response = Response::new(Body::from(bytes));
                response.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static(content_type(&asset.path)),
                );
                response
            }
            Err(_) => return refusal(StatusCode::NOT_FOUND, "not found"),
        }
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    if let Ok(etag) = HeaderValue::from_str(&etag) {
        response.headers_mut().insert(header::ETAG, etag);
    }
    response
}

#[cfg(test)]
mod tests {
    mod box_setup;
    mod sign_in_return;

    use super::*;
    use crate::approval::{Approver, Decision, Prompt};
    use crate::BundleCache;
    use axum::body::Bytes;
    use cairn_common::remote_gui::{
        bundle_digest, Asset, Manifest, Protocol, ENTRY, GUI_PROTOCOL, MANIFEST_VERSION, MIN_BRIDGE,
    };
    use sha2::{Digest, Sha256};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio_tungstenite::tungstenite::handshake::client::generate_key;

    #[derive(Default)]
    struct Fake {
        invoked: Mutex<Vec<String>>,
        resumes: Mutex<Vec<Option<String>>>,
        scripts: Mutex<VecDeque<Vec<String>>>,
        sent: Arc<Mutex<Vec<String>>>,
    }

    struct FakeEvents {
        frames: VecDeque<String>,
        sent: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl UpstreamEvents for FakeEvents {
        async fn next(&mut self) -> Option<String> {
            match self.frames.pop_front() {
                Some(frame) => Some(frame),
                None => std::future::pending().await,
            }
        }

        async fn send(&mut self, text: String) -> bool {
            self.sent.lock().unwrap().push(text);
            true
        }
    }

    #[async_trait]
    impl Upstream for Fake {
        async fn ask(&self, command: &str, args: &Value) -> Result<InvokeResponse, Error> {
            self.invoke(command, args).await
        }

        async fn invoke(&self, command: &str, _: &Value) -> Result<InvokeResponse, Error> {
            self.invoked.lock().unwrap().push(command.to_owned());
            Ok(InvokeResponse {
                status: 200,
                content_type: Some("application/json".into()),
                content_encoding: Some("gzip".into()),
                body: Bytes::from_static(b"[]"),
            })
        }

        async fn events(&self, resume: Option<&str>) -> Result<Box<dyn UpstreamEvents>, Error> {
            self.resumes.lock().unwrap().push(resume.map(str::to_owned));
            let frames = self.scripts.lock().unwrap().pop_front().unwrap_or_default();
            Ok(Box::new(FakeEvents {
                frames: frames.into(),
                sent: self.sent.clone(),
            }))
        }
    }

    struct Reply {
        status: u16,
        headers: Vec<(String, String)>,
        body: String,
    }

    impl Reply {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        }
    }

    struct Rig {
        port: u16,
        bridge: Bridge,
        fake: Arc<Fake>,
        root: tempfile::TempDir,
    }

    fn sha(bytes: &[u8]) -> String {
        format!("{:x}", Sha256::digest(bytes))
    }

    async fn bundle(root: &Path) -> ActiveBundle {
        let files: [(&str, &[u8], bool); 2] = [
            (ENTRY, b"<html>app</html>", false),
            ("assets/app.js", b"console.log(1)", true),
        ];
        let assets: Vec<Asset> = files
            .iter()
            .map(|(path, bytes, immutable)| Asset {
                path: (*path).into(),
                sha256: sha(bytes),
                length: bytes.len() as u64,
                immutable: *immutable,
            })
            .collect();
        let protocol = Protocol {
            gui: GUI_PROTOCOL,
            min_bridge: MIN_BRIDGE,
        };
        let manifest = Manifest {
            version: MANIFEST_VERSION,
            bundle: bundle_digest(protocol, ENTRY, &assets),
            protocol,
            entry: ENTRY.into(),
            assets,
        };
        let dir = root.join("bundles").join(&manifest.bundle);
        std::fs::create_dir_all(dir.join("assets")).unwrap();
        std::fs::write(
            dir.join("manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        for (_, bytes, _) in files {
            std::fs::write(dir.join("assets").join(sha(bytes)), bytes).unwrap();
        }
        BundleCache::new(root.join("bundles"))
            .adopt(&manifest.bundle)
            .await
            .unwrap()
    }

    async fn rig_with(upstream: Option<Arc<dyn Upstream>>, ttl: Duration) -> Rig {
        rig_signing(upstream, None, ttl).await
    }

    async fn rig_signing(
        upstream: Option<Arc<dyn Upstream>>,
        approver: Option<Arc<dyn Approver>>,
        ttl: Duration,
    ) -> Rig {
        rig_serving(upstream, approver, None, ttl).await
    }

    async fn rig_serving(
        upstream: Option<Arc<dyn Upstream>>,
        approver: Option<Arc<dyn Approver>>,
        local: Option<Arc<dyn LocalCommands>>,
        ttl: Duration,
    ) -> Rig {
        let root = tempfile::tempdir().unwrap();
        let fake = Arc::new(Fake::default());
        let (bridge, listener) = Bridge::bind(Config {
            upstream: upstream.unwrap_or_else(|| fake.clone()),
            approvals: approver.map(|approver| {
                Arc::new(Approvals::new(
                    fake.clone(),
                    approver,
                    "enrollment-1".into(),
                ))
            }),
            local,
            device: Device {
                display_name: "tablet".into(),
                enrollment_id: "enrollment-1".into(),
                key_backing: "private_file".into(),
            },
            bundle: Some(bundle(root.path()).await),
            link: LinkReport::connected(),
            status: None,
            code_ttl: ttl,
            preferred_port: None,
        })
        .await
        .unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(bridge.clone().serve(listener));
        Rig {
            port,
            bridge,
            fake,
            root,
        }
    }

    async fn rig() -> Rig {
        rig_with(None, CODE_TTL).await
    }

    impl Rig {
        fn origin(&self) -> String {
            format!("http://127.0.0.1:{}", self.port)
        }

        async fn send(
            &self,
            method: &str,
            path: &str,
            headers: &[(&str, &str)],
            body: &str,
        ) -> Reply {
            let mut request = format!("{method} {path} HTTP/1.1\r\n");
            if !headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("host"))
            {
                request += &format!("Host: 127.0.0.1:{}\r\n", self.port);
            }
            for (name, value) in headers {
                request += &format!("{name}: {value}\r\n");
            }
            request += &format!(
                "Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let mut stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut raw = Vec::new();
            tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut raw))
                .await
                .unwrap()
                .unwrap();
            let raw = String::from_utf8_lossy(&raw).into_owned();
            let (head, body) = raw.split_once("\r\n\r\n").unwrap();
            let mut lines = head.lines();
            let status = lines
                .next()
                .unwrap()
                .split_whitespace()
                .nth(1)
                .unwrap()
                .parse()
                .unwrap();
            Reply {
                status,
                headers: lines
                    .filter_map(|line| line.split_once(": "))
                    .map(|(name, value)| (name.to_ascii_lowercase(), value.to_owned()))
                    .collect(),
                body: body.to_owned(),
            }
        }

        fn code_of(&self, page: &Path) -> String {
            let page = std::fs::read_to_string(page).unwrap();
            page.split("code=")
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap()
                .to_owned()
        }

        async fn login(&self) -> (String, String) {
            let page = self.bridge.issue_open_file(self.root.path()).unwrap();
            let code = self.code_of(&page);
            let reply = self
                .send("GET", &format!("/_cairn/bootstrap?code={code}"), &[], "")
                .await;
            assert_eq!(reply.status, 303);
            let cookie = reply.header("set-cookie").unwrap();
            let pair = cookie.split(';').next().unwrap().to_owned();
            let session = self
                .send("GET", "/_cairn/session", &[("Cookie", &pair)], "")
                .await;
            let csrf = serde_json::from_str::<Value>(&session.body).unwrap()["csrf"]
                .as_str()
                .unwrap()
                .to_owned();
            (pair, csrf)
        }

        async fn post(&self, cookie: &str, csrf: Option<&str>, body: &str) -> Reply {
            let origin = self.origin();
            let mut headers = vec![("Cookie", cookie), ("Origin", origin.as_str())];
            if let Some(csrf) = csrf {
                headers.push((CSRF_HEADER, csrf));
            }
            self.send("POST", "/_cairn/invoke", &headers, body).await
        }

        async fn socket(
            &self,
            query: &str,
            cookie: &str,
            csrf: &str,
        ) -> tokio_tungstenite::WebSocketStream<TcpStream> {
            let request = axum::http::Request::builder()
                .uri(format!("ws://127.0.0.1:{}/_cairn/events{query}", self.port))
                .header("Host", format!("127.0.0.1:{}", self.port))
                .header("Origin", self.origin())
                .header("Cookie", cookie)
                .header("Connection", "Upgrade")
                .header("Upgrade", "websocket")
                .header("Sec-WebSocket-Version", "13")
                .header("Sec-WebSocket-Key", generate_key())
                .header(
                    "Sec-WebSocket-Protocol",
                    format!("{SUBPROTOCOL}, csrf.{csrf}"),
                )
                .body(())
                .unwrap();
            let stream = TcpStream::connect(("127.0.0.1", self.port)).await.unwrap();
            let (socket, response) = tokio_tungstenite::client_async(request, stream)
                .await
                .unwrap();
            assert_eq!(
                response.headers().get("sec-websocket-protocol").unwrap(),
                SUBPROTOCOL
            );
            socket
        }
    }

    async fn frame(socket: &mut tokio_tungstenite::WebSocketStream<TcpStream>) -> Value {
        loop {
            let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let UpstreamMessage::Text(text) = message {
                return serde_json::from_str(text.as_str()).unwrap();
            }
        }
    }

    #[tokio::test]
    async fn a_request_for_any_other_host_is_misdirected() {
        let rig = rig().await;
        for host in [
            "localhost",
            &format!("localhost:{}", rig.port),
            "127.0.0.1",
            "127.0.0.1:1",
        ] {
            let reply = rig.send("GET", "/", &[("Host", host)], "").await;
            assert_eq!(reply.status, 421, "{host}");
        }
        assert_eq!(rig.send("GET", "/", &[], "").await.status, 200);
    }

    #[tokio::test]
    async fn a_write_or_an_upgrade_needs_the_exact_origin() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        let body = r#"{"command":"list_projects","args":{}}"#;
        let bad_origins = [
            None,
            Some("http://127.0.0.1:1".to_owned()),
            Some("http://localhost".to_owned()),
            Some(format!("{}/", rig.origin())),
            Some("null".to_owned()),
        ];
        for origin in bad_origins {
            let mut headers = vec![("Cookie", cookie.as_str()), (CSRF_HEADER, csrf.as_str())];
            if let Some(origin) = origin.as_deref() {
                headers.push(("Origin", origin));
            }
            assert_eq!(
                rig.send("POST", "/_cairn/invoke", &headers, body)
                    .await
                    .status,
                403
            );
            headers.extend([("Upgrade", "websocket"), ("Connection", "Upgrade")]);
            assert_eq!(
                rig.send("GET", "/_cairn/events", &headers, "").await.status,
                403
            );
        }
        assert!(rig.fake.invoked.lock().unwrap().is_empty());
        assert_eq!(rig.post(&cookie, Some(&csrf), body).await.status, 200);
        assert_eq!(
            rig.send("OPTIONS", "/_cairn/invoke", &[], "").await.status,
            405
        );
    }

    #[tokio::test]
    async fn invoke_needs_the_session_and_its_csrf_token() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        let body = r#"{"command":"list_projects"}"#;
        assert_eq!(rig.post("", Some(&csrf), body).await.status, 401);
        assert_eq!(rig.post(&cookie, None, body).await.status, 403);
        assert_eq!(rig.post(&cookie, Some("wrong"), body).await.status, 403);
        assert!(rig.fake.invoked.lock().unwrap().is_empty());
        let ok = rig.post(&cookie, Some(&csrf), body).await;
        assert_eq!(ok.status, 200);
        assert_eq!(ok.header("content-encoding"), Some("gzip"));
        assert_eq!(ok.header("content-type"), Some("application/json"));
        assert_eq!(ok.body, "[]");
    }

    #[tokio::test]
    async fn a_socket_needs_the_csrf_token_in_its_subprotocol() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        let origin = rig.origin();
        let key = generate_key();
        let base = [
            ("Origin", origin.as_str()),
            ("Cookie", cookie.as_str()),
            ("Upgrade", "websocket"),
            ("Connection", "Upgrade"),
            ("Sec-WebSocket-Version", "13"),
            ("Sec-WebSocket-Key", key.as_str()),
        ];
        let wrong = format!("{SUBPROTOCOL}, csrf.nope");
        let only_version = SUBPROTOCOL.to_owned();
        let only_csrf = format!("csrf.{csrf}");
        for protocols in [Some(wrong), Some(only_version), Some(only_csrf), None] {
            let mut headers = base.to_vec();
            if let Some(protocols) = protocols.as_deref() {
                headers.push(("Sec-WebSocket-Protocol", protocols));
            }
            let reply = rig.send("GET", "/_cairn/events", &headers, "").await;
            assert_eq!(reply.status, 403, "{protocols:?}");
        }
        assert!(rig.fake.resumes.lock().unwrap().is_empty());
        let mut headers = base.to_vec();
        headers.retain(|(name, _)| *name != "Cookie");
        let reply = rig.send("GET", "/_cairn/events", &headers, "").await;
        assert_eq!(reply.status, 401);
    }

    #[tokio::test]
    async fn a_code_works_once_and_its_page_is_deleted_on_redemption() {
        let rig = rig().await;
        let page = rig.bridge.issue_open_file(rig.root.path()).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&page).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        let code = rig.code_of(&page);
        let target = format!("/_cairn/bootstrap?code={code}");
        let first = rig.send("GET", &target, &[], "").await;
        assert_eq!(first.status, 303);
        assert_eq!(first.header("location"), Some("/"));
        let cookie = first.header("set-cookie").unwrap();
        assert!(
            cookie.starts_with(&format!("cairn_gui_{}=", rig.port)),
            "{cookie}"
        );
        for attribute in ["HttpOnly", "SameSite=Strict", "Path=/"] {
            assert!(cookie.contains(attribute), "{cookie}");
        }
        assert!(!page.exists());
        assert_eq!(rig.send("GET", &target, &[], "").await.status, 403);
        assert_eq!(
            rig.send("GET", "/_cairn/bootstrap", &[], "").await.status,
            403
        );
    }

    #[tokio::test]
    async fn an_expired_code_is_refused_and_its_page_swept() {
        let rig = rig_with(None, Duration::from_millis(1)).await;
        let page = rig.bridge.issue_open_file(rig.root.path()).unwrap();
        let code = rig.code_of(&page);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let reply = rig
            .send("GET", &format!("/_cairn/bootstrap?code={code}"), &[], "")
            .await;
        assert_eq!(reply.status, 403);
        assert!(reply.header("set-cookie").is_none());
        assert!(!page.exists());
        let swept = rig.bridge.issue_open_file(rig.root.path()).unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        rig.bridge.sweep();
        assert!(!swept.exists());
    }

    #[tokio::test]
    async fn a_direct_url_signs_in_once_without_writing_a_page() {
        let rig = rig().await;
        let entries = || std::fs::read_dir(rig.root.path()).unwrap().count();
        let before = entries();
        let url = rig.bridge.issue_url();
        assert_eq!(entries(), before);
        let target = url.strip_prefix(rig.bridge.origin()).unwrap();
        assert_eq!(rig.bridge.origin(), rig.origin());
        assert_eq!(rig.send("GET", target, &[], "").await.status, 303);
        assert_eq!(rig.send("GET", target, &[], "").await.status, 403);
        let next = rig.bridge.issue_url();
        assert_ne!(next, url);
        let next = next.strip_prefix(rig.bridge.origin()).unwrap();
        assert_eq!(rig.send("GET", next, &[], "").await.status, 303);
    }

    #[tokio::test]
    async fn a_preferred_port_is_reused_and_a_taken_one_falls_back() {
        let first = bind_loopback(None).await.unwrap();
        let port = first.local_addr().unwrap().port();
        let other = bind_loopback(Some(port)).await.unwrap();
        assert_ne!(other.local_addr().unwrap().port(), port);
        drop(first);
        let again = bind_loopback(Some(port)).await.unwrap();
        assert_eq!(again.local_addr().unwrap().port(), port);
    }

    #[tokio::test]
    async fn no_response_ever_carries_cors_headers() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        let origin = rig.origin();
        let body = r#"{"command":"list_projects"}"#;
        let replies = [
            rig.send("GET", "/", &[("Origin", "http://evil.example")], "")
                .await,
            rig.send(
                "GET",
                "/_cairn/session",
                &[("Cookie", &cookie), ("Origin", "http://evil.example")],
                "",
            )
            .await,
            rig.send(
                "OPTIONS",
                "/_cairn/invoke",
                &[
                    ("Origin", "http://evil.example"),
                    ("Access-Control-Request-Method", "POST"),
                ],
                "",
            )
            .await,
            rig.send(
                "POST",
                "/_cairn/invoke",
                &[("Origin", "http://evil.example")],
                body,
            )
            .await,
            rig.send("GET", "/", &[("Host", "evil.example")], "").await,
            rig.post(&cookie, Some(&csrf), body).await,
            rig.send(
                "POST",
                "/_cairn/invoke",
                &[("Cookie", &cookie), ("Origin", &origin)],
                body,
            )
            .await,
        ];
        for reply in replies {
            assert!(
                reply
                    .headers
                    .iter()
                    .all(|(name, _)| !name.starts_with("access-control-")),
                "{:?}",
                reply.headers
            );
        }
    }

    #[tokio::test]
    async fn the_session_names_the_floor_the_device_and_the_link_state() {
        let rig = rig().await;
        let (cookie, _) = rig.login().await;
        let reply = rig
            .send("GET", "/_cairn/session", &[("Cookie", &cookie)], "")
            .await;
        let session: Value = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(session["mode"], "remoteGui");
        assert_eq!(session["capabilities"]["planConfirm"], true);
        assert_eq!(session["state"], "connected");
        assert_eq!(session["device"]["enrollmentId"], "enrollment-1");
        assert_eq!(session["device"]["keyBacking"], "private_file");
        let commands = session["capabilities"]["commands"].as_array().unwrap();
        assert_eq!(commands.len(), REMOTE_CLIENT_COMMANDS.len());
        assert!(commands.iter().any(|command| command == "list_projects"));
        assert_eq!(
            rig.send("GET", "/_cairn/session", &[], "").await.status,
            401
        );
    }

    #[tokio::test]
    async fn a_desktop_equivalent_device_is_refused_only_the_exceptions() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        let send = |command: &str| json!({"command": command, "args": {}}).to_string();
        assert_eq!(
            rig.post(&cookie, Some(&csrf), &send("start_recipe_execution"))
                .await
                .status,
            403,
            "the runner has not said that this device acts as the desktop"
        );
        rig.bridge.set_status(DeviceStatus {
            expires_at: i64::MAX,
            last_active: true,
            acts_as_desktop: true,
        });
        for command in ["start_recipe_execution", "write_pty", "a_future_command"] {
            assert_eq!(
                rig.post(&cookie, Some(&csrf), &send(command)).await.status,
                200,
                "{command}"
            );
        }
        let dialed = rig.fake.invoked.lock().unwrap().len();
        for command in [
            "voice_status",
            "create_browser",
            "submit_browser_bridge_reply",
            "remote_browser_report",
            "secret_store_reset",
            "operator_act_key_prepare",
            "remote_client_enroll",
            "box_setup_approve",
        ] {
            let reply = rig.post(&cookie, Some(&csrf), &send(command)).await;
            assert_eq!(reply.status, 403, "{command}");
        }
        assert_eq!(rig.fake.invoked.lock().unwrap().len(), dialed);
        let session = rig
            .send("GET", "/_cairn/session", &[("Cookie", &cookie)], "")
            .await;
        let session: Value = serde_json::from_str(&session.body).unwrap();
        assert_eq!(session["capabilities"]["actsAsDesktop"], true);
        assert!(session["capabilities"]["refusals"]["voice_status"]
            .as_str()
            .is_some_and(|reason| reason.contains("dictation")));
    }

    const VOICE: &[&str] = &[
        "voice_authorize_capture",
        "voice_status",
        "voice_enable",
        "voice_download_model",
        "voice_set_preferred_model",
        "voice_disable",
        "voice_remove",
        "voice_stream_start",
        "voice_stream_feed",
        "voice_stream_finish",
        "voice_stream_cancel",
        "voice_set_dictation_mode",
        "voice_set_input_device",
    ];

    struct Voice {
        answered: Mutex<Vec<(String, Value)>>,
        events: broadcast::Sender<String>,
    }

    #[async_trait]
    impl LocalCommands for Voice {
        fn commands(&self) -> &[&'static str] {
            VOICE
        }

        async fn invoke(&self, command: &str, args: Value) -> InvokeResponse {
            self.answered
                .lock()
                .unwrap()
                .push((command.to_owned(), args));
            InvokeResponse {
                status: if command == "voice_enable" { 503 } else { 200 },
                content_type: Some("application/json".into()),
                content_encoding: None,
                body: Bytes::from_static(br#"{"error":"answered here"}"#),
            }
        }

        fn events(&self) -> broadcast::Receiver<String> {
            self.events.subscribe()
        }
    }

    async fn rig_with_voice() -> (Rig, Arc<Voice>) {
        let voice = Arc::new(Voice {
            answered: Mutex::default(),
            events: broadcast::channel(16).0,
        });
        let rig = rig_serving(None, None, Some(voice.clone()), CODE_TTL).await;
        (rig, voice)
    }

    fn acting_as_desktop(acts_as_desktop: bool) -> DeviceStatus {
        DeviceStatus {
            expires_at: i64::MAX,
            last_active: true,
            acts_as_desktop,
        }
    }

    #[tokio::test]
    async fn every_voice_command_is_answered_here_and_the_runner_never_hears_of_it() {
        let (rig, voice) = rig_with_voice().await;
        let (cookie, csrf) = rig.login().await;
        for acts_as_desktop in [false, true] {
            rig.bridge.set_status(acting_as_desktop(acts_as_desktop));
            for command in VOICE {
                let body = json!({"command": command, "args": {"data": "audio"}}).to_string();
                let reply = rig.post(&cookie, Some(&csrf), &body).await;
                let expected = if *command == "voice_enable" { 503 } else { 200 };
                assert_eq!(reply.status, expected, "{command}");
                assert_eq!(reply.body, r#"{"error":"answered here"}"#);
                let answered = voice.answered.lock().unwrap().pop().unwrap();
                assert_eq!(answered, (command.to_string(), json!({"data": "audio"})));
                assert_eq!(rig.post(&cookie, None, &body).await.status, 403);
                assert_eq!(rig.post("", Some(&csrf), &body).await.status, 401);
            }
            for command in ["voice_transcribe_file", "voice_cancel_transcription"] {
                let body = json!({"command": command, "args": {}}).to_string();
                assert_eq!(rig.post(&cookie, Some(&csrf), &body).await.status, 403);
            }
            let session = rig
                .send("GET", "/_cairn/session", &[("Cookie", &cookie)], "")
                .await;
            let session: Value = serde_json::from_str(&session.body).unwrap();
            let capabilities = &session["capabilities"];
            assert_eq!(capabilities["dictation"], true);
            for command in VOICE {
                assert!(capabilities["refusals"].get(command).is_none(), "{command}");
                let listed = capabilities["commands"].as_array().unwrap();
                assert!(listed.iter().any(|name| name == command), "{command}");
            }
            assert_eq!(
                capabilities["refusals"]
                    .get("voice_transcribe_file")
                    .is_some(),
                acts_as_desktop
            );
        }
        assert!(voice.answered.lock().unwrap().is_empty());
        assert!(rig.fake.invoked.lock().unwrap().is_empty());
        assert!(rig.fake.sent.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn without_a_local_handler_dictation_is_not_offered() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        let session = rig
            .send("GET", "/_cairn/session", &[("Cookie", &cookie)], "")
            .await;
        let session: Value = serde_json::from_str(&session.body).unwrap();
        assert_eq!(session["capabilities"]["dictation"], false);
        for acts_as_desktop in [false, true] {
            rig.bridge.set_status(acting_as_desktop(acts_as_desktop));
            let body = r#"{"command":"voice_stream_start"}"#;
            assert_eq!(rig.post(&cookie, Some(&csrf), body).await.status, 403);
        }
        assert!(rig.fake.invoked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn local_voice_events_follow_the_opening_frame_and_the_runners_are_dropped() {
        struct Gated(tokio::sync::Mutex<tokio::sync::mpsc::Receiver<Vec<String>>>);

        #[async_trait]
        impl Upstream for Gated {
            async fn invoke(&self, _: &str, _: &Value) -> Result<InvokeResponse, Error> {
                unreachable!()
            }

            async fn ask(&self, _: &str, _: &Value) -> Result<InvokeResponse, Error> {
                unreachable!()
            }

            async fn events(&self, _: Option<&str>) -> Result<Box<dyn UpstreamEvents>, Error> {
                let (sender, receiver) = tokio::sync::mpsc::channel(8);
                let frames = self.0.lock().await.recv().await.unwrap();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    for frame in frames {
                        sender.send(frame).await.unwrap();
                    }
                    sender.closed().await;
                });
                Ok(Box::new(GatedEvents(receiver)))
            }
        }

        struct GatedEvents(tokio::sync::mpsc::Receiver<String>);

        #[async_trait]
        impl UpstreamEvents for GatedEvents {
            async fn next(&mut self) -> Option<String> {
                self.0.recv().await
            }

            async fn send(&mut self, _: String) -> bool {
                panic!("nothing about voice goes upstream")
            }
        }

        let partial = |text: &str| {
            json!({"event": "voice-event", "payload": {"type": "partial", "text": text}})
                .to_string()
        };
        let hello = json!({"event": "low-data-v1", "payload": {"gap": true}}).to_string();
        let (scripts, upstream) = tokio::sync::mpsc::channel(2);
        let voice = Arc::new(Voice {
            answered: Mutex::default(),
            events: broadcast::channel(16).0,
        });
        let rig = rig_serving(
            Some(Arc::new(Gated(tokio::sync::Mutex::new(upstream)))),
            None,
            Some(voice.clone()),
            CODE_TTL,
        )
        .await;
        let (cookie, csrf) = rig.login().await;
        for round in ["first", "after a reconnect"] {
            scripts
                .send(vec![partial("the runner's"), hello.clone()])
                .await
                .unwrap();
            let mut socket = rig.socket("", &cookie, &csrf).await;
            while voice.events.receiver_count() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            voice.events.send(partial(round)).unwrap();
            assert_eq!(frame(&mut socket).await["event"], "low-data-v1");
            let event = frame(&mut socket).await;
            assert_eq!(event["event"], "voice-event");
            assert_eq!(event["payload"]["text"], round);
            drop(socket);
            while voice.events.receiver_count() > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    #[tokio::test]
    async fn a_command_outside_the_remote_floor_is_never_dialed() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        for command in [
            "add_remote_executor",
            "remote_gui_provision_start",
            "",
            "LIST_PROJECTS",
        ] {
            let body = json!({"command": command, "args": {}}).to_string();
            let reply = rig.post(&cookie, Some(&csrf), &body).await;
            assert_eq!(reply.status, 403, "{command}");
        }
        assert_eq!(rig.post(&cookie, Some(&csrf), "not json").await.status, 400);
        let huge = format!(
            r#"{{"command":"list_projects","args":"{}"}}"#,
            "x".repeat(MAX_BODY)
        );
        assert_eq!(rig.post(&cookie, Some(&csrf), &huge).await.status, 413);
        assert!(rig.fake.invoked.lock().unwrap().is_empty());
    }

    struct Nobody;

    #[async_trait]
    impl Approver for Nobody {
        async fn decide(&self, _: Prompt) -> Decision {
            Decision::Cancelled
        }
    }

    #[tokio::test]
    async fn a_page_reaches_acts_to_sign_only_through_a_native_signer_and_never_its_steps() {
        for (approver, dialed) in [
            (None, vec![]),
            (
                Some(Arc::new(Nobody) as Arc<dyn Approver>),
                vec!["operator_act_describe"],
            ),
        ] {
            let signs = approver.is_some();
            let rig = rig_signing(None, approver, CODE_TTL).await;
            let (cookie, csrf) = rig.login().await;
            for command in [
                "operator_act_key_prepare",
                "security_key_ceremony_status",
                "remote_client_enroll",
                "mac_key_remove",
                "storage_backup_save",
                "set_fence_command_accepted",
            ] {
                let body = json!({"command": command, "args": {}}).to_string();
                let reply = rig.post(&cookie, Some(&csrf), &body).await;
                assert_eq!(reply.status, 403, "{command}");
            }
            assert_eq!(*rig.fake.invoked.lock().unwrap(), dialed);
            let session = rig
                .send("GET", "/_cairn/session", &[("Cookie", &cookie)], "")
                .await;
            assert_eq!(session.body.contains("set_fence_command_accepted"), signs);
            assert!(!session.body.contains("operator_act_key_prepare"));
        }
    }

    #[tokio::test]
    async fn a_changed_device_key_reads_as_revoked_and_nothing_is_relayed() {
        let rig = rig_with(Some(Arc::new(Dead)), CODE_TTL).await;
        let (cookie, csrf) = rig.login().await;
        let body = r#"{"command":"list_projects"}"#;
        assert_eq!(rig.post(&cookie, Some(&csrf), body).await.status, 403);
        let reply = rig
            .send("GET", "/_cairn/session", &[("Cookie", &cookie)], "")
            .await;
        let session: Value = serde_json::from_str(&reply.body).unwrap();
        assert_eq!(session["state"], "revoked");
        assert_eq!(session["cause"], "keyUnusable");
        assert!(session["reason"]
            .as_str()
            .unwrap()
            .contains("device key changed"));
    }

    #[tokio::test]
    async fn the_bundle_is_served_with_its_cache_policy() {
        let rig = rig().await;
        let entry = rig.send("GET", "/", &[], "").await;
        assert_eq!(entry.status, 200);
        assert_eq!(entry.header("cache-control"), Some("no-cache"));
        assert_eq!(entry.header("x-content-type-options"), Some("nosniff"));
        assert_eq!(
            entry.header("content-type"),
            Some("text/html; charset=utf-8")
        );
        assert_eq!(entry.body, "<html>app</html>");
        let fallback = rig.send("GET", "/issues/42", &[], "").await;
        assert_eq!(fallback.body, "<html>app</html>");
        assert_eq!(fallback.header("cache-control"), Some("no-cache"));
        let script = rig.send("GET", "/assets/app.js", &[], "").await;
        assert_eq!(
            script.header("cache-control"),
            Some("public, max-age=31536000, immutable")
        );
        assert_eq!(script.header("x-content-type-options"), Some("nosniff"));
        assert_eq!(
            script.header("content-type"),
            Some("text/javascript; charset=utf-8")
        );
        let tag = script.header("etag").unwrap().to_owned();
        let again = rig
            .send("GET", "/assets/app.js", &[("If-None-Match", &tag)], "")
            .await;
        assert_eq!(again.status, 304);
        assert_eq!(rig.send("GET", "/missing.png", &[], "").await.status, 404);
        assert_eq!(
            rig.send("GET", "/_cairn/nothing", &[], "").await.status,
            404
        );
    }

    #[tokio::test]
    async fn the_preview_shell_is_served_under_its_policy_instead_of_the_bundle() {
        let rig = rig().await;
        let shell = rig.send("GET", preview_shell::PATH, &[], "").await;
        assert_eq!(shell.status, 200);
        assert_eq!(
            shell.header("content-security-policy"),
            Some(preview_shell::CONTENT_SECURITY_POLICY)
        );
        assert_eq!(shell.header("cache-control"), Some("no-store"));
        assert_eq!(shell.header("set-cookie"), None);
        assert_eq!(shell.body, preview_shell::document());
    }

    #[tokio::test]
    async fn the_browsers_resume_cursor_is_translated_to_the_sealed_one() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        let hello = |cursor: &str, gap: bool| {
            json!({"event": "low-data-v1", "payload": {"epoch": "upstream", "watermark": 0, "gap": gap, "changes": [], "cursor": cursor}}).to_string()
        };
        let batch = json!({"event": "db-change-batch", "payload": {"changes": [{"table": "issues"}], "watermark": null, "cursor": "sealed-2"}}).to_string();
        {
            let mut scripts = rig.fake.scripts.lock().unwrap();
            scripts.push_back(vec![hello("sealed-1", true), batch]);
            scripts.push_back(vec![hello("sealed-3", false)]);
            scripts.push_back(vec![hello("sealed-4", false)]);
        }

        let mut first = rig.socket("", &cookie, &csrf).await;
        let opening = frame(&mut first).await;
        let epoch = opening["payload"]["epoch"].as_str().unwrap().to_owned();
        assert_ne!(epoch, "upstream");
        assert!(opening["payload"].get("cursor").is_none());
        assert_eq!(opening["payload"]["gap"], true);
        let opened = opening["payload"]["watermark"].as_u64().unwrap();
        let later = frame(&mut first).await;
        assert!(later["payload"].get("cursor").is_none());
        let advanced = later["payload"]["watermark"].as_u64().unwrap();
        assert!(advanced > opened);
        drop(first);

        let mut resumed = rig
            .socket(
                &format!("?profile=low-data-v1&epoch={epoch}&watermark={advanced}"),
                &cookie,
                &csrf,
            )
            .await;
        let hello = frame(&mut resumed).await;
        assert_eq!(hello["payload"]["gap"], false);
        assert_eq!(hello["payload"]["epoch"], epoch);
        assert!(hello["payload"]["watermark"].as_u64().unwrap() > advanced);
        drop(resumed);

        let mut lost = rig
            .socket(&format!("?epoch={epoch}&watermark=99999"), &cookie, &csrf)
            .await;
        assert_eq!(frame(&mut lost).await["payload"]["gap"], true);
        let mut foreign = rig
            .socket("?epoch=another-process&watermark=1", &cookie, &csrf)
            .await;
        let _ = &mut foreign;

        let resumes = rig.fake.resumes.lock().unwrap().clone();
        assert_eq!(resumes[..3], [None, Some("sealed-2".to_owned()), None]);
    }

    #[tokio::test]
    async fn only_a_well_formed_visibility_frame_reaches_the_runner() {
        let rig = rig().await;
        let (cookie, csrf) = rig.login().await;
        let mut socket = rig.socket("", &cookie, &csrf).await;
        for text in [
            r#"{"revision":1,"sessionIds":["s1"],"terminalIds":[],"command":"extra"}"#.to_owned(),
            r#"{"command":"list_projects"}"#.to_owned(),
            "garbage".to_owned(),
            json!({"revision": 2, "sessionIds": vec!["s"; MAX_VISIBLE_IDS + 1], "terminalIds": []})
                .to_string(),
        ] {
            socket.send(UpstreamMessage::text(text)).await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while rig.fake.sent.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let sent = rig.fake.sent.lock().unwrap().clone();
        assert_eq!(sent.len(), 1, "{sent:?}");
        let only: Value = serde_json::from_str(&sent[0]).unwrap();
        assert_eq!(
            only,
            json!({"revision": 1, "sessionIds": ["s1"], "terminalIds": []})
        );
    }

    #[test]
    fn every_failure_a_person_must_answer_differently_has_its_own_cause() {
        let offline = |refused_pin: Option<&str>| {
            Error::Offline(crate::Offline {
                reason: "no route".into(),
                refused_pin: refused_pin.map(str::to_owned),
                expected_pin: "expected".into(),
            })
        };
        for (error, state, cause) in [
            (offline(None), LinkState::Offline, Cause::Unreachable),
            (
                offline(Some("other")),
                LinkState::Offline,
                Cause::PinChanged,
            ),
            (Error::Expired, LinkState::Revoked, Cause::Expired),
            (Error::Revoked, LinkState::Revoked, Cause::Revoked),
            (Error::ExecutorHost, LinkState::Revoked, Cause::Revoked),
            (Error::MissingHostFacts, LinkState::Revoked, Cause::Revoked),
            (
                Error::DeviceKeyChanged,
                LinkState::Revoked,
                Cause::KeyUnusable,
            ),
            (
                Error::Key(crate::KeyError::Unusable("no".into())),
                LinkState::Offline,
                Cause::KeyUnusable,
            ),
            (
                Error::IncompatibleBundle("2".into()),
                LinkState::Offline,
                Cause::ClientTooOld,
            ),
        ] {
            let link = LinkReport::from(&error);
            assert_eq!((link.state, link.cause), (state, Some(cause)), "{error:?}");
            assert!(link.reason.is_some());
        }
    }
}
