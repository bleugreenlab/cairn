use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use bytes::Bytes;
use cairn_common::pinned_tls::{self, Pins};
use cairn_common::remote_gui::{
    signed_message, DeviceStatus, HostReport, Manifest, Refusal, RefusalBody, AUTHORIZATION_SCHEME,
    BROWSER, DEVICE, DEVICE_RELEASE, EXPORTER_LABEL, NONCE_HEADER, RESUME_HEADER, SIGNATURE_HEADER,
};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::sync::Mutex;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::handshake::{client::generate_key, derive_accept_key};
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::WebSocketStream;

use crate::bundle::{AssetBody, BundleSource, ManifestReply};
use crate::dial::{GuiDialer, RunnerIdentity};
use crate::error::{Error, Offline};
use crate::key::{prove, DeviceKey, KeyBacking, KeyLoader, KeyMaterial};
use crate::state::{DeviceState, DeviceStore};

const CHALLENGE: &str = "/gui/challenge";
const ENROLL: &str = "/gui/enroll";
const STAGE: &str = "/gui/rotate/stage";
const CONFIRM: &str = "/gui/rotate/confirm";
const MANIFEST: &str = "/gui/manifest";
const INVOKE: &str = "/gui/invoke";
const EVENTS: &str = "/gui/events";
const ASSET: &str = "/gui/asset/";
const SERVER_NAME: &str = "cairn-gui-runner";
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
const INVOKE_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_IDLE: usize = crate::bundle::PARALLEL_ASSETS;
const MAX_SMALL_BODY: usize = 64 * 1024;
const MAX_MANIFEST_BODY: usize = 1024 * 1024;
const MAX_INVOKE_BODY: usize = 64 * 1024 * 1024;

pub type GuiSocket = WebSocketStream<TokioIo<hyper::upgrade::Upgraded>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rotation {
    NotDue,
    Rotated,
    Recovered,
}

#[derive(Clone, Debug)]
pub struct InvokeResponse {
    pub status: u16,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub body: Bytes,
}

#[derive(Clone, Debug)]
pub struct DeviceInfo {
    pub enrollment_id: String,
    pub key_backing: KeyBacking,
    pub public_key: [u8; 65],
    pub expires_at: Option<i64>,
}

struct Connection {
    sender: http1::SendRequest<Full<Bytes>>,
    session: [u8; 32],
}

struct Spec {
    method: Method,
    path: String,
    body: Bytes,
    headers: Vec<(&'static str, String)>,
    patience: Duration,
}

impl Spec {
    fn get(path: impl Into<String>) -> Self {
        Self {
            method: Method::GET,
            path: path.into(),
            body: Bytes::new(),
            headers: Vec::new(),
            patience: REQUEST_TIMEOUT,
        }
    }

    fn post(path: &str, body: Vec<u8>) -> Self {
        Self {
            method: Method::POST,
            path: path.into(),
            body: body.into(),
            headers: vec![("content-type", "application/json".into())],
            patience: REQUEST_TIMEOUT,
        }
    }

    fn patience(mut self, patience: Duration) -> Self {
        self.patience = patience;
        self
    }

    fn header(mut self, name: &'static str, value: impl Into<String>) -> Self {
        self.headers.push((name, value.into()));
        self
    }
}

// WHY: these outlast the default in the page's transport too (LONG_INVOKE_TIMEOUT_MS in
// packages/ui/src/transport/remote.ts); giving up first would report a landed act as offline.
fn invoke_patience(command: &str) -> Duration {
    match command {
        "merge_pr" => Duration::from_secs(480),
        "clone_github_repository" => Duration::from_secs(1260),
        _ => INVOKE_TIMEOUT,
    }
}

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

fn classify(status: StatusCode) -> Result<(), Error> {
    match status.as_u16() {
        200..=299 => Ok(()),
        401 => Err(Error::Revoked),
        other => Err(Error::Http(other)),
    }
}

fn stated_refusal(body: &[u8]) -> Option<Error> {
    let RefusalBody { reason } = serde_json::from_slice(body).ok()?;
    Some(match reason {
        Refusal::Expired => Error::Expired,
        Refusal::Revoked => Error::Revoked,
        Refusal::MissingHostFacts => Error::MissingHostFacts,
        Refusal::ExecutorHost => Error::ExecutorHost,
        Refusal::WrongMachine => Error::WrongMachine,
        Refusal::Reserved => Error::Reserved,
    })
}

fn refusal(status: StatusCode, body: &[u8]) -> Error {
    stated_refusal(body)
        .or_else(|| classify(status).err())
        .unwrap_or(Error::Http(status.as_u16()))
}

fn is_token(value: &str) -> bool {
    value.len() == 43
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

struct Link {
    dialer: Arc<dyn GuiDialer>,
    runner: RunnerIdentity,
    pins: Pins,
    connector: TlsConnector,
    key: Box<dyn DeviceKey>,
    idle: StdMutex<Vec<Connection>>,
}

impl Link {
    fn new(
        dialer: Arc<dyn GuiDialer>,
        runner: RunnerIdentity,
        key: Box<dyn DeviceKey>,
    ) -> Result<Arc<Self>, Error> {
        let pins = Pins::new(std::slice::from_ref(&runner.pin)).map_err(Error::Protocol)?;
        let config = pinned_tls::client_config(&pins).map_err(Error::Protocol)?;
        Ok(Arc::new(Self {
            dialer,
            runner,
            pins,
            connector: TlsConnector::from(config),
            key,
            idle: StdMutex::default(),
        }))
    }

    fn offline(&self, reason: impl std::fmt::Display) -> Error {
        Error::Offline(Offline {
            reason: reason.to_string(),
            refused_pin: self.pins.take_refused(),
            expected_pin: self.pins.expected(),
        })
    }

    async fn connect(&self) -> Result<Connection, Error> {
        let _ = self.pins.take_refused();
        let io = self
            .dialer
            .dial(&self.runner)
            .await
            .map_err(|error| self.offline(error))?;
        let name = ServerName::try_from(SERVER_NAME)
            .map_err(|error| Error::Protocol(error.to_string()))?
            .to_owned();
        let tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, self.connector.connect(name, io))
            .await
            .map_err(|_| self.offline("the TLS handshake timed out"))?
            .map_err(|error| self.offline(error))?;
        let session = tls
            .get_ref()
            .1
            .export_keying_material([0u8; 32], EXPORTER_LABEL, None)
            .map_err(|error| Error::Protocol(format!("TLS exporter unavailable: {error}")))?;
        let (sender, connection) = http1::handshake(TokioIo::new(tls))
            .await
            .map_err(|error| self.offline(error))?;
        cairn_common::task::spawn(async move {
            let _ = connection.with_upgrades().await;
        });
        Ok(Connection { sender, session })
    }

    fn take_idle(&self) -> Option<Connection> {
        self.idle.lock().ok()?.pop()
    }

    fn release(&self, connection: Connection) {
        if let Ok(mut idle) = self.idle.lock() {
            if idle.len() < MAX_IDLE {
                idle.push(connection);
            }
        }
    }

    async fn roundtrip(
        &self,
        connection: &mut Connection,
        request: Request<Full<Bytes>>,
        patience: Duration,
    ) -> Result<Response<Incoming>, Error> {
        connection
            .sender
            .ready()
            .await
            .map_err(|error| self.offline(error))?;
        tokio::time::timeout(patience, connection.sender.send_request(request))
            .await
            .map_err(|_| self.offline("the runner did not answer in time"))?
            .map_err(|error| self.offline(error))
    }

    async fn read_body(&self, mut body: Incoming, limit: usize) -> Result<Bytes, Error> {
        let mut collected = Vec::new();
        loop {
            let frame = tokio::time::timeout(REQUEST_TIMEOUT, body.frame())
                .await
                .map_err(|_| self.offline("the runner stopped sending"))?;
            match frame {
                None => return Ok(collected.into()),
                Some(Err(error)) => return Err(self.offline(error)),
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        if collected.len() + data.len() > limit {
                            return Err(Error::Protocol("the runner's reply is too large".into()));
                        }
                        collected.extend_from_slice(&data);
                    }
                }
            }
        }
    }

    async fn challenge(&self, connection: &mut Connection) -> Result<String, Error> {
        #[derive(Deserialize)]
        struct Challenge {
            nonce: String,
            session: String,
        }
        let request = Request::post(CHALLENGE)
            .header(hyper::header::HOST, &self.runner.address)
            .body(Full::new(Bytes::new()))
            .map_err(|error| Error::Protocol(error.to_string()))?;
        let response = self.roundtrip(connection, request, REQUEST_TIMEOUT).await?;
        let (parts, body) = response.into_parts();
        let body = self.read_body(body, MAX_SMALL_BODY).await?;
        if parts.status != StatusCode::OK {
            return Err(Error::Http(parts.status.as_u16()));
        }
        let challenge: Challenge = serde_json::from_slice(&body)
            .map_err(|error| Error::Protocol(format!("malformed challenge: {error}")))?;
        let session = URL_SAFE_NO_PAD
            .decode(&challenge.session)
            .map_err(|_| Error::ChannelBinding)?;
        if session != connection.session {
            return Err(Error::ChannelBinding);
        }
        Ok(challenge.nonce)
    }

    async fn begin(&self) -> Result<(Connection, String), Error> {
        if let Some(mut connection) = self.take_idle() {
            match self.challenge(&mut connection).await {
                Ok(nonce) => return Ok((connection, nonce)),
                Err(Error::Offline(_)) => {}
                Err(error) => return Err(error),
            }
        }
        let mut connection = self.connect().await?;
        let nonce = self.challenge(&mut connection).await?;
        Ok((connection, nonce))
    }

    async fn send_signed(
        &self,
        connection: &mut Connection,
        credential: &str,
        spec: &Spec,
        nonce: &str,
    ) -> Result<Response<Incoming>, Error> {
        let message = signed_message(
            &self.pins.expected(),
            connection.session,
            nonce,
            spec.method.as_str(),
            &spec.path,
            credential,
            &spec.body,
        );
        let signature = URL_SAFE_NO_PAD.encode(self.key.sign(message.as_bytes())?);
        let mut builder = Request::builder()
            .method(spec.method.clone())
            .uri(spec.path.as_str())
            .header(hyper::header::HOST, &self.runner.address)
            .header(
                hyper::header::AUTHORIZATION,
                format!("{AUTHORIZATION_SCHEME}{credential}"),
            )
            .header(NONCE_HEADER, nonce)
            .header(SIGNATURE_HEADER, signature);
        for (name, value) in &spec.headers {
            builder = builder.header(*name, value.as_str());
        }
        let request = builder
            .body(Full::new(spec.body.clone()))
            .map_err(|error| Error::Protocol(error.to_string()))?;
        self.roundtrip(connection, request, spec.patience).await
    }

    async fn exchange(
        &self,
        credential: &str,
        spec: &Spec,
    ) -> Result<(Response<Incoming>, Connection), Error> {
        let (mut connection, nonce) = self.begin().await?;
        let response = self
            .send_signed(&mut connection, credential, spec, &nonce)
            .await?;
        Ok((response, connection))
    }

    async fn request(&self, credential: &str, spec: &Spec, limit: usize) -> Result<Reply, Error> {
        let (response, connection) = self.exchange(credential, spec).await?;
        self.collect(response, connection, limit).await
    }

    async fn collect(
        &self,
        response: Response<Incoming>,
        connection: Connection,
        limit: usize,
    ) -> Result<Reply, Error> {
        let (parts, body) = response.into_parts();
        let body = self.read_body(body, limit).await?;
        if !closes(&parts.headers) {
            self.release(connection);
        }
        Ok(Reply {
            status: parts.status,
            headers: parts.headers,
            body,
        })
    }
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs() as i64)
}

fn closes(headers: &HeaderMap) -> bool {
    headers
        .get_all(hyper::header::CONNECTION)
        .iter()
        .any(|value| value.as_bytes().eq_ignore_ascii_case(b"close"))
}

fn text_header(headers: &HeaderMap, name: hyper::header::HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

pub struct GuiClient {
    link: Arc<Link>,
    store: DeviceStore,
    state: Mutex<DeviceState>,
    rotation: Mutex<()>,
}

impl GuiClient {
    pub async fn enroll(
        dialer: Arc<dyn GuiDialer>,
        runner: RunnerIdentity,
        key: Box<dyn DeviceKey>,
        material: KeyMaterial,
        store: DeviceStore,
        grant: &str,
        host: &HostReport,
    ) -> Result<Self, Error> {
        if !is_token(grant) {
            return Err(Error::Protocol("the enrollment grant is malformed".into()));
        }
        let public_key = URL_SAFE_NO_PAD.encode(key.public_key());
        let backing = key.backing();
        let link = Link::new(dialer, runner, key)?;
        let body = serde_json::to_vec(&serde_json::json!({
            "publicKey": public_key,
            "assertedKeyBacking": backing.as_str(),
            "host": host,
        }))
        .map_err(|error| Error::Protocol(error.to_string()))?;
        let reply = link
            .request(grant, &Spec::post(ENROLL, body), MAX_SMALL_BODY)
            .await?;
        if reply.status != StatusCode::OK {
            return Err(stated_refusal(&reply.body).unwrap_or(Error::Http(reply.status.as_u16())));
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Enrolled {
            enrollment_id: String,
            credential: String,
            #[serde(default)]
            expires_at: Option<i64>,
        }
        let enrolled: Enrolled = serde_json::from_slice(&reply.body)
            .map_err(|error| Error::Protocol(format!("malformed enrollment reply: {error}")))?;
        if !is_token(&enrolled.credential) || enrolled.enrollment_id.is_empty() {
            return Err(Error::Protocol("malformed enrollment reply".into()));
        }
        let mut state = DeviceState::new(
            enrolled.enrollment_id,
            enrolled.credential,
            backing,
            public_key,
            material,
        );
        state.expires_at = enrolled.expires_at;
        store.save(&state)?;
        Ok(Self::assemble(link, store, state))
    }

    pub async fn open(
        dialer: Arc<dyn GuiDialer>,
        runner: RunnerIdentity,
        store: DeviceStore,
        keys: &dyn KeyLoader,
    ) -> Result<Self, Error> {
        let state = store.load()?.ok_or_else(|| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "this device is not enrolled",
            ))
        })?;
        let key = keys.load(&state.key)?;
        if URL_SAFE_NO_PAD.encode(key.public_key()) != state.public_key {
            return Err(Error::DeviceKeyChanged);
        }
        prove(key.as_ref())?;
        Ok(Self::assemble(
            Link::new(dialer, runner, key)?,
            store,
            state,
        ))
    }

    fn assemble(link: Arc<Link>, store: DeviceStore, state: DeviceState) -> Self {
        Self {
            link,
            store,
            state: Mutex::new(state),
            rotation: Mutex::new(()),
        }
    }

    pub async fn info(&self) -> DeviceInfo {
        let state = self.state.lock().await;
        DeviceInfo {
            enrollment_id: state.enrollment_id.clone(),
            key_backing: state.key_backing,
            public_key: self.link.key.public_key(),
            expires_at: state.expires_at,
        }
    }

    async fn update(&self, change: impl FnOnce(&mut DeviceState)) -> Result<(), Error> {
        let mut state = self.state.lock().await;
        let mut next = state.clone();
        change(&mut next);
        self.store.save(&next)?;
        *state = next;
        Ok(())
    }

    async fn untried(&self, tried: &[String]) -> Option<String> {
        let state = self.state.lock().await;
        std::iter::once(&state.credential)
            .chain(state.pending_credential.as_ref())
            .find(|credential| !tried.contains(credential))
            .cloned()
    }

    // WHY: a rotation promotes the replacement on the runner before this device
    // persists the promotion, so a concurrent request can meet 401 with the
    // current credential while the pending one already works.
    async fn authed(&self, spec: &Spec) -> Result<(Response<Incoming>, Connection), Error> {
        let mut tried = Vec::new();
        let mut refused = Error::Revoked;
        loop {
            let Some(credential) = self.untried(&tried).await else {
                return Err(refused);
            };
            let (response, connection) = match self.link.exchange(&credential, spec).await {
                Ok(answered) => answered,
                Err(error) => return Err(self.explain(error).await),
            };
            if response.status() != StatusCode::UNAUTHORIZED {
                return Ok((response, connection));
            }
            let reply = self
                .link
                .collect(response, connection, MAX_SMALL_BODY)
                .await?;
            if matches!(refused, Error::Revoked) {
                refused = refusal(reply.status, &reply.body);
            }
            tried.push(credential);
        }
    }

    // WHY: a runner stops listening once its last enrolled device expires, so expiry can look like
    // an unreachable runner.
    async fn explain(&self, error: Error) -> Error {
        let unreachable =
            matches!(&error, Error::Offline(offline) if offline.refused_pin.is_none());
        let expired = self
            .state
            .lock()
            .await
            .expires_at
            .is_some_and(|at| at <= now());
        if unreachable && expired {
            Error::Expired
        } else {
            error
        }
    }

    pub async fn status(&self) -> Result<DeviceStatus, Error> {
        let reply = self.call(&Spec::get(DEVICE), MAX_SMALL_BODY).await?;
        if reply.status != StatusCode::OK {
            return Err(refusal(reply.status, &reply.body));
        }
        let status: DeviceStatus = serde_json::from_slice(&reply.body)
            .map_err(|error| Error::Protocol(format!("malformed device status: {error}")))?;
        self.update(|state| state.expires_at = Some(status.expires_at))
            .await?;
        Ok(status)
    }

    pub async fn release(&self) -> Result<(), Error> {
        let _guard = self.rotation.lock().await;
        let reply = self
            .call(&Spec::post(DEVICE_RELEASE, Vec::new()), MAX_SMALL_BODY)
            .await?;
        if reply.status.is_success() {
            Ok(())
        } else {
            Err(refusal(reply.status, &reply.body))
        }
    }

    async fn call(&self, spec: &Spec, limit: usize) -> Result<Reply, Error> {
        let (response, connection) = self.authed(spec).await?;
        self.link.collect(response, connection, limit).await
    }

    pub async fn manifest(&self, if_none_match: Option<&str>) -> Result<ManifestReply, Error> {
        let mut spec = Spec::get(MANIFEST);
        if let Some(tag) = if_none_match {
            spec = spec.header("if-none-match", tag);
        }
        let reply = self.call(&spec, MAX_MANIFEST_BODY).await?;
        if reply.status == StatusCode::NOT_MODIFIED {
            return Ok(ManifestReply::NotModified);
        }
        classify(reply.status)?;
        let manifest: Manifest = serde_json::from_slice(&reply.body)
            .map_err(|error| Error::Protocol(format!("malformed manifest: {error}")))?;
        Ok(ManifestReply::Fresh(manifest))
    }

    pub async fn asset(&self, sha256: &str) -> Result<Box<dyn AssetBody>, Error> {
        if !cairn_common::remote_gui::is_digest(sha256) {
            return Err(Error::Protocol("asset name is not a SHA-256 digest".into()));
        }
        let spec = Spec::get(format!("{ASSET}{sha256}"));
        let (response, connection) = self.authed(&spec).await?;
        classify(response.status())?;
        Ok(Box::new(HttpAsset {
            body: response.into_body(),
            connection: Some(connection),
            link: Arc::clone(&self.link),
        }))
    }

    pub async fn invoke(
        &self,
        command: &str,
        args: &serde_json::Value,
    ) -> Result<InvokeResponse, Error> {
        self.post_invoke(command, args, true).await
    }

    // WHY: an answer this process reads itself must arrive uncompressed.
    pub async fn ask(
        &self,
        command: &str,
        args: &serde_json::Value,
    ) -> Result<InvokeResponse, Error> {
        self.post_invoke(command, args, false).await
    }

    async fn post_invoke(
        &self,
        command: &str,
        args: &serde_json::Value,
        compressed: bool,
    ) -> Result<InvokeResponse, Error> {
        let body = serde_json::to_vec(&serde_json::json!({"command": command, "args": args}))
            .map_err(|error| Error::Protocol(error.to_string()))?;
        let mut spec = Spec::post(INVOKE, body).patience(invoke_patience(command));
        if compressed {
            spec = spec.header("accept-encoding", "gzip");
        }
        let reply = self.call(&spec, MAX_INVOKE_BODY).await?;
        Ok(InvokeResponse {
            status: reply.status.as_u16(),
            content_type: text_header(&reply.headers, hyper::header::CONTENT_TYPE),
            content_encoding: text_header(&reply.headers, hyper::header::CONTENT_ENCODING),
            body: reply.body,
        })
    }

    pub async fn browser_commands(&self) -> Result<GuiSocket, Error> {
        self.open_socket(Spec::get(BROWSER)).await
    }

    pub async fn events(&self, resume: Option<&str>) -> Result<GuiSocket, Error> {
        let mut spec = Spec::get(EVENTS);
        if let Some(token) = resume {
            if HeaderValue::from_str(token).is_err() {
                return Err(Error::Protocol(
                    "the resume cursor is not a header value".into(),
                ));
            }
            spec = spec.header(RESUME_HEADER, token);
        }
        self.open_socket(spec).await
    }

    async fn open_socket(&self, spec: Spec) -> Result<GuiSocket, Error> {
        let key = generate_key();
        let spec = spec
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", key.clone());
        let mut tried = Vec::new();
        let mut refused = Error::Revoked;
        let mut response = loop {
            let Some(credential) = self.untried(&tried).await else {
                return Err(refused);
            };
            let mut connection = match self.link.connect().await {
                Ok(connection) => connection,
                Err(error) => return Err(self.explain(error).await),
            };
            let nonce = self.link.challenge(&mut connection).await?;
            let response = self
                .link
                .send_signed(&mut connection, &credential, &spec, &nonce)
                .await?;
            if response.status() != StatusCode::UNAUTHORIZED {
                break response;
            }
            let status = response.status();
            let body = self
                .link
                .read_body(response.into_body(), MAX_SMALL_BODY)
                .await?;
            if matches!(refused, Error::Revoked) {
                refused = refusal(status, &body);
            }
            tried.push(credential);
        };
        if response.status() != StatusCode::SWITCHING_PROTOCOLS {
            classify(response.status())?;
            return Err(Error::Http(response.status().as_u16()));
        }
        let accepted = response
            .headers()
            .get("sec-websocket-accept")
            .and_then(|value| value.to_str().ok());
        if accepted != Some(derive_accept_key(key.as_bytes()).as_str()) {
            return Err(Error::Protocol(
                "the runner did not accept the WebSocket upgrade".into(),
            ));
        }
        let upgraded = hyper::upgrade::on(&mut response)
            .await
            .map_err(|error| self.link.offline(error))?;
        Ok(WebSocketStream::from_raw_socket(TokioIo::new(upgraded), Role::Client, None).await)
    }

    pub async fn rotate(&self) -> Result<Rotation, Error> {
        let _guard = self.rotation.lock().await;
        if self.state.lock().await.pending_credential.is_some() {
            return self.settle().await;
        }
        let credential = self.state.lock().await.credential.clone();
        let reply = self
            .link
            .request(&credential, &Spec::post(STAGE, Vec::new()), MAX_SMALL_BODY)
            .await;
        let reply = match reply {
            Ok(reply) => reply,
            Err(error) => return Err(self.explain(error).await),
        };
        match reply.status.as_u16() {
            200 => {}
            409 => return Ok(Rotation::NotDue),
            _ => return Err(refusal(reply.status, &reply.body)),
        }
        #[derive(Deserialize)]
        struct Staged {
            replacement: String,
        }
        let staged: Staged = serde_json::from_slice(&reply.body)
            .map_err(|error| Error::Protocol(format!("malformed rotation reply: {error}")))?;
        if !is_token(&staged.replacement) {
            return Err(Error::Protocol("malformed replacement credential".into()));
        }
        self.update(|state| state.pending_credential = Some(staged.replacement))
            .await?;
        self.settle().await
    }

    pub async fn recover_rotation(&self) -> Result<Rotation, Error> {
        let _guard = self.rotation.lock().await;
        if self.state.lock().await.pending_credential.is_none() {
            return Ok(Rotation::NotDue);
        }
        self.settle().await
    }

    async fn settle(&self) -> Result<Rotation, Error> {
        let (current, pending) = {
            let state = self.state.lock().await;
            match &state.pending_credential {
                Some(pending) => (state.credential.clone(), pending.clone()),
                None => return Ok(Rotation::NotDue),
            }
        };
        let body = serde_json::to_vec(&serde_json::json!({"replacement": pending}))
            .map_err(|error| Error::Protocol(error.to_string()))?;
        let reply = self
            .link
            .request(&current, &Spec::post(CONFIRM, body), MAX_SMALL_BODY)
            .await?;
        match reply.status.as_u16() {
            200..=299 => {
                self.promote().await?;
                Ok(Rotation::Rotated)
            }
            409 => {
                self.update(|state| state.pending_credential = None).await?;
                Ok(Rotation::NotDue)
            }
            401 => {
                let probe = Spec::get(MANIFEST).header("if-none-match", "*");
                let probed = self
                    .link
                    .request(&pending, &probe, MAX_MANIFEST_BODY)
                    .await?;
                match probed.status.as_u16() {
                    401 | 403 => Err(stated_refusal(&reply.body)
                        .unwrap_or_else(|| refusal(probed.status, &probed.body))),
                    200..=299 | 304 | 404 => {
                        self.promote().await?;
                        Ok(Rotation::Recovered)
                    }
                    status => Err(Error::Http(status)),
                }
            }
            _ => {
                classify(reply.status)?;
                Err(Error::Http(reply.status.as_u16()))
            }
        }
    }

    async fn promote(&self) -> Result<(), Error> {
        self.update(|state| {
            if let Some(pending) = state.pending_credential.take() {
                state.credential = pending;
                state.expires_at = None;
            }
        })
        .await
    }
}

struct HttpAsset {
    body: Incoming,
    connection: Option<Connection>,
    link: Arc<Link>,
}

#[async_trait]
impl AssetBody for HttpAsset {
    async fn chunk(&mut self) -> Result<Option<Bytes>, Error> {
        loop {
            let frame = tokio::time::timeout(REQUEST_TIMEOUT, self.body.frame())
                .await
                .map_err(|_| self.link.offline("the runner stopped sending"))?;
            match frame {
                None => {
                    if let Some(connection) = self.connection.take() {
                        self.link.release(connection);
                    }
                    return Ok(None);
                }
                Some(Err(error)) => return Err(self.link.offline(error)),
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        if !data.is_empty() {
                            return Ok(Some(data));
                        }
                    }
                }
            }
        }
    }
}

#[async_trait]
impl BundleSource for GuiClient {
    async fn manifest(&self, if_none_match: Option<&str>) -> Result<ManifestReply, Error> {
        GuiClient::manifest(self, if_none_match).await
    }

    async fn asset(&self, sha256: &str) -> Result<Box<dyn AssetBody>, Error> {
        GuiClient::asset(self, sha256).await
    }
}
