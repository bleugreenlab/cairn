use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use aws_lc_rs::signature::{UnparsedPublicKey, ECDSA_P256_SHA256_ASN1};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use bytes::Bytes;
use cairn_common::remote_gui::{
    bundle_digest, signed_message, Asset, HostReport, Manifest, Protocol, EXPORTER_LABEL,
    GUI_PROTOCOL, MANIFEST_VERSION, MIN_BRIDGE,
};
use cairn_gui_client::{
    create_key, BundleCache, DeviceStore, Error, GuiClient, HostKeys, KeyBacking, Rotation,
    RunnerIdentity, SyncOutcome, TailnetTcp,
};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio_rustls::rustls;
use tokio_rustls::TlsAcceptor;

const GRANT: &str = "grant-0123456789abcdefghijklmnopqrstuvwxyz_";
const FIRST: &str = "first-0123456789abcdefghijklmnopqrstuvwxyz_";
const SECOND: &str = "later-0123456789abcdefghijklmnopqrstuvwxyz_";

fn manifest_for(files: &[(&str, &[u8])]) -> Manifest {
    let protocol = Protocol {
        gui: GUI_PROTOCOL,
        min_bridge: MIN_BRIDGE,
    };
    let assets: Vec<Asset> = files
        .iter()
        .map(|(path, bytes)| Asset {
            path: (*path).into(),
            sha256: hex::encode(Sha256::digest(bytes)),
            length: bytes.len() as u64,
            immutable: *path != "index.html",
        })
        .collect();
    Manifest {
        version: MANIFEST_VERSION,
        bundle: bundle_digest(protocol, "index.html", &assets),
        protocol,
        entry: "index.html".into(),
        assets,
    }
}

struct Published {
    manifest: Manifest,
    files: HashMap<String, Vec<u8>>,
}

struct Runner {
    pin: String,
    address: String,
    credential: Mutex<String>,
    pending: Mutex<Option<String>>,
    holder: Mutex<Option<Vec<u8>>>,
    lose_confirm_reply: AtomicBool,
    published: Mutex<Published>,
    requests: Mutex<Vec<String>>,
}

impl Runner {
    fn publish(&self, files: &[(&str, &[u8])]) {
        *self.published.lock().unwrap() = Published {
            manifest: manifest_for(files),
            files: files
                .iter()
                .map(|(_, bytes)| (hex::encode(Sha256::digest(bytes)), bytes.to_vec()))
                .collect(),
        };
    }

    fn count(&self, prefix: &str) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.starts_with(prefix))
            .count()
    }

    fn identity(&self) -> RunnerIdentity {
        RunnerIdentity {
            address: self.address.clone(),
            pin: self.pin.clone(),
        }
    }
}

async fn start(files: &[(&str, &[u8])]) -> Arc<Runner> {
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let der = certified.cert.der().clone();
    let key =
        rustls::pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der()).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![der.clone()], key)
    .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let runner = Arc::new(Runner {
        pin: hex::encode(Sha256::digest(der.as_ref())),
        address: listener.local_addr().unwrap().to_string(),
        credential: Mutex::new(GRANT.into()),
        pending: Mutex::new(None),
        holder: Mutex::new(None),
        lose_confirm_reply: AtomicBool::new(false),
        published: Mutex::new(Published {
            manifest: manifest_for(files),
            files: HashMap::new(),
        }),
        requests: Mutex::default(),
    });
    runner.publish(files);
    let shared = Arc::clone(&runner);
    cairn_common::task::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let (acceptor, runner) = (acceptor.clone(), Arc::clone(&shared));
            cairn_common::task::spawn(async move {
                let Ok(tls) = acceptor.accept(tcp).await else {
                    return;
                };
                let session = tls
                    .get_ref()
                    .1
                    .export_keying_material([0u8; 32], EXPORTER_LABEL, None)
                    .unwrap();
                let nonces = Arc::new(Mutex::new(HashSet::new()));
                let service = service_fn(move |request| {
                    let (runner, nonces) = (Arc::clone(&runner), Arc::clone(&nonces));
                    async move { handle(runner, nonces, session, request).await }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(tls), service)
                    .await;
            });
        }
    });
    runner
}

fn reply(status: u16, body: impl Into<Bytes>) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(body.into()))
        .unwrap()
}

async fn handle(
    runner: Arc<Runner>,
    nonces: Arc<Mutex<HashSet<String>>>,
    session: [u8; 32],
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, io::Error> {
    let (parts, body) = request.into_parts();
    let body = body.collect().await.map_err(io::Error::other)?.to_bytes();
    let path = parts.uri.path().to_owned();
    if path == "/gui/challenge" {
        let nonce = uuid::Uuid::new_v4().to_string();
        nonces.lock().unwrap().insert(nonce.clone());
        let json = serde_json::json!({"nonce": nonce, "session": URL_SAFE_NO_PAD.encode(session)});
        return Ok(reply(200, json.to_string()));
    }
    let header = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    let (Some(authorization), Some(nonce), Some(signature)) = (
        header("authorization"),
        header("x-cairn-gui-nonce"),
        header("x-cairn-gui-signature"),
    ) else {
        return Ok(reply(401, ""));
    };
    let credential = authorization.strip_prefix("Cairn-Gui ").unwrap_or_default();
    if !nonces.lock().unwrap().remove(&nonce) {
        return Ok(reply(401, ""));
    }
    let enrolling = path == "/gui/enroll";
    let key = if enrolling {
        let enrollment: serde_json::Value = serde_json::from_slice(&body).unwrap();
        URL_SAFE_NO_PAD
            .decode(enrollment["publicKey"].as_str().unwrap())
            .unwrap()
    } else {
        runner.holder.lock().unwrap().clone().unwrap_or_default()
    };
    let message = signed_message(
        &runner.pin,
        session,
        &nonce,
        parts.method.as_str(),
        &path,
        credential,
        &body,
    );
    let signature = URL_SAFE_NO_PAD.decode(signature).unwrap_or_default();
    if UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, &key)
        .verify(message.as_bytes(), &signature)
        .is_err()
    {
        return Ok(reply(401, ""));
    }
    runner
        .requests
        .lock()
        .unwrap()
        .push(format!("{} {path}", parts.method));
    if credential != *runner.credential.lock().unwrap() {
        return Ok(reply(401, ""));
    }
    match path.as_str() {
        "/gui/enroll" => {
            *runner.holder.lock().unwrap() = Some(key);
            *runner.credential.lock().unwrap() = FIRST.into();
            let json = serde_json::json!({"enrollmentId": "enrollment-1", "credential": FIRST});
            Ok(reply(200, json.to_string()))
        }
        "/gui/rotate/stage" => {
            *runner.pending.lock().unwrap() = Some(SECOND.into());
            Ok(reply(
                200,
                serde_json::json!({"replacement": SECOND}).to_string(),
            ))
        }
        "/gui/rotate/confirm" => {
            let confirmation: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let mut pending = runner.pending.lock().unwrap();
            if pending.as_deref() != confirmation["replacement"].as_str() {
                return Ok(reply(409, ""));
            }
            *runner.credential.lock().unwrap() = pending.take().unwrap();
            if runner.lose_confirm_reply.load(Ordering::SeqCst) {
                return Err(io::Error::other("the reply is lost"));
            }
            Ok(reply(204, ""))
        }
        "/gui/device" => Ok(reply(200, r#"{"expiresAt":4102444800,"lastActive":true}"#)),
        "/gui/manifest" => {
            let published = runner.published.lock().unwrap();
            let etag = format!("\"{}\"", published.manifest.bundle);
            if header("if-none-match").is_some_and(|tag| tag == etag || tag == "*") {
                return Ok(reply(304, ""));
            }
            Ok(reply(200, serde_json::to_vec(&published.manifest).unwrap()))
        }
        asset if asset.starts_with("/gui/asset/") => {
            let published = runner.published.lock().unwrap();
            match published.files.get(&asset["/gui/asset/".len()..]) {
                Some(bytes) => Ok(reply(200, bytes.clone())),
                None => Ok(reply(404, "")),
            }
        }
        _ => Ok(reply(StatusCode::NOT_FOUND.as_u16(), "")),
    }
}

async fn enroll(runner: &Runner, store: &DeviceStore) -> GuiClient {
    let (key, material) = create_key(KeyBacking::PrivateFile).unwrap();
    GuiClient::enroll(
        Arc::new(TailnetTcp),
        runner.identity(),
        key,
        material,
        store.clone(),
        GRANT,
        &HostReport::default(),
    )
    .await
    .unwrap()
}

const V1: &[(&str, &[u8])] = &[
    ("index.html", b"<html>1</html>"),
    ("assets/app.js", b"console.log(1)"),
    ("assets/app.css", b"body{}"),
];

#[tokio::test]
async fn a_warm_reopen_sends_one_conditional_probe_and_no_asset_requests() {
    let runner = start(V1).await;
    let home = tempfile::tempdir().unwrap();
    let store = DeviceStore::new(home.path().join("device"));
    let client = enroll(&runner, &store).await;
    let cache = BundleCache::new(home.path().join("bundles"));

    let SyncOutcome::Updated { fetched, .. } = cache.sync(&client).await.unwrap() else {
        panic!("a cold cache installs the bundle");
    };
    assert_eq!(fetched, 3);
    assert_eq!(runner.count("GET /gui/asset/"), 3);

    let reopened = GuiClient::open(
        Arc::new(TailnetTcp),
        runner.identity(),
        store.clone(),
        &HostKeys,
    )
    .await
    .unwrap();
    let before = (
        runner.count("GET /gui/manifest"),
        runner.count("GET /gui/asset/"),
    );
    assert!(matches!(
        cache.sync(&reopened).await.unwrap(),
        SyncOutcome::Unchanged(_)
    ));
    assert_eq!(runner.count("GET /gui/manifest"), before.0 + 1);
    assert_eq!(runner.count("GET /gui/asset/"), before.1);

    runner.publish(&[
        ("index.html", b"<html>2</html>"),
        ("assets/app.js", b"console.log(1)"),
        ("assets/app.css", b"body{}"),
    ]);
    let SyncOutcome::Updated {
        fetched, reused, ..
    } = cache.sync(&reopened).await.unwrap()
    else {
        panic!("a changed bundle is installed");
    };
    assert_eq!((fetched, reused), (1, 2));
    assert_eq!(runner.count("GET /gui/asset/"), before.1 + 1);
}

#[tokio::test]
async fn rotation_promotes_after_a_confirmed_stage() {
    let runner = start(V1).await;
    let home = tempfile::tempdir().unwrap();
    let store = DeviceStore::new(home.path().join("device"));
    let client = enroll(&runner, &store).await;

    assert_eq!(client.rotate().await.unwrap(), Rotation::Rotated);
    let state = store.load().unwrap().unwrap();
    assert_eq!(state.credential, SECOND);
    assert_eq!(state.pending_credential, None);
    client.manifest(None).await.unwrap();
}

#[tokio::test]
async fn a_renewed_credential_does_not_keep_the_expiry_of_the_one_it_replaced() {
    let runner = start(V1).await;
    let home = tempfile::tempdir().unwrap();
    let store = DeviceStore::new(home.path().join("device"));
    enroll(&runner, &store).await;
    let mut state = store.load().unwrap().unwrap();
    state.expires_at = Some(1);
    store.save(&state).unwrap();
    let open = |identity| GuiClient::open(Arc::new(TailnetTcp), identity, store.clone(), &HostKeys);
    let client = open(runner.identity()).await.unwrap();
    assert_eq!(client.rotate().await.unwrap(), Rotation::Rotated);

    let vacant = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gone = RunnerIdentity {
        address: vacant.local_addr().unwrap().to_string(),
        pin: runner.pin.clone(),
    };
    drop(vacant);
    let error = open(gone)
        .await
        .unwrap()
        .manifest(None)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, Error::Offline(_)), "{error:?}");
}

#[tokio::test]
async fn a_lost_confirm_reply_is_recovered_at_startup_from_the_persisted_pending_credential() {
    let runner = start(V1).await;
    let home = tempfile::tempdir().unwrap();
    let store = DeviceStore::new(home.path().join("device"));
    let client = enroll(&runner, &store).await;
    runner.lose_confirm_reply.store(true, Ordering::SeqCst);

    assert!(matches!(client.rotate().await, Err(Error::Offline(_))));
    let state = store.load().unwrap().unwrap();
    assert_eq!(state.credential, FIRST);
    assert_eq!(state.pending_credential.as_deref(), Some(SECOND));

    let restarted = GuiClient::open(
        Arc::new(TailnetTcp),
        runner.identity(),
        store.clone(),
        &HostKeys,
    )
    .await
    .unwrap();
    assert_eq!(
        restarted.recover_rotation().await.unwrap(),
        Rotation::Recovered
    );
    let state = store.load().unwrap().unwrap();
    assert_eq!(state.credential, SECOND);
    assert_eq!(state.pending_credential, None);
    restarted.manifest(None).await.unwrap();
    assert_eq!(
        restarted.recover_rotation().await.unwrap(),
        Rotation::NotDue
    );
}

#[tokio::test]
async fn a_request_made_while_the_promotion_is_unrecorded_uses_the_pending_credential() {
    let runner = start(V1).await;
    let home = tempfile::tempdir().unwrap();
    let store = DeviceStore::new(home.path().join("device"));
    let client = enroll(&runner, &store).await;
    runner.lose_confirm_reply.store(true, Ordering::SeqCst);
    assert!(client.rotate().await.is_err());

    client.manifest(None).await.unwrap();
}

#[tokio::test]
async fn an_unreachable_runner_reads_as_expired_once_the_stored_expiry_has_passed() {
    let runner = start(V1).await;
    let home = tempfile::tempdir().unwrap();
    let store = DeviceStore::new(home.path().join("device"));
    enroll(&runner, &store).await;
    let vacant = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gone = RunnerIdentity {
        address: vacant.local_addr().unwrap().to_string(),
        pin: runner.pin.clone(),
    };
    drop(vacant);
    for (expires_at, expired) in [(1, true), (i64::MAX, false)] {
        let mut state = store.load().unwrap().unwrap();
        state.expires_at = Some(expires_at);
        store.save(&state).unwrap();
        let client = GuiClient::open(Arc::new(TailnetTcp), gone.clone(), store.clone(), &HostKeys)
            .await
            .unwrap();
        for error in [
            client.manifest(None).await.err().unwrap(),
            client.events(None).await.err().unwrap(),
            client.rotate().await.err().unwrap(),
        ] {
            assert_eq!(matches!(error, Error::Expired), expired, "{error:?}");
            assert_eq!(matches!(error, Error::Offline(_)), !expired, "{error:?}");
        }
    }
}

#[tokio::test]
async fn a_runner_presenting_another_certificate_is_refused_and_named() {
    let runner = start(V1).await;
    let home = tempfile::tempdir().unwrap();
    let (key, material) = create_key(KeyBacking::PrivateFile).unwrap();
    let wrong = RunnerIdentity {
        address: runner.address.clone(),
        pin: "ab".repeat(32),
    };
    let refused = GuiClient::enroll(
        Arc::new(TailnetTcp),
        wrong,
        key,
        material,
        DeviceStore::new(home.path().join("device")),
        GRANT,
        &HostReport::default(),
    )
    .await
    .err()
    .unwrap();
    let Error::Offline(offline) = refused else {
        panic!("a pin mismatch is reported as offline: {refused:?}");
    };
    assert_eq!(offline.refused_pin.as_deref(), Some(runner.pin.as_str()));
    assert!(!home.path().join("device").exists());
    assert_eq!(runner.count("POST"), 0);
}

#[tokio::test]
async fn a_revoked_credential_is_typed() {
    let runner = start(V1).await;
    let home = tempfile::tempdir().unwrap();
    let store = DeviceStore::new(home.path().join("device"));
    let client = enroll(&runner, &store).await;
    *runner.credential.lock().unwrap() = "some-other-credential".into();

    assert!(matches!(client.manifest(None).await, Err(Error::Revoked)));
}

#[cfg(feature = "bridge")]
mod session {
    use super::*;
    use cairn_gui_client::bridge::{Cause, LinkState};
    use cairn_gui_client::{BridgeSession, Endpoint};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn start_session(
        runner: RunnerIdentity,
        home: &std::path::Path,
        port: Option<u16>,
    ) -> Result<BridgeSession, Error> {
        BridgeSession::start(
            Endpoint {
                runner,
                display_name: "Laptop".into(),
                staged_bundle: None,
                approver: None,
                local: None,
                browser: None,
            },
            DeviceStore::new(home.join("device")),
            BundleCache::new(home.join("bundles")),
            &HostKeys,
            port,
        )
        .await
    }

    async fn get(session: &BridgeSession, path: &str, cookie: &str) -> String {
        let host = session.bridge().origin().strip_prefix("http://").unwrap();
        let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: {host}\r\nCookie: {cookie}\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).await.unwrap();
        reply
    }

    async fn page_session(session: &BridgeSession) -> serde_json::Value {
        let url = session.bridge().issue_url();
        let path = url.strip_prefix(session.bridge().origin()).unwrap();
        let signed_in = get(session, path, "").await;
        let cookie = signed_in
            .lines()
            .find_map(|line| line.strip_prefix("set-cookie: "))
            .and_then(|cookie| cookie.split(';').next())
            .unwrap()
            .to_owned();
        let reply = get(session, "/_cairn/session", &cookie).await;
        serde_json::from_str(reply.split_once("\r\n\r\n").unwrap().1).unwrap()
    }

    #[tokio::test]
    async fn a_session_reports_its_bundle_expiry_and_why_it_ended_and_keeps_its_port() {
        let runner = super::start(V1).await;
        let home = tempfile::tempdir().unwrap();
        enroll(&runner, &DeviceStore::new(home.path().join("device"))).await;
        let session = start_session(runner.identity(), home.path(), None)
            .await
            .unwrap();
        let page = page_session(&session).await;
        assert_eq!(page["state"], "connected");
        assert_eq!(page["cause"], serde_json::Value::Null);
        assert_eq!(page["expiresAt"], 4_102_444_800_i64);
        assert_eq!(page["lastActive"], true);
        let first = page["bundle"].clone();

        runner.publish(&[("index.html", b"<html>2</html>")]);
        session.refresh().await;
        assert_ne!(page_session(&session).await["bundle"], first);

        *runner.credential.lock().unwrap() = "x".repeat(43);
        session.refresh().await;
        let page = page_session(&session).await;
        assert_eq!(page["state"], "revoked");
        assert_eq!(page["cause"], "revoked");

        let port = session
            .bridge()
            .origin()
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let origin = session.bridge().origin().to_owned();
        let beside = start_session(runner.identity(), home.path(), Some(port))
            .await
            .unwrap();
        assert_ne!(beside.bridge().origin(), origin);
        drop(beside);
        drop(session);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let again = start_session(runner.identity(), home.path(), Some(port))
            .await
            .unwrap();
        assert_eq!(again.bridge().origin(), origin);
    }

    #[tokio::test]
    async fn an_unreachable_runner_opens_on_the_cached_bundle_and_fails_without_one() {
        let runner = super::start(V1).await;
        let home = tempfile::tempdir().unwrap();
        enroll(&runner, &DeviceStore::new(home.path().join("device"))).await;
        let gone = RunnerIdentity {
            address: "127.0.0.1:1".into(),
            pin: runner.pin.clone(),
        };
        assert!(matches!(
            start_session(gone.clone(), home.path(), None).await.err(),
            Some(Error::Offline(_))
        ));
        drop(
            start_session(runner.identity(), home.path(), None)
                .await
                .unwrap(),
        );
        let session = start_session(gone, home.path(), None).await.unwrap();
        let link = session.bridge().link();
        assert_eq!(link.state, LinkState::Offline);
        assert_eq!(link.cause, Some(Cause::Unreachable));
    }
}
