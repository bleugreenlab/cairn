use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use cairn_common::pq::sig::{generate_seed, SigAlg, SigningKey};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::tokens::{AccountTokens, NoTokens, StoredToken, TokenKind};
use crate::api::ApiConfig;
use crate::db::DbState;

const REFRESH_THRESHOLD_SECS: i64 = 2 * 24 * 3600;

const DEFAULT_TTL_SECS: i64 = 30 * 24 * 3600;

#[derive(Serialize, Deserialize)]
pub struct InstallationCredential {
    pub seed: String,
    pub device_id: Option<String>,
    pub token: Option<String>,
    pub expires_at: i64,
}

pub trait InstallationSecrets: Send + Sync {
    fn load(&self) -> Result<Option<InstallationCredential>, String>;
    fn save(&self, credential: &InstallationCredential) -> Result<(), String>;
}

struct EmbedCredentialCache {
    expires: std::time::Instant,
    token: Option<(String, i64)>,
}

pub struct AnonDeviceManager {
    db: Arc<DbState>,
    api_config: ApiConfig,
    secrets: Option<Arc<dyn InstallationSecrets>>,
    tokens: Arc<dyn AccountTokens>,
    enrollment: tokio::sync::Mutex<Option<tokio::time::Instant>>,
    known_bound: AtomicBool,
    embed_credential: std::sync::Mutex<Option<EmbedCredentialCache>>,
}

impl AnonDeviceManager {
    pub fn new(db: Arc<DbState>, api_config: ApiConfig) -> Self {
        Self {
            db,
            api_config,
            secrets: None,
            tokens: Arc::new(NoTokens),
            enrollment: tokio::sync::Mutex::new(None),
            known_bound: AtomicBool::new(false),
            embed_credential: std::sync::Mutex::new(None),
        }
    }

    pub fn with_installation_secrets(mut self, secrets: Arc<dyn InstallationSecrets>) -> Self {
        self.secrets = Some(secrets);
        self
    }

    pub fn with_tokens(mut self, tokens: Arc<dyn AccountTokens>) -> Self {
        self.tokens = tokens;
        self
    }

    fn load_bound_jwt(&self) -> Option<String> {
        self.secrets
            .as_ref()?
            .load()
            .ok()
            .flatten()
            .and_then(|record| {
                (record.expires_at > chrono::Utc::now().timestamp())
                    .then_some(record.token)
                    .flatten()
            })
    }

    pub async fn resolve_device_id(&self) -> Result<String, String> {
        self.db.resolve_installation_id().await
    }

    pub fn resolve_device_id_blocking(&self) -> Result<String, String> {
        if let Some(id) = self.db.installation_id() {
            return Ok(id.to_owned());
        }
        let db = self.db.clone();
        block_on_anon_db(async move { db.resolve_installation_id().await })
    }

    // WHY: every principal, grant and enrollment is keyed by this id, so a made-up one must never
    // be returned; a host reads the id while it opens the database and refuses to start without it.
    pub fn device_id(&self) -> String {
        self.resolve_device_id_blocking().unwrap_or_else(|error| {
            panic!("this installation's device id was not read at startup and cannot be read now: {error}")
        })
    }

    // WHY: `Err` means the secret store cannot answer yet. Nothing is registered then, because what
    // it holds is unknown, and the caller tries again once the store changes.
    pub async fn ensure_registered(&self) -> Result<(), String> {
        let mut retry_at = self.enrollment.lock().await;
        if let Some(secrets) = &self.secrets {
            secrets.load()?;
        }
        match self.bound_jwt_locked(&mut retry_at).await {
            Ok(Some(_)) => return Ok(()),
            Ok(None) => {}
            Err(_) if self.load_bound_jwt().is_some() => return Ok(()),
            Err(error) => log::debug!("installation enrollment unavailable: {error}"),
        }
        let device_id = self.resolve_device_id().await?;
        let held = self.tokens.load(TokenKind::Anonymous, &device_id)?;
        let fresh_until = chrono::Utc::now().timestamp() + REFRESH_THRESHOLD_SECS;
        if held.is_some_and(|held| held.expires_at.is_some_and(|at| at > fresh_until)) {
            return Ok(());
        }
        if let Err(e) = self.register_anonymous(&device_id).await {
            log::warn!("anon device registration failed: {e}");
        }
        Ok(())
    }

    pub fn bug_report_url(&self) -> String {
        self.api_config.bug_report_url()
    }

    pub async fn reporting_installation_jwt(&self) -> Result<Option<String>, String> {
        let result = tokio::time::timeout(Duration::from_secs(8), async {
            let mut retry_at = self.enrollment.lock().await;
            match self.bound_jwt_locked(&mut retry_at).await {
                Ok(token) => Ok(token),
                Err(_) if !self.known_bound.load(Ordering::Relaxed) => {
                    *retry_at = Some(tokio::time::Instant::now() + Duration::from_secs(60));
                    Ok(None)
                }
                Err(error) => self.load_bound_jwt().map(Some).ok_or(error),
            }
        })
        .await;
        match result {
            Ok(result) => result,
            Err(_) if !self.known_bound.load(Ordering::Relaxed) => Ok(None),
            Err(_) => Err("Installation enrollment timed out; try again later".into()),
        }
    }

    async fn bound_jwt_locked(
        &self,
        retry_at: &mut Option<tokio::time::Instant>,
    ) -> Result<Option<String>, String> {
        if retry_at.is_some_and(|until| until > tokio::time::Instant::now()) {
            return Ok(None);
        }
        let secrets = self
            .secrets
            .as_ref()
            .ok_or("Installation secret store is unavailable")?;
        let mut record = match secrets.load()? {
            Some(record) => record,
            None => {
                let seed = generate_seed().map_err(|_| "Could not generate installation key")?;
                let record = InstallationCredential {
                    seed: URL_SAFE_NO_PAD.encode(seed.as_ref()),
                    device_id: None,
                    token: None,
                    expires_at: 0,
                };
                secrets.save(&record)?;
                record
            }
        };
        self.known_bound
            .store(record.device_id.is_some(), Ordering::Relaxed);
        let now = chrono::Utc::now().timestamp();
        if let Some(token) = record
            .token
            .as_ref()
            .filter(|_| record.expires_at - now > REFRESH_THRESHOLD_SECS)
        {
            return Ok(Some(token.clone()));
        }

        let seed = URL_SAFE_NO_PAD
            .decode(&record.seed)
            .map_err(|_| "Invalid sealed installation key")?;
        let key = SigningKey::from_seed(SigAlg::Ed25519, &seed)
            .map_err(|_| "Invalid sealed installation key")?;
        let public_key = URL_SAFE_NO_PAD.encode(key.public_key());
        let operation = if record.device_id.is_some() {
            "renew"
        } else {
            "enroll"
        };
        let mut request = json!({ "public_key": public_key, "operation": operation });
        if let Some(id) = &record.device_id {
            request["device_id"] = json!(id);
        }
        let client = cairn_tls::client_builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "Could not initialize installation enrollment client")?;
        let Some(challenge) = self
            .installation_post(&client, "challenge", &request, record.device_id.is_none())
            .await?
        else {
            *retry_at = Some(tokio::time::Instant::now() + Duration::from_secs(15 * 60));
            return Ok(None);
        };
        *retry_at = None;
        let nonce = challenge["nonce"]
            .as_str()
            .filter(|value| uuid::Uuid::parse_str(value).is_ok())
            .ok_or("Invalid installation challenge nonce")?;
        let proof = challenge["proof"]
            .as_str()
            .ok_or("Missing installation challenge proof")?;
        let scope: Value =
            serde_json::from_str(proof).map_err(|_| "Invalid installation challenge scope")?;
        let issuer = scope
            .get(1)
            .and_then(Value::as_str)
            .filter(|issuer| !issuer.is_empty())
            .ok_or("Missing installation challenge issuer")?;
        if scope
            != json!([
                "cairn:installation:v1",
                issuer,
                operation,
                public_key,
                record.device_id,
                nonce
            ])
        {
            return Err("Incorrect installation challenge scope".into());
        }
        let signature = key
            .sign(proof.as_bytes())
            .map_err(|_| "Could not sign installation challenge")?;
        request["nonce"] = json!(nonce);
        request["signature"] = json!(URL_SAFE_NO_PAD.encode(signature));
        let reply = self
            .installation_post(&client, "proof", &request, false)
            .await?
            .ok_or("Missing installation proof response")?;
        let id = reply["device_id"]
            .as_str()
            .filter(|id| {
                id.strip_prefix("install_")
                    .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok())
            })
            .ok_or("Invalid installation ID in enrollment response")?;
        if record
            .device_id
            .as_deref()
            .is_some_and(|existing| existing != id)
        {
            return Err("Installation renewal returned a different ID".into());
        }
        let token = reply["token"]
            .as_str()
            .filter(|token| !token.is_empty())
            .ok_or("Installation enrollment response did not include a token")?;
        let expires_at = reply["expiresAt"]
            .as_str()
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            .map(|value| value.timestamp())
            .filter(|expiry| *expiry > now)
            .ok_or("Invalid installation credential expiry")?;
        record.device_id = Some(id.to_owned());
        record.token = Some(token.to_owned());
        record.expires_at = expires_at;
        secrets.save(&record)?;
        self.known_bound.store(true, Ordering::Relaxed);
        self.invalidate_installation_cache();
        Ok(Some(token.to_owned()))
    }

    async fn installation_post(
        &self,
        client: &reqwest::Client,
        endpoint: &str,
        payload: &Value,
        allow_legacy: bool,
    ) -> Result<Option<Value>, String> {
        let response = client
            .post(format!(
                "{}/{}",
                self.api_config.anon_device_url(),
                endpoint
            ))
            .timeout(Duration::from_secs(3))
            .json(payload)
            .send()
            .await
            .map_err(|_| {
                format!("Installation {endpoint} request failed; check the API connection")
            })?;
        let status = response.status();
        if allow_legacy && status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let wait = response
                .headers()
                .get("retry-after")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            return Err(match wait {
                Some(seconds) if status.as_u16() == 429 => {
                    format!("Installation enrollment rate limited; try again in {seconds} seconds")
                }
                _ => format!("Installation {endpoint} refused by API ({status})"),
            });
        }
        response
            .json()
            .await
            .map(Some)
            .map_err(|_| format!("Invalid installation {endpoint} response"))
    }

    async fn register_anonymous(&self, device_id: &str) -> Result<(), String> {
        let now = chrono::Utc::now().timestamp();
        let resp = cairn_tls::client()
            .post(self.api_config.anon_device_url())
            .timeout(std::time::Duration::from_secs(10))
            .json(&serde_json::json!({ "device_id": device_id }))
            .send()
            .await
            .map_err(|e| format!("anon device request failed: {e}"))?;

        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(format!("anon device endpoint returned {status}: {body}"));
        }

        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| format!("anon device response parse failed: {e}"))?;

        let token = body["token"]
            .as_str()
            .ok_or("anon device response missing token")?;
        let expires_at = body["expiresAt"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.timestamp())
            .unwrap_or(now + DEFAULT_TTL_SECS);

        self.tokens.save(
            TokenKind::Anonymous,
            device_id,
            &StoredToken {
                token: token.to_string(),
                expires_at: Some(expires_at),
            },
        )?;

        log::info!("anonymous device registered for /embed");
        Ok(())
    }

    pub fn invalidate_installation_cache(&self) {
        *self.embed_credential.lock().unwrap() = None;
    }

    fn bound_embed_jwt(&self) -> Option<String> {
        let secrets = self.secrets.as_ref()?;
        let mut cache = self.embed_credential.lock().unwrap();
        let now = std::time::Instant::now();
        if cache.as_ref().is_none_or(|entry| entry.expires <= now) {
            let token = secrets
                .load()
                .ok()
                .flatten()
                .and_then(|record| record.token.map(|token| (token, record.expires_at)));
            *cache = Some(EmbedCredentialCache {
                expires: now + Duration::from_secs(60),
                token,
            });
        }
        cache
            .as_ref()?
            .token
            .as_ref()
            .filter(|(_, expiry)| *expiry > chrono::Utc::now().timestamp())
            .map(|(token, _)| token.clone())
    }

    pub fn get_anon_jwt(&self) -> Result<Option<String>, String> {
        if let Some(token) = self.bound_embed_jwt() {
            return Ok(Some(token));
        }
        let device_id = self.resolve_device_id_blocking()?;
        let now = chrono::Utc::now().timestamp();
        Ok(self
            .tokens
            .load(TokenKind::Anonymous, &device_id)?
            .filter(|held| held.expires_at.is_some_and(|at| at > now))
            .map(|held| held.token))
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn store_token_for_test(&self, jwt: &str) {
        let device_id = self.resolve_device_id().await.unwrap();
        let held = StoredToken {
            token: jwt.to_string(),
            expires_at: Some(chrono::Utc::now().timestamp() + 3600),
        };
        self.tokens
            .save(TokenKind::Anonymous, &device_id, &held)
            .unwrap();
    }
}

fn block_on_anon_db<T>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> Result<T, String>
where
    T: Send + 'static,
{
    crate::storage::run_db_blocking(move || future)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account::tokens::MemoryTokens;
    use crate::storage::{LocalDb, SearchIndex};

    async fn test_db() -> Arc<DbState> {
        let temp = tempfile::tempdir().unwrap();
        let local = LocalDb::open_migrated_for_test(temp.keep().join("anon.db"))
            .await
            .unwrap();
        let search_dir = tempfile::tempdir().unwrap();
        let search = Arc::new(SearchIndex::open_or_create(search_dir.keep()).unwrap());
        Arc::new(DbState::new(Arc::new(local), search))
    }

    fn manager(db: Arc<DbState>) -> AnonDeviceManager {
        AnonDeviceManager::new(db, ApiConfig::default())
            .with_tokens(Arc::new(MemoryTokens::default()))
    }

    #[derive(Default)]
    struct TestSecrets(std::sync::Mutex<Option<String>>);

    impl InstallationSecrets for TestSecrets {
        fn load(&self) -> Result<Option<InstallationCredential>, String> {
            self.0
                .lock()
                .unwrap()
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(|error| error.to_string())
        }

        fn save(&self, credential: &InstallationCredential) -> Result<(), String> {
            *self.0.lock().unwrap() = Some(serde_json::to_string(credential).unwrap());
            Ok(())
        }
    }

    #[tokio::test]
    async fn bound_installation_survives_restart_and_concurrent_first_use() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let api = ApiConfig::at(format!("http://{}", listener.local_addr().unwrap()));
        let id = format!("install_{}", uuid::Uuid::new_v4());
        let expected_id = id.clone();
        let server = std::thread::spawn(move || {
            let nonce = uuid::Uuid::new_v4().to_string();
            let mut expected_proof = None;
            for path in ["challenge", "proof", "challenge", "proof"] {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(4)))
                    .unwrap();
                let mut request = BufReader::new(&mut stream);
                let mut line = String::new();
                request.read_line(&mut line).unwrap();
                assert!(line.starts_with(&format!("POST /tokens/device/anonymous/{path} ")));
                let mut length = 0;
                loop {
                    line.clear();
                    request.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    let header = line.to_ascii_lowercase();
                    assert!(!header.starts_with("authorization:"));
                    if let Some(value) = header.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                request.read_exact(&mut body).unwrap();
                let payload: Value = serde_json::from_slice(&body).unwrap();
                let reply = if path == "challenge" {
                    let proof = json!([
                        "cairn:installation:v1",
                        "loopback",
                        payload["operation"],
                        payload["public_key"],
                        payload["device_id"],
                        nonce
                    ])
                    .to_string();
                    if let Some((public_key, _)) = &expected_proof {
                        assert_eq!(&payload["public_key"], public_key);
                        assert_eq!(payload["device_id"], id);
                        assert_eq!(payload["operation"], "renew");
                    } else {
                        assert_eq!(payload["operation"], "enroll");
                    }
                    expected_proof = Some((payload["public_key"].clone(), proof.clone()));
                    json!({ "nonce": nonce, "proof": proof })
                } else {
                    assert_eq!(payload["nonce"], nonce);
                    assert!(payload["signature"].as_str().is_some());
                    json!({ "device_id": id, "token": "bound-token", "expiresAt":
                        (chrono::Utc::now() + chrono::Duration::days(30)).to_rfc3339() })
                }
                .to_string();
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", reply.len(), reply).unwrap();
            }
        });

        let db = test_db().await;
        let secrets = Arc::new(TestSecrets::default());
        let enrolled = AnonDeviceManager::new(db.clone(), api.clone())
            .with_installation_secrets(secrets.clone());
        let (first, concurrent) = tokio::join!(
            enrolled.reporting_installation_jwt(),
            enrolled.reporting_installation_jwt()
        );
        assert_eq!(first.unwrap().as_deref(), Some("bound-token"));
        assert_eq!(concurrent.unwrap().as_deref(), Some("bound-token"));
        drop(enrolled);

        let mut record = secrets.load().unwrap().unwrap();
        assert_eq!(record.device_id.as_deref(), Some(expected_id.as_str()));
        record.expires_at = 0;
        secrets.save(&record).unwrap();
        let restarted = AnonDeviceManager::new(db, api).with_installation_secrets(secrets.clone());
        assert_eq!(
            restarted
                .reporting_installation_jwt()
                .await
                .unwrap()
                .as_deref(),
            Some("bound-token")
        );
        assert_eq!(
            secrets.load().unwrap().unwrap().device_id.as_deref(),
            Some(expected_id.as_str())
        );
        server.join().unwrap();
    }

    #[tokio::test]
    async fn old_api_keeps_embedding_and_caches_missing_enrollment() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let api = ApiConfig::at(format!("http://{}", listener.local_addr().unwrap()));
        let server = std::thread::spawn(move || {
            for (expected, status, body) in [
                ("/tokens/device/anonymous/challenge", "404 Not Found", ""),
                (
                    "/tokens/device/anonymous",
                    "200 OK",
                    r#"{"token":"legacy-embed-token"}"#,
                ),
            ] {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(4)))
                    .unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert!(line.starts_with(&format!("POST {expected} ")));
                loop {
                    line.clear();
                    assert_ne!(reader.read_line(&mut line).unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                }
                write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        let manager = AnonDeviceManager::new(test_db().await, api)
            .with_installation_secrets(Arc::new(TestSecrets::default()))
            .with_tokens(Arc::new(MemoryTokens::default()));
        manager.ensure_registered().await.unwrap();
        assert_eq!(
            manager.get_anon_jwt().unwrap().as_deref(),
            Some("legacy-embed-token")
        );
        server.join().unwrap();
        for _ in 0..3 {
            assert_eq!(manager.reporting_installation_jwt().await.unwrap(), None);
        }
    }

    #[tokio::test]
    async fn unavailable_enrollment_allows_the_server_to_decide_grace() {
        let manager = manager(test_db().await);
        assert_eq!(manager.reporting_installation_jwt().await.unwrap(), None);
        assert!(manager.enrollment.lock().await.is_some());
    }

    #[tokio::test]
    async fn embedding_uses_cached_bound_token_until_invalidated() {
        let secrets = Arc::new(TestSecrets::default());
        let mut record = InstallationCredential {
            seed: String::new(),
            device_id: Some("install_test".into()),
            token: Some("before-restore".into()),
            expires_at: chrono::Utc::now().timestamp() + 3600,
        };
        secrets.save(&record).unwrap();
        let manager = manager(test_db().await).with_installation_secrets(secrets.clone());
        assert_eq!(
            manager.get_anon_jwt().unwrap().as_deref(),
            Some("before-restore")
        );
        record.token = Some("after-restore".into());
        secrets.save(&record).unwrap();
        assert_eq!(
            manager.get_anon_jwt().unwrap().as_deref(),
            Some("before-restore")
        );
        manager.invalidate_installation_cache();
        assert_eq!(
            manager.get_anon_jwt().unwrap().as_deref(),
            Some("after-restore")
        );
    }

    #[tokio::test]
    async fn a_resolved_device_id_is_read_while_another_task_holds_the_exclusive_writer() {
        let db = test_db().await;
        let resolved = db.resolve_installation_id().await.unwrap();
        let (opened, is_open) = tokio::sync::oneshot::channel::<()>();
        let (release, released) = tokio::sync::watch::channel(false);
        let opened = Arc::new(std::sync::Mutex::new(Some(opened)));
        let writer = tokio::spawn({
            let local = db.local.clone();
            async move {
                local
                    .exclusive(|conn| {
                        let (opened, mut released) = (opened.clone(), released.clone());
                        Box::pin(async move {
                            conn.execute(
                                "UPDATE workspaces SET updated_at = 2 WHERE id = 'default'",
                                (),
                            )
                            .await?;
                            if let Some(opened) = opened.lock().unwrap().take() {
                                let _ = opened.send(());
                            }
                            let _ = released.wait_for(|released| *released).await;
                            Ok(())
                        })
                    })
                    .await
            }
        });
        is_open.await.unwrap();
        let id = manager(db.clone()).device_id();
        release.send(true).unwrap();
        writer.await.unwrap().unwrap();
        assert_eq!(id, resolved);
    }

    #[tokio::test]
    #[should_panic(expected = "was not read at startup")]
    async fn an_unreadable_device_id_is_never_replaced_by_an_invented_one() {
        let db = test_db().await;
        db.local
            .execute_batch("DROP TABLE anon_device")
            .await
            .unwrap();
        manager(db).device_id();
    }

    #[tokio::test]
    async fn get_anon_jwt_none_when_no_row() {
        let db = test_db().await;
        let mgr = manager(db);
        assert_eq!(mgr.get_anon_jwt().unwrap(), None);
    }

    #[tokio::test]
    async fn a_held_token_is_read_until_it_expires() {
        let db = test_db().await;
        let device_id = db.resolve_installation_id().await.unwrap();
        let mgr = manager(db);
        mgr.store_token_for_test("header.payload.sig").await;
        assert_eq!(
            mgr.get_anon_jwt().unwrap().as_deref(),
            Some("header.payload.sig")
        );
        let expired = StoredToken {
            token: "header.payload.sig".into(),
            expires_at: Some(chrono::Utc::now().timestamp() - 10),
        };
        mgr.tokens
            .save(TokenKind::Anonymous, &device_id, &expired)
            .unwrap();
        assert_eq!(mgr.get_anon_jwt().unwrap(), None);
    }

    #[tokio::test]
    async fn an_unavailable_store_registers_nothing() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let api = ApiConfig::at(format!("http://{}", listener.local_addr().unwrap()));
        let db = test_db().await;
        let device_id = db.resolve_installation_id().await.unwrap();
        let tokens = Arc::new(MemoryTokens::default());
        tokens.set_unavailable(true);
        let manager = AnonDeviceManager::new(db.clone(), api).with_tokens(tokens);
        manager.ensure_registered().await.unwrap_err();
        assert!(listener.accept().is_err(), "the API was called");
        assert_eq!(db.resolve_installation_id().await.unwrap(), device_id);
    }
}
