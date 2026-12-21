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

#[cfg(any(test, feature = "test-utils"))]
use crate::account::device::insert_anon_device_in;
use crate::account::device::installation_device_id;

use super::jwt::{decrypt_jwt_from_storage, encrypt_jwt_for_storage};
use crate::api::ApiConfig;
use crate::db::DbState;
use crate::storage::RowExt;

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
    enrollment: tokio::sync::Mutex<Option<tokio::time::Instant>>,
    known_bound: AtomicBool,
    embed_credential: std::sync::Mutex<Option<EmbedCredentialCache>>,
    device_id_cache: std::sync::Mutex<Option<String>>,
}

impl AnonDeviceManager {
    pub fn new(db: Arc<DbState>, api_config: ApiConfig) -> Self {
        Self {
            db,
            api_config,
            secrets: None,
            enrollment: tokio::sync::Mutex::new(None),
            known_bound: AtomicBool::new(false),
            embed_credential: std::sync::Mutex::new(None),
            device_id_cache: std::sync::Mutex::new(None),
        }
    }

    pub fn with_installation_secrets(mut self, secrets: Arc<dyn InstallationSecrets>) -> Self {
        self.secrets = Some(secrets);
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

    pub fn device_id(&self) -> String {
        {
            let guard = self.device_id_cache.lock().unwrap();
            if let Some(id) = guard.as_ref() {
                return id.clone();
            }
        }
        let db = self.db.clone();
        let resolved = block_on_anon_db(async move { installation_device_id(&db.local).await })
            .unwrap_or_else(|e| {
                log::warn!("resolving machine device_id failed, using a process-local id: {e}");
                uuid::Uuid::new_v4().to_string()
            });
        self.device_id_cache
            .lock()
            .unwrap()
            .get_or_insert(resolved)
            .clone()
    }

    pub async fn ensure_registered(&self) {
        let mut retry_at = self.enrollment.lock().await;
        match self.bound_jwt_locked(&mut retry_at).await {
            Ok(Some(_)) => return,
            Ok(None) => {}
            Err(_) if self.load_bound_jwt().is_some() => return,
            Err(error) => log::debug!("installation enrollment unavailable: {error}"),
        }
        if let Err(e) = self.ensure_registered_inner().await {
            log::warn!("anon device registration failed: {e}");
        }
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

    async fn ensure_registered_inner(&self) -> Result<(), String> {
        let row = get_anon_device(&self.db).await?;

        let device_id = match row.as_ref() {
            Some(r) => r.device_id.clone(),
            None => installation_device_id(&self.db.local).await?,
        };

        let now = chrono::Utc::now().timestamp();
        if let Some(r) = row.as_ref() {
            if let (Some(_), Some(exp)) = (r.jwt_encrypted.as_ref(), r.jwt_expires_at) {
                if exp - now > REFRESH_THRESHOLD_SECS {
                    return Ok(());
                }
            }
        }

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

        let encrypted = encrypt_jwt_for_storage(token)?;
        update_anon_jwt(&self.db, &device_id, &encrypted, expires_at).await?;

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
        let db = self.db.clone();
        block_on_anon_db(async move {
            let Some(row) = get_anon_device(&db).await? else {
                return Ok(None);
            };
            let (Some(encrypted), Some(exp)) = (row.jwt_encrypted, row.jwt_expires_at) else {
                return Ok(None);
            };
            if exp <= chrono::Utc::now().timestamp() {
                return Ok(None);
            }
            decrypt_jwt_from_storage(&encrypted).map(Some)
        })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn store_token_for_test(&self, jwt: &str) {
        insert_anon_device(&self.db, "test-device").await.unwrap();
        let encrypted = crate::account::jwt::encrypt_jwt_for_storage(jwt).unwrap();
        let expires_at = chrono::Utc::now().timestamp() + 3600;
        update_anon_jwt(&self.db, "test-device", &encrypted, expires_at)
            .await
            .unwrap();
    }
}

struct AnonDeviceRow {
    device_id: String,
    jwt_encrypted: Option<String>,
    jwt_expires_at: Option<i64>,
}

pub async fn stored_anon_jwt(db: &crate::storage::LocalDb) -> Result<Option<String>, String> {
    let row = db
        .query_opt(
            "SELECT jwt_encrypted, jwt_expires_at FROM anon_device LIMIT 1",
            (),
            |row| Ok((row.opt_text(0)?, row.opt_i64(1)?)),
        )
        .await
        .map_err(|e| format!("Failed to get anon device: {e}"))?;
    match row {
        Some((Some(encrypted), Some(exp))) if exp > chrono::Utc::now().timestamp() => {
            decrypt_jwt_from_storage(&encrypted).map(Some)
        }
        _ => Ok(None),
    }
}

async fn get_anon_device(db: &DbState) -> Result<Option<AnonDeviceRow>, String> {
    db.local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT device_id, jwt_encrypted, jwt_expires_at
                         FROM anon_device
                         LIMIT 1",
                        (),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                Ok(Some(AnonDeviceRow {
                    device_id: row.text(0)?,
                    jwt_encrypted: row.opt_text(1)?,
                    jwt_expires_at: row.opt_i64(2)?,
                }))
            })
        })
        .await
        .map_err(|e| format!("Failed to get anon device: {e}"))
}

#[cfg(any(test, feature = "test-utils"))]
async fn insert_anon_device(db: &DbState, device_id: &str) -> Result<(), String> {
    insert_anon_device_in(&db.local, device_id).await
}

async fn update_anon_jwt(
    db: &DbState,
    device_id: &str,
    encrypted_jwt: &str,
    expires_at: i64,
) -> Result<(), String> {
    let device_id = device_id.to_string();
    let encrypted_jwt = encrypted_jwt.to_string();
    db.local
        .write(|conn| {
            let device_id = device_id.clone();
            let encrypted_jwt = encrypted_jwt.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                conn.execute(
                    "UPDATE anon_device
                     SET jwt_encrypted = ?1, jwt_expires_at = ?2, updated_at = ?3
                     WHERE device_id = ?4",
                    (encrypted_jwt.as_str(), expires_at, now, device_id.as_str()),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|e| format!("Failed to update anon device JWT: {e}"))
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
            .with_installation_secrets(Arc::new(TestSecrets::default()));
        manager.ensure_registered().await;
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
    async fn get_anon_jwt_none_when_no_row() {
        let db = test_db().await;
        let mgr = manager(db);
        assert_eq!(mgr.get_anon_jwt().unwrap(), None);
    }

    #[tokio::test]
    async fn jwt_roundtrips_through_storage() {
        let db = test_db().await;
        insert_anon_device(&db, "dev-1").await.unwrap();

        let jwt = "header.payload.sig";
        let encrypted = encrypt_jwt_for_storage(jwt).unwrap();
        let future_exp = chrono::Utc::now().timestamp() + 1000;
        update_anon_jwt(&db, "dev-1", &encrypted, future_exp)
            .await
            .unwrap();

        let mgr = manager(db);
        assert_eq!(mgr.get_anon_jwt().unwrap(), Some(jwt.to_string()));
    }

    #[tokio::test]
    async fn get_anon_jwt_none_when_expired() {
        let db = test_db().await;
        insert_anon_device(&db, "dev-1").await.unwrap();

        let encrypted = encrypt_jwt_for_storage("header.payload.sig").unwrap();
        let past_exp = chrono::Utc::now().timestamp() - 10;
        update_anon_jwt(&db, "dev-1", &encrypted, past_exp)
            .await
            .unwrap();

        let mgr = manager(db);
        assert_eq!(mgr.get_anon_jwt().unwrap(), None);
    }
}
