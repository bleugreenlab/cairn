use std::{future::Future, sync::Arc};
use tokio::sync::{watch, Mutex};

use super::org_tokens::OrgTokenCache;
use super::tokens::{AccountTokens, NoTokens, StoredToken, TokenKind};
use crate::db::DbState;
use crate::services::EventEmitter;
use crate::storage::DbError;

use super::connection::{canonical_plan, AccountConnection, DbAccount, OrgMembership};

const CHECK_INTERVAL_SECS: u64 = 30 * 60;
const STORE_RETRY_SECS: u64 = 15;
const MAX_REFUSALS: u32 = 3;
// WHY: The threshold exceeds the poll interval so a one-hour JWT refreshes before expiry.
const REFRESH_THRESHOLD_SECS: i64 = 45 * 60;

pub struct AccountManager {
    db: Arc<DbState>,
    emitter: Arc<dyn EventEmitter>,
    refresh_handle: Mutex<Option<RefreshHandle>>,
    org_token_cache: Mutex<OrgTokenCache>,
    api_config: crate::api::ApiConfig,
    tokens: Arc<dyn AccountTokens>,
    // WHY: held while the row and its token change together, so a renewal answered late
    // cannot undo a sign-out or a sign-in. Taken before `refresh_handle`, never after it.
    changing: Arc<Mutex<()>>,
}

struct RefreshHandle {
    cancel_tx: watch::Sender<bool>,
}

impl Drop for RefreshHandle {
    fn drop(&mut self) {
        let _ = self.cancel_tx.send(true);
    }
}

impl AccountManager {
    pub fn new(db: Arc<DbState>, emitter: Arc<dyn EventEmitter>) -> Self {
        Self {
            db,
            emitter,
            refresh_handle: Mutex::new(None),
            org_token_cache: Mutex::new(OrgTokenCache::new()),
            api_config: crate::api::ApiConfig::default(),
            tokens: Arc::new(NoTokens),
            changing: Arc::new(Mutex::new(())),
        }
    }

    pub fn with_tokens(mut self, tokens: Arc<dyn AccountTokens>) -> Self {
        self.tokens = tokens;
        self
    }

    pub async fn connect_with_jwt(
        &self,
        jwt: &str,
        device_id: &str,
        plan: &str,
        user_name: &str,
        user_email: &str,
        orgs_json: Option<&str>,
    ) -> Result<AccountConnection, String> {
        let _changing = self.changing.lock().await;
        self.org_token_cache.lock().await.clear();

        let claims = super::jwt::decode_jwt_claims(jwt).or_else(|_| {
            // WHY: The cloud issues device JWTs without organization claims.
            decode_device_jwt_claims(jwt)
        })?;

        let org_memberships =
            orgs_json.and_then(|s| serde_json::from_str::<Vec<OrgMembership>>(s).ok());

        // WHY: the token is stored under the device id before the row that names it, so a crash
        // between the two leaves a token nothing reads, never a row paired with another's token.
        self.tokens.save(
            TokenKind::Account,
            device_id,
            &StoredToken {
                token: jwt.to_string(),
                expires_at: Some(claims.exp),
            },
        )?;
        let now = chrono::Utc::now().timestamp() as i32;

        let plan = canonical_plan(plan);

        let db_account = DbAccount {
            user_id: claims.sub.clone(),
            email: user_email.to_string(),
            name: user_name.to_string(),
            device_id: device_id.to_string(),
            plan: plan.clone(),
            org_memberships: org_memberships
                .as_ref()
                .and_then(|m| serde_json::to_string(m).ok()),
            connected_at: now,
            updated_at: now,
            sign_in_required_at: None,
        };

        upsert_account(&self.db, db_account).await?;
        if let Err(error) = self
            .tokens
            .forget_except(TokenKind::Account, Some(device_id))
        {
            log::warn!("an earlier account's token could not be deleted: {error}");
        }

        let connection = AccountConnection {
            user_id: claims.sub,
            email: user_email.to_string(),
            name: user_name.to_string(),
            device_id: device_id.to_string(),
            plan,
            org_memberships: org_memberships.unwrap_or_default(),
            connected_at: now as i64,
            sign_in_required_at: None,
        };

        announce_change(&*self.emitter, "upsert");

        self.start_refresh().await;

        Ok(connection)
    }

    pub async fn disconnect(&self) -> Result<(), String> {
        let _changing = self.changing.lock().await;
        // WHY: with the store unreadable the token can be neither revoked on the server nor deleted
        // here, so signing out would only look done.
        let jwt = current_jwt(&self.db, &*self.tokens)
            .await
            .map_err(|error| format!("Cannot sign out now: {error}"))?;
        let mut handle = self.refresh_handle.lock().await;
        *handle = None;

        if let Some(jwt) = jwt {
            if let Ok(Some(connection)) = get_account_connection(&self.db).await {
                let url = self.api_config.device_url(&connection.device_id);
                match cairn_tls::client()
                    .delete(&url)
                    .timeout(std::time::Duration::from_secs(5))
                    .bearer_auth(&jwt)
                    .send()
                    .await
                {
                    Ok(resp) if resp.status().is_success() => {
                        log::info!("Device deactivated on server: {}", connection.device_id);
                    }
                    Ok(resp) => {
                        log::warn!(
                            "Device deactivation returned {}: {}",
                            resp.status(),
                            resp.text().await.unwrap_or_default()
                        );
                    }
                    Err(e) => {
                        log::warn!(
                            "Device deactivation request failed (proceeding with local disconnect): {}",
                            e
                        );
                    }
                }
            }
        }

        self.org_token_cache.lock().await.clear();

        self.tokens.forget_except(TokenKind::Account, None)?;
        delete_account(&self.db).await?;

        announce_change(&*self.emitter, "delete");
        let _ = self
            .emitter
            .emit("account-disconnected", serde_json::json!({}));

        Ok(())
    }

    pub fn get_connection(&self) -> Result<Option<AccountConnection>, String> {
        let db = self.db.clone();
        block_on_account_db(async move { get_account_connection(&db).await })
    }

    pub fn get_jwt(&self) -> Result<Option<String>, String> {
        let (db, tokens) = (self.db.clone(), self.tokens.clone());
        block_on_account_db(async move { current_jwt(&db, &*tokens).await })
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn store_token_for_test(&self, jwt: &str, expires_in: i64) {
        let connection = get_account_connection(&self.db).await.unwrap().unwrap();
        let held = StoredToken {
            token: jwt.to_string(),
            expires_at: Some(chrono::Utc::now().timestamp() + expires_in),
        };
        self.tokens
            .save(TokenKind::Account, &connection.device_id, &held)
            .unwrap();
    }

    async fn start_refresh(&self) {
        let mut handle = self.refresh_handle.lock().await;

        *handle = None;

        let (cancel_tx, cancel_rx) = watch::channel(false);
        *handle = Some(RefreshHandle { cancel_tx });

        let db = self.db.clone();
        let emitter = self.emitter.clone();
        let api_config = self.api_config.clone();
        let tokens = self.tokens.clone();
        let changing = self.changing.clone();
        cairn_common::task::spawn(refresh_loop(
            db, tokens, emitter, changing, cancel_rx, api_config,
        ));
    }

    pub async fn start_refresh_if_connected(&self) {
        let has_account = match get_account_connection(&self.db).await {
            Ok(account) => account.is_some(),
            Err(error) => {
                log::error!("Failed to load account connection: {}", error);
                return;
            }
        };

        if has_account {
            self.start_refresh().await;
            log::info!("Started account JWT refresh task");
        }
    }

    pub async fn stop(&self) {
        let mut handle = self.refresh_handle.lock().await;
        *handle = None;
    }
}

fn announce_change(emitter: &dyn EventEmitter, action: &str) {
    for table in ["account", crate::db::OPERATOR_HOLDS_TABLE] {
        let _ = emitter.emit(
            "db-change",
            serde_json::json!({"table": table, "action": action}),
        );
    }
}

#[derive(PartialEq, Eq)]
enum Renewal {
    Renewed(StoredToken),
    Refused,
    Failed,
}

async fn renew(client: &reqwest::Client, api_config: &crate::api::ApiConfig, jwt: &str) -> Renewal {
    let failed = |reason: String| {
        log::warn!("Account JWT refresh failed: {reason}");
        Renewal::Failed
    };
    let resp = match client
        .post(api_config.device_refresh_url())
        .bearer_auth(jwt)
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(e) => return failed(e.to_string()),
    };
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        return if refuses_renewal(status, &body) {
            log::warn!("Account JWT refresh refused: {status} - {body}");
            Renewal::Refused
        } else {
            failed(format!("{status} - {body}"))
        };
    }
    let body = match resp.json::<serde_json::Value>().await {
        Ok(body) => body,
        Err(e) => return failed(format!("unreadable response: {e}")),
    };
    let (Some(token), Some(expires_at)) = (body["token"].as_str(), body["expires_at"].as_str())
    else {
        return failed("200 response missing token/expires_at".to_string());
    };
    let expires_at = chrono::DateTime::parse_from_rfc3339(expires_at)
        .map(|at| at.timestamp())
        .unwrap_or_else(|_| chrono::Utc::now().timestamp() + 3600);
    Renewal::Renewed(StoredToken {
        token: token.to_string(),
        expires_at: Some(expires_at),
    })
}

// WHY: a proxy or a half-finished deployment can answer 404 too, so only the API's own words say
// that this device is gone.
fn refuses_renewal(status: reqwest::StatusCode, body: &str) -> bool {
    match status {
        reqwest::StatusCode::UNAUTHORIZED => true,
        reqwest::StatusCode::NOT_FOUND => serde_json::from_str::<serde_json::Value>(body)
            .is_ok_and(|body| body["error"] == "Device not found"),
        _ => false,
    }
}

async fn settle_renewal(
    db: &DbState,
    tokens: &dyn AccountTokens,
    emitter: &dyn EventEmitter,
    changing: &Mutex<()>,
    (device_id, jwt): (&str, &str),
    refusals: &mut u32,
    renewal: Renewal,
) {
    let _changing = changing.lock().await;
    if renewal != Renewal::Failed {
        match account_token(db, tokens).await {
            Ok(Some((device, held))) if device == device_id && held.token == jwt => {}
            Ok(_) => {
                *refusals = 0;
                return;
            }
            Err(e) => {
                log::warn!("Account refresh: the JWT cannot be read yet: {e}");
                return;
            }
        }
    }
    let required = match renewal {
        Renewal::Failed => {
            *refusals = 0;
            return;
        }
        Renewal::Renewed(renewed) => {
            *refusals = 0;
            if let Err(e) = tokens.save(TokenKind::Account, device_id, &renewed) {
                log::warn!("Account JWT refresh failed: the new JWT was not saved: {e}");
                return;
            }
            log::info!("Account JWT refreshed successfully");
            false
        }
        Renewal::Refused => {
            *refusals += 1;
            if *refusals < MAX_REFUSALS {
                return;
            }
            true
        }
    };
    match set_sign_in_required(db, device_id, required).await {
        Ok(true) => {
            if required {
                log::error!("The Cairn account's renewal was refused; it needs signing in again");
            }
            announce_change(emitter, "upsert");
            let _ = emitter.emit("account-updated", serde_json::json!({}));
        }
        Ok(false) => {}
        Err(e) => log::warn!("Account refresh: {e}"),
    }
}

async fn set_sign_in_required(
    db: &DbState,
    device_id: &str,
    required: bool,
) -> Result<bool, String> {
    let device_id = device_id.to_string();
    let at = required.then(|| chrono::Utc::now().timestamp());
    db.local
        .write(move |conn| {
            let device_id = device_id.clone();
            Box::pin(async move {
                let changed = conn
                    .execute(
                        "UPDATE account SET sign_in_required_at = ?1
                         WHERE device_id = ?2 AND (sign_in_required_at IS NULL) = (?1 IS NOT NULL)",
                        (at, device_id.as_str()),
                    )
                    .await?;
                Ok(changed > 0)
            })
        })
        .await
        .map_err(|error| account_db_error("Failed to record whether a sign-in is needed", error))
}

async fn refresh_loop(
    db: Arc<DbState>,
    tokens: Arc<dyn AccountTokens>,
    emitter: Arc<dyn EventEmitter>,
    changing: Arc<Mutex<()>>,
    mut cancel_rx: watch::Receiver<bool>,
    api_config: crate::api::ApiConfig,
) {
    let mut refusals: u32 = 0;
    cairn_tls::ready().await;
    let client = cairn_tls::client().clone();
    // WHY: the API renews a device token for only five minutes past its one-hour life, so waiting a
    // whole interval after a restart can outlive the token and sign the account out.
    let mut wait = tokio::time::Duration::ZERO;

    loop {
        let sleep = tokio::time::sleep(std::mem::replace(
            &mut wait,
            tokio::time::Duration::from_secs(CHECK_INTERVAL_SECS),
        ));
        tokio::select! {
            _ = sleep => {},
            _ = cancel_rx.changed() => {
                if *cancel_rx.borrow() {
                    log::info!("Account JWT refresh task cancelled");
                    return;
                }
            }
        }

        let (device_id, held) = match account_token(&db, &*tokens).await {
            Ok(Some(found)) => found,
            Ok(None) => {
                log::debug!("No readable account JWT, skipping refresh");
                continue;
            }
            Err(e) => {
                log::warn!("Account refresh: the JWT cannot be read yet: {}", e);
                wait = tokio::time::Duration::from_secs(STORE_RETRY_SECS);
                continue;
            }
        };
        let jwt = held.token;

        reconcile_org_memberships(&db, &emitter, &client, &api_config, &jwt).await;

        let expires_at = match held.expires_at {
            Some(exp) => exp,
            None => continue,
        };

        let now = chrono::Utc::now().timestamp();
        let time_until_expiry = expires_at - now;

        if time_until_expiry > REFRESH_THRESHOLD_SECS {
            log::debug!(
                "Account JWT still valid for {} minutes, no refresh needed",
                time_until_expiry / 60
            );
            refusals = 0;
            continue;
        }

        log::info!(
            "Account JWT expires in {} minutes, refreshing...",
            time_until_expiry / 60
        );

        let renewal = renew(&client, &api_config, &jwt).await;
        settle_renewal(
            &db,
            &*tokens,
            &*emitter,
            &changing,
            (&device_id, &jwt),
            &mut refusals,
            renewal,
        )
        .await;
    }
}

async fn reconcile_org_memberships(
    db: &DbState,
    emitter: &Arc<dyn EventEmitter>,
    client: &reqwest::Client,
    api_config: &crate::api::ApiConfig,
    device_jwt: &str,
) {
    let fetched = match fetch_org_memberships(client, api_config, device_jwt).await {
        Ok(memberships) => memberships,
        Err(error) => {
            log::debug!("Account refresh: org membership fetch skipped: {error}");
            return;
        }
    };

    let stored = match get_account_connection(db).await {
        Ok(Some(conn)) => conn.org_memberships,
        _ => return,
    };

    if memberships_match(&stored, &fetched) {
        return;
    }

    let json = match serde_json::to_string(&fetched) {
        Ok(json) => json,
        Err(error) => {
            log::warn!("Account refresh: failed to serialize memberships: {error}");
            return;
        }
    };

    if let Err(error) = update_org_memberships(db, &json).await {
        log::warn!("Account refresh: failed to persist memberships: {error}");
        return;
    }

    log::info!(
        "Account org memberships changed ({} team(s)); emitting account-updated",
        fetched.len()
    );
    let _ = emitter.emit(
        "db-change",
        serde_json::json!({"table": "account", "action": "upsert"}),
    );
    let _ = emitter.emit("account-updated", serde_json::json!({}));
}

async fn fetch_org_memberships(
    client: &reqwest::Client,
    api_config: &crate::api::ApiConfig,
    device_jwt: &str,
) -> Result<Vec<OrgMembership>, String> {
    let resp = client
        .get(api_config.device_orgs_url())
        .bearer_auth(device_jwt)
        .send()
        .await
        .map_err(|e| format!("request failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("orgs endpoint returned {}", resp.status()));
    }
    let body: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| format!("parse failed: {e}"))?;
    let orgs = body
        .get("orgs")
        .cloned()
        .unwrap_or_else(|| serde_json::Value::Array(Vec::new()));
    serde_json::from_value(orgs).map_err(|e| format!("deserialize orgs failed: {e}"))
}

fn memberships_match(a: &[OrgMembership], b: &[OrgMembership]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut a: Vec<(&str, &str, &str)> = a
        .iter()
        .map(|m| (m.org_id.as_str(), m.org_name.as_str(), m.role.as_str()))
        .collect();
    let mut b: Vec<(&str, &str, &str)> = b
        .iter()
        .map(|m| (m.org_id.as_str(), m.org_name.as_str(), m.role.as_str()))
        .collect();
    a.sort_unstable();
    b.sort_unstable();
    a == b
}

async fn update_org_memberships(db: &DbState, memberships_json: &str) -> Result<(), String> {
    let json = memberships_json.to_string();
    db.local
        .write(|conn| {
            let json = json.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE account SET org_memberships = ?1, updated_at = ?2",
                    (json.as_str(), chrono::Utc::now().timestamp()),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| account_db_error("Failed to update org memberships", error))?;
    Ok(())
}

async fn upsert_account(db: &DbState, account: DbAccount) -> Result<(), String> {
    db.local
        .write(|conn| {
            let account = account.clone();
            Box::pin(async move {
                conn.execute("DELETE FROM account", ()).await?;
                conn.execute(
                    "INSERT INTO account (
                        user_id,
                        email,
                        name,
                        device_id,
                        plan,
                        org_memberships,
                        connected_at,
                        updated_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    (
                        account.user_id.as_str(),
                        account.email.as_str(),
                        account.name.as_str(),
                        account.device_id.as_str(),
                        account.plan.as_str(),
                        account.org_memberships.as_deref(),
                        i64::from(account.connected_at),
                        i64::from(account.updated_at),
                    ),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| account_db_error("Failed to upsert account", error))
}

async fn delete_account(db: &DbState) -> Result<(), String> {
    db.local
        .write(|conn| {
            Box::pin(async move {
                conn.execute("DELETE FROM account", ()).await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| account_db_error("Failed to delete account", error))
}

async fn get_account_connection(db: &DbState) -> Result<Option<AccountConnection>, String> {
    db.local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT
                            user_id,
                            email,
                            name,
                            device_id,
                            plan,
                            org_memberships,
                            connected_at,
                            updated_at,
                            sign_in_required_at
                         FROM account
                         LIMIT 1",
                        (),
                    )
                    .await?;

                rows.next()
                    .await?
                    .map(|row| DbAccount::from_row(&row).map(AccountConnection::from))
                    .transpose()
            })
        })
        .await
        .map_err(|error| account_db_error("Failed to get account", error))
}

async fn account_token(
    db: &DbState,
    tokens: &dyn AccountTokens,
) -> Result<Option<(String, StoredToken)>, String> {
    let Some(connection) = get_account_connection(db).await? else {
        return Ok(None);
    };
    let held = tokens.load(TokenKind::Account, &connection.device_id)?;
    Ok(held.map(|held| (connection.device_id, held)))
}

async fn current_jwt(db: &DbState, tokens: &dyn AccountTokens) -> Result<Option<String>, String> {
    let now = chrono::Utc::now().timestamp();
    Ok(account_token(db, tokens)
        .await?
        .filter(|(_, held)| held.expires_at.is_none_or(|at| at > now))
        .map(|(_, held)| held.token))
}

fn account_db_error(context: &str, error: DbError) -> String {
    format!("{context}: {error}")
}

fn block_on_account_db<T>(
    future: impl Future<Output = Result<T, String>> + Send + 'static,
) -> Result<T, String>
where
    T: Send + 'static,
{
    crate::storage::run_db_blocking(move || future)
}

fn decode_device_jwt_claims(jwt: &str) -> Result<super::jwt::JwtClaims, String> {
    use base64::Engine as _;

    let parts: Vec<&str> = jwt.split('.').collect();
    if parts.len() != 3 {
        return Err("Invalid JWT format".to_string());
    }

    let payload_bytes = base64::engine::general_purpose::STANDARD
        .decode(parts[1])
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(parts[1]))
        .map_err(|e| format!("Failed to decode JWT payload: {}", e))?;

    let payload: serde_json::Value = serde_json::from_slice(&payload_bytes)
        .map_err(|e| format!("Failed to parse JWT payload: {}", e))?;

    Ok(super::jwt::JwtClaims {
        sub: payload["sub"]
            .as_str()
            .ok_or("Missing 'sub' claim")?
            .to_string(),
        org_id: payload["org_id"].as_str().unwrap_or("").to_string(),
        org_role: payload["org_role"].as_str().unwrap_or("").to_string(),
        exp: payload["exp"].as_i64().ok_or("Missing 'exp' claim")?,
        name: payload["name"].as_str().map(|s| s.to_string()),
        email: payload["email"].as_str().map(|s| s.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account::tokens::MemoryTokens;
    use base64::Engine as _;

    fn make_jwt(payload: &serde_json::Value) -> String {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(r#"{"alg":"EdDSA","typ":"JWT"}"#);
        let payload_b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(payload).unwrap());
        let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("fake-sig");
        format!("{}.{}.{}", header, payload_b64, signature)
    }

    async fn account_db(name: &str) -> Arc<DbState> {
        let local = crate::storage::migrated_test_db(name).await;
        let search =
            crate::storage::SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep())
                .unwrap();
        let db = Arc::new(DbState::new(Arc::new(local), Arc::new(search)));
        upsert_account(
            &db,
            DbAccount {
                user_id: "u".into(),
                email: "e".into(),
                name: "n".into(),
                device_id: "d".into(),
                plan: "free".into(),
                org_memberships: None,
                connected_at: 1,
                updated_at: 1,
                sign_in_required_at: None,
            },
        )
        .await
        .unwrap();
        db
    }

    fn stored(token: &str, expires_in: i64) -> StoredToken {
        StoredToken {
            token: token.into(),
            expires_at: Some(chrono::Utc::now().timestamp() + expires_in),
        }
    }

    #[tokio::test]
    async fn an_unavailable_store_neither_signs_out_nor_reads_as_signed_out() {
        let db = account_db("account-store-unavailable.db").await;
        let tokens = Arc::new(MemoryTokens::default());
        tokens
            .save(TokenKind::Account, "d", &stored("held", 3600))
            .unwrap();
        let manager = AccountManager::new(
            db.clone(),
            Arc::new(crate::services::testing::CapturingEmitter::new()),
        )
        .with_tokens(tokens.clone());
        tokens.set_unavailable(true);
        assert!(manager.get_jwt().unwrap_err().contains("locked"));
        assert!(manager.disconnect().await.is_err());
        assert!(manager.get_connection().unwrap().is_some());
        tokens.set_unavailable(false);
        assert_eq!(manager.get_jwt().unwrap().as_deref(), Some("held"));
    }

    #[tokio::test]
    async fn signing_in_replaces_the_row_and_forgets_the_earlier_token() {
        let db = account_db("account-replaced.db").await;
        let tokens = Arc::new(MemoryTokens::default());
        tokens
            .save(TokenKind::Account, "d", &stored("earlier", 3600))
            .unwrap();
        let manager = AccountManager::new(
            db.clone(),
            Arc::new(crate::services::testing::CapturingEmitter::new()),
        )
        .with_tokens(tokens.clone());
        let jwt = make_jwt(&serde_json::json!({"sub": "user-2", "exp": 9999999999_i64}));
        manager
            .connect_with_jwt(&jwt, "d2", "team", "N", "n@e", None)
            .await
            .unwrap();
        manager.stop().await;
        assert_eq!(manager.get_connection().unwrap().unwrap().device_id, "d2");
        assert_eq!(manager.get_jwt().unwrap(), Some(jwt));
        assert!(tokens.load(TokenKind::Account, "d").unwrap().is_none());
    }

    #[tokio::test]
    async fn a_token_near_expiry_is_renewed_when_the_refresh_task_starts() {
        use std::io::{BufRead, BufReader, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let api = crate::api::ApiConfig::at(format!("http://{}", listener.local_addr().unwrap()));
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut line = String::new();
                while line != "\r\n" {
                    line.clear();
                    if reader.read_line(&mut line).unwrap() == 0 {
                        break;
                    }
                }
                let body = if request.contains("refresh") {
                    r#"{"token":"renewed","expires_at":"2099-01-01T00:00:00Z"}"#
                } else {
                    r#"{"orgs":[]}"#
                };
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });

        let db = account_db("account-startup-renewal.db").await;
        let tokens = Arc::new(MemoryTokens::default());
        tokens
            .save(TokenKind::Account, "d", &stored("near-expiry", 15 * 60))
            .unwrap();
        let (_cancel, cancelled) = watch::channel(false);
        let emitter = Arc::new(crate::services::testing::CapturingEmitter::new());
        let task = tokio::spawn(refresh_loop(
            db.clone(),
            tokens.clone(),
            emitter,
            Arc::default(),
            cancelled,
            api,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while current_jwt(&db, &*tokens).await.unwrap().as_deref() != Some("renewed") {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the token is renewed without waiting for an interval");
        task.abort();
    }

    async fn answering(status: u16, body: &'static str) -> crate::api::ApiConfig {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        cairn_common::task::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _ = stream.read(&mut [0; 4096]).await;
                let reply = format!(
                    "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(reply.as_bytes()).await;
            }
        });
        crate::api::ApiConfig::at(format!("http://{address}"))
    }

    struct Renewing {
        db: Arc<DbState>,
        tokens: MemoryTokens,
        emitter: crate::services::testing::CapturingEmitter,
        refusals: u32,
    }

    impl Renewing {
        async fn start(name: &str) -> Self {
            cairn_tls::ready().await;
            let tokens = MemoryTokens::default();
            tokens
                .save(TokenKind::Account, "d", &stored("held", 60))
                .unwrap();
            Self {
                db: account_db(name).await,
                tokens,
                emitter: crate::services::testing::CapturingEmitter::new(),
                refusals: 0,
            }
        }

        async fn attempt(&mut self, api: &crate::api::ApiConfig) {
            let renewal = renew(cairn_tls::client(), api, "held").await;
            self.settle(renewal).await;
        }

        async fn settle(&mut self, renewal: Renewal) {
            settle_renewal(
                &self.db,
                &self.tokens,
                &self.emitter,
                &Mutex::new(()),
                ("d", "held"),
                &mut self.refusals,
                renewal,
            )
            .await;
        }

        async fn asked_at(&self) -> Option<i64> {
            get_account_connection(&self.db)
                .await
                .unwrap()
                .expect("the account stays")
                .sign_in_required_at
        }

        fn events(&self) -> Vec<String> {
            self.emitter
                .captured()
                .into_iter()
                .map(|(name, _)| name)
                .collect()
        }
    }

    #[tokio::test]
    async fn three_refusals_keep_the_account_and_ask_once_until_a_renewal_works() {
        for (name, status, body) in [
            (
                "account-refused-401.db",
                401,
                r#"{"error":"Invalid or expired token"}"#,
            ),
            (
                "account-refused-404.db",
                404,
                r#"{"error":"Device not found"}"#,
            ),
        ] {
            let mut renewing = Renewing::start(name).await;
            let refusing = answering(status, body).await;
            renewing.attempt(&refusing).await;
            renewing.attempt(&refusing).await;
            assert_eq!(renewing.asked_at().await, None);
            renewing.attempt(&refusing).await;
            let asked = renewing.asked_at().await;
            assert!(asked.is_some());
            let announced = renewing.events();
            assert!(!announced.contains(&"account-disconnected".to_string()));

            renewing.refusals = 0;
            for _ in 0..4 {
                renewing.attempt(&refusing).await;
            }
            assert_eq!(
                renewing.asked_at().await,
                asked,
                "asked once, across a restart"
            );
            assert_eq!(renewing.events(), announced);
            let held = renewing.tokens.load(TokenKind::Account, "d").unwrap();
            assert_eq!(held.unwrap().token, "held");

            let working = answering(
                200,
                r#"{"token":"renewed","expires_at":"2099-01-01T00:00:00Z"}"#,
            )
            .await;
            renewing.attempt(&working).await;
            assert_eq!(renewing.asked_at().await, None);
        }
    }

    #[tokio::test]
    async fn a_failure_between_refusals_starts_the_count_again_but_keeps_a_standing_request() {
        let mut renewing = Renewing::start("account-mixed-answers.db").await;
        let refusing = answering(401, "{}").await;
        let unavailable = answering(503, "unavailable").await;
        let forbidden = answering(403, "{}").await;
        for api in [&refusing, &unavailable, &refusing, &forbidden, &refusing] {
            renewing.attempt(api).await;
        }
        renewing.attempt(&refusing).await;
        assert_eq!(renewing.asked_at().await, None);
        renewing.attempt(&refusing).await;
        let asked = renewing.asked_at().await;
        assert!(asked.is_some());
        renewing.attempt(&unavailable).await;
        assert_eq!(renewing.asked_at().await, asked);
    }

    #[tokio::test]
    async fn a_renewal_answered_after_the_account_changed_changes_nothing() {
        let answers = [
            (401, "{}"),
            (
                200,
                r#"{"token":"renewed-late","expires_at":"2099-01-01T00:00:00Z"}"#,
            ),
        ];
        for (status, body) in answers {
            for signed_out in [false, true] {
                let mut renewing =
                    Renewing::start(&format!("account-overtaken-{status}-{signed_out}.db")).await;
                renewing.refusals = MAX_REFUSALS - 1;
                let api = answering(status, body).await;
                let late = renew(cairn_tls::client(), &api, "held").await;
                assert!(late != Renewal::Failed);
                if signed_out {
                    renewing
                        .tokens
                        .forget_except(TokenKind::Account, None)
                        .unwrap();
                    delete_account(&renewing.db).await.unwrap();
                } else {
                    renewing
                        .tokens
                        .save(TokenKind::Account, "d", &stored("signed-in-again", 3600))
                        .unwrap();
                }
                renewing.settle(late).await;
                let held = renewing.tokens.load(TokenKind::Account, "d").unwrap();
                assert_eq!(
                    held.map(|held| held.token).as_deref(),
                    (!signed_out).then_some("signed-in-again"),
                    "{status}"
                );
                if !signed_out {
                    assert_eq!(renewing.asked_at().await, None);
                }
                assert_eq!(renewing.refusals, 0);
                assert!(renewing.events().is_empty());
            }
        }
    }

    #[tokio::test]
    async fn a_failure_that_is_no_refusal_neither_asks_nor_announces() {
        let mut renewing = Renewing::start("account-renewal-failed.db").await;
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let unreachable =
            crate::api::ApiConfig::at(format!("http://{}", closed.local_addr().unwrap()));
        drop(closed);
        for api in [
            unreachable,
            answering(503, "unavailable").await,
            answering(403, r#"{"error":"connect_device is not included"}"#).await,
            answering(404, "<html>not found</html>").await,
            answering(404, r#"{"error":"User not found"}"#).await,
            answering(200, "not json").await,
        ] {
            for _ in 0..3 {
                renewing.attempt(&api).await;
            }
        }
        assert_eq!(renewing.asked_at().await, None);
        assert!(renewing.events().is_empty());
    }

    #[test]
    fn refresh_threshold_exceeds_check_interval() {
        assert!(REFRESH_THRESHOLD_SECS > CHECK_INTERVAL_SECS as i64);
    }

    #[test]
    fn decode_device_jwt_with_all_fields() {
        let payload = serde_json::json!({
            "sub": "user-123",
            "exp": 9999999999_i64,
            "name": "Alice",
            "email": "alice@example.com",
            "type": "device",
            "device_id": "dev-1",
        });

        let jwt = make_jwt(&payload);
        let claims = decode_device_jwt_claims(&jwt).unwrap();

        assert_eq!(claims.sub, "user-123");
        assert_eq!(claims.exp, 9999999999);
        assert_eq!(claims.name, Some("Alice".to_string()));
        assert_eq!(claims.email, Some("alice@example.com".to_string()));
        assert_eq!(claims.org_id, "");
        assert_eq!(claims.org_role, "");
    }

    #[test]
    fn decode_device_jwt_missing_sub_fails() {
        let payload = serde_json::json!({
            "exp": 9999999999_i64,
        });
        let jwt = make_jwt(&payload);
        let result = decode_device_jwt_claims(&jwt);
        assert!(result.is_err());
    }

    #[test]
    fn decode_device_jwt_missing_exp_fails() {
        let payload = serde_json::json!({
            "sub": "user-123",
        });
        let jwt = make_jwt(&payload);
        let result = decode_device_jwt_claims(&jwt);
        assert!(result.is_err());
    }

    #[test]
    fn decode_device_jwt_invalid_format_fails() {
        assert!(decode_device_jwt_claims("only.two").is_err());
        assert!(decode_device_jwt_claims("").is_err());
    }

    #[test]
    fn decode_device_jwt_invalid_base64_fails() {
        let result = decode_device_jwt_claims("header.!!!invalid!!!.sig");
        assert!(result.is_err());
    }

    fn membership(id: &str, name: &str, role: &str) -> OrgMembership {
        OrgMembership {
            org_id: id.to_string(),
            org_name: name.to_string(),
            role: role.to_string(),
        }
    }

    #[test]
    fn memberships_match_is_order_insensitive() {
        let a = vec![
            membership("o1", "One", "member"),
            membership("o2", "Two", "owner"),
        ];
        let b = vec![
            membership("o2", "Two", "owner"),
            membership("o1", "One", "member"),
        ];
        assert!(memberships_match(&a, &b));
    }

    #[test]
    fn memberships_match_detects_join_leave_and_rename() {
        let base = vec![membership("o1", "One", "member")];
        assert!(!memberships_match(
            &base,
            &[
                membership("o1", "One", "member"),
                membership("o2", "Two", "member")
            ]
        ));
        assert!(!memberships_match(
            &base,
            &[membership("o1", "Renamed", "member")]
        ));
        assert!(!memberships_match(
            &base,
            &[membership("o1", "One", "owner")]
        ));
    }

    #[test]
    fn decode_device_jwt_standard_base64_also_works() {
        let payload = serde_json::json!({
            "sub": "user-std",
            "exp": 1234567890_i64,
        });
        let payload_b64 =
            base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&payload).unwrap());
        let jwt = format!("header.{}.sig", payload_b64);

        let claims = decode_device_jwt_claims(&jwt).unwrap();
        assert_eq!(claims.sub, "user-std");
    }
}
