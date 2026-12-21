use cairn_packs::server_config::{CatalogOAuthContext, CredentialGeneration};
use keyring::Entry;
use serde::{Deserialize, Serialize};

use super::{
    fetch_auth_server_metadata, refresh_access_token, resource_covers, revoke_token, RevokeError,
    TokenKind, TokenRequestError, TokenSet, EXPIRY_SKEW_SECS,
};
use crate::config::credential_witness::{self, CredentialMutationGuard};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PendingAuthorization {
    pub state: String,
    pub code_verifier: String,
    pub created_at: i64,
}

pub fn save_pending(key: &str, pending: &PendingAuthorization) -> Result<(), String> {
    let blob = serde_json::to_string(pending)
        .map_err(|e| format!("Failed to serialize pending OAuth authorization: {e}"))?;
    let _mutation = KeychainMutation::new(key);
    entry(key)?
        .set_password(&blob)
        .map_err(|e| format!("Failed to store pending OAuth authorization: {e}"))
}

pub fn take_pending(key: &str) -> Result<Option<PendingAuthorization>, String> {
    let Some(raw) = crate::config::keychain_read::read(&service(), key)
        .map_err(|e| format!("Failed to read pending OAuth authorization: {e}"))?
    else {
        return Ok(None);
    };
    let _mutation = KeychainMutation::new(key);
    entry(key)?
        .delete_credential()
        .map_err(|e| format!("Failed to clear pending OAuth authorization: {e}"))?;
    serde_json::from_str(&raw)
        .map(Some)
        .map_err(|e| format!("Stored pending OAuth authorization is corrupt: {e}"))
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StoredAuth {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,
    pub resource: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registration_endpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revocation_endpoint: Option<String>,
    pub client_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,
    pub access_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub needs_scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rejected_at: Option<i64>,
}

impl StoredAuth {
    fn is_expired(&self) -> bool {
        match self.expires_at {
            Some(expires_at) => chrono::Utc::now().timestamp() + EXPIRY_SKEW_SECS >= expires_at,
            None => false,
        }
    }

    fn apply_tokens(&mut self, tokens: TokenSet) {
        self.rejected_at = None;
        self.access_token = tokens.access_token;
        if tokens.refresh_token.is_some() {
            self.refresh_token = tokens.refresh_token;
        }
        self.expires_at = tokens.expires_at;
        if let Some(scope) = tokens.scope {
            let granted: Vec<String> = scope.split_whitespace().map(str::to_string).collect();
            if !granted.is_empty() {
                self.scopes = granted;
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct OAuthStatus {
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    needs_scopes: Vec<String>,
}

impl OAuthStatus {
    fn authorized(scopes: Vec<String>, needs_scopes: Vec<String>) -> Self {
        let (state, detail) = if needs_scopes.is_empty() {
            ("authorized", None)
        } else {
            ("authorized", Some("Additional scopes required".to_string()))
        };
        Self {
            state: state.to_string(),
            detail,
            scopes,
            needs_scopes,
        }
    }

    pub fn needs_auth() -> Self {
        Self {
            state: "needs_auth".to_string(),
            detail: None,
            scopes: Vec::new(),
            needs_scopes: Vec::new(),
        }
    }

    fn rejected() -> Self {
        Self {
            detail: Some(
                "The server rejected the stored authorization. Authorize again to reconnect."
                    .to_string(),
            ),
            ..Self::needs_auth()
        }
    }

    pub fn error(detail: String) -> Self {
        Self {
            state: "error".to_string(),
            detail: Some(detail),
            scopes: Vec::new(),
            needs_scopes: Vec::new(),
        }
    }

    pub fn none() -> Self {
        Self {
            state: "none".to_string(),
            detail: None,
            scopes: Vec::new(),
            needs_scopes: Vec::new(),
        }
    }
}

fn service() -> String {
    format!(
        "computer.cairn.mcp-oauth.{}",
        cairn_common::paths::env_str()
    )
}

fn entry(server: &str) -> Result<Entry, String> {
    Entry::new(&service(), server).map_err(|e| format!("Failed to open keychain entry: {e}"))
}

// WHY: a keychain read already in flight may hold the pre-mutation value, so active
// in-flight reads are invalidated before the write and again on drop, even on unwind.
struct KeychainMutation<'a>(&'a str);

impl<'a> KeychainMutation<'a> {
    fn new(account: &'a str) -> Self {
        crate::config::keychain_read::invalidate(&service(), account);
        Self(account)
    }
}

impl Drop for KeychainMutation<'_> {
    fn drop(&mut self) {
        crate::config::keychain_read::invalidate(&service(), self.0);
    }
}

// WHY: untagged so unwrapped legacy keychain records still parse; the envelopes deny
// unknown fields so a malformed or combined envelope fails as corrupt instead of
// matching another variant.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum StoredEntry {
    Tombstone(Tombstone),
    Witnessed(WitnessedAuth),
    Legacy(StoredAuth),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Tombstone {
    tombstone: CredentialGeneration,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WitnessedAuth {
    auth: StoredAuth,
    generation: CredentialGeneration,
}

enum Current {
    Absent,
    Tombstone(CredentialGeneration),
    Witnessed(StoredAuth, CredentialGeneration),
    Legacy(StoredAuth),
    Corrupt,
    Unavailable(String),
}

fn read_current(server: &str) -> (Current, Option<String>) {
    let raw = match crate::config::keychain_read::read(&service(), server)
        .map_err(|e| format!("Failed to read OAuth tokens for {server} from keychain: {e}"))
    {
        Ok(Some(raw)) => raw,
        Ok(None) => return (Current::Absent, None),
        Err(e) => return (Current::Unavailable(e), None),
    };
    let current = match serde_json::from_str::<StoredEntry>(&raw) {
        Ok(StoredEntry::Tombstone(Tombstone { tombstone })) => Current::Tombstone(tombstone),
        Ok(StoredEntry::Witnessed(WitnessedAuth { auth, generation })) => {
            Current::Witnessed(auth, generation)
        }
        Ok(StoredEntry::Legacy(auth)) => Current::Legacy(auth),
        Err(_) => Current::Corrupt,
    };
    (current, Some(raw))
}

fn next_generation(server: &str, current: &Current) -> Result<CredentialGeneration, String> {
    match current {
        Current::Tombstone(generation) | Current::Witnessed(_, generation) => {
            Ok(CredentialGeneration {
                incarnation: generation.incarnation.clone(),
                counter: generation.counter.checked_add(1).ok_or_else(|| {
                    format!("OAuth credential generation for `{server}` is exhausted")
                })?,
            })
        }
        Current::Absent | Current::Legacy(_) | Current::Corrupt => Ok(CredentialGeneration {
            incarnation: credential_witness::new_incarnation(),
            counter: 0,
        }),
        Current::Unavailable(e) => Err(e.clone()),
    }
}

fn write_entry(
    _guard: &CredentialMutationGuard,
    server: &str,
    value: &StoredEntry,
) -> Result<(), String> {
    let blob = serde_json::to_string(value)
        .map_err(|e| format!("Failed to serialize OAuth record: {e}"))?;
    let _mutation = KeychainMutation::new(server);
    entry(server)?
        .set_password(&blob)
        .map_err(|e| format!("Failed to store OAuth tokens in keychain: {e}"))
}

fn write_auth(
    guard: &CredentialMutationGuard,
    server: &str,
    current: &Current,
    auth: &StoredAuth,
) -> Result<(), String> {
    let generation = next_generation(server, current)?;
    write_entry(
        guard,
        server,
        &StoredEntry::Witnessed(WitnessedAuth {
            auth: auth.clone(),
            generation,
        }),
    )
}

pub fn load(server: &str) -> Result<Option<StoredAuth>, String> {
    match read_current(server).0 {
        Current::Witnessed(auth, _) | Current::Legacy(auth) => Ok(Some(auth)),
        Current::Absent | Current::Tombstone(_) => Ok(None),
        Current::Corrupt => Err(format!("Stored OAuth record for {server} is corrupt")),
        Current::Unavailable(e) => Err(e),
    }
}

pub fn save(server: &str, auth: &StoredAuth) -> Result<(), String> {
    let guard = credential_witness::acquire()?;
    let (current, _) = read_current(server);
    write_auth(&guard, server, &current, auth)
}

pub fn delete(server: &str) -> Result<(), String> {
    remove(server).map(drop)
}

enum Removed {
    Nothing,
    Unreadable,
    Auth(Box<StoredAuth>),
}

fn remove(server: &str) -> Result<Removed, String> {
    let guard = credential_witness::acquire()?;
    let (current, _) = read_current(server);
    let removed = match &current {
        Current::Absent | Current::Tombstone(_) => return Ok(Removed::Nothing),
        Current::Unavailable(e) => return Err(e.clone()),
        Current::Corrupt => Removed::Unreadable,
        Current::Witnessed(auth, _) | Current::Legacy(auth) => {
            Removed::Auth(Box::new(auth.clone()))
        }
    };
    let tombstone = next_generation(server, &current)?;
    write_entry(
        &guard,
        server,
        &StoredEntry::Tombstone(Tombstone { tombstone }),
    )?;
    Ok(removed)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "revocation", content = "detail", rename_all = "snake_case")]
pub enum ProviderRevocation {
    NothingStored,
    Revoked,
    Unsupported,
    Failed(String),
}

impl ProviderRevocation {
    pub fn describe(&self) -> String {
        match self {
            Self::NothingStored => {
                "No OAuth authorization was stored, so there was no grant to revoke.".to_string()
            }
            Self::Revoked => "The authorization server revoked the OAuth grant.".to_string(),
            Self::Unsupported => "The authorization server offers no token revocation, so the \
                 OAuth grant stays live there until it expires; revoke it in the provider's own \
                 settings to end it now."
                .to_string(),
            Self::Failed(cause) => format!(
                "Revoking the OAuth grant at the authorization server failed ({cause}), so it \
                 may still be live there; revoke it in the provider's own settings to be sure."
            ),
        }
    }
}

const REVOCATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

pub async fn sign_out(server: &str) -> Result<ProviderRevocation, String> {
    Ok(match remove(server)? {
        Removed::Nothing => ProviderRevocation::NothingStored,
        Removed::Unreadable => ProviderRevocation::Failed(
            "the stored record was unreadable, so its tokens could not be revoked".to_string(),
        ),
        Removed::Auth(auth) => {
            match tokio::time::timeout(REVOCATION_TIMEOUT, revoke_grant(&auth)).await {
                Ok(outcome) => outcome,
                Err(_) => ProviderRevocation::Failed(format!(
                    "no answer within {}s",
                    REVOCATION_TIMEOUT.as_secs()
                )),
            }
        }
    })
}

async fn revoke_grant(auth: &StoredAuth) -> ProviderRevocation {
    let endpoint = match auth.revocation_endpoint.clone() {
        Some(endpoint) => endpoint,
        None => {
            let Some(issuer) = auth.issuer.as_deref() else {
                return ProviderRevocation::Unsupported;
            };
            match fetch_auth_server_metadata(issuer).await {
                Ok(meta) => match meta.revocation_endpoint {
                    Some(endpoint) => endpoint,
                    None => return ProviderRevocation::Unsupported,
                },
                Err(e) => {
                    return ProviderRevocation::Failed(format!(
                        "could not discover the revocation endpoint: {e}"
                    ))
                }
            }
        }
    };
    let tokens = auth
        .refresh_token
        .iter()
        .map(|token| (token, TokenKind::Refresh))
        .chain(std::iter::once((&auth.access_token, TokenKind::Access)))
        .filter(|(token, _)| !token.is_empty());
    let mut revoked_any = false;
    let mut failures = Vec::new();
    for (token, kind) in tokens {
        let label = match kind {
            TokenKind::Refresh => "refresh token",
            TokenKind::Access => "access token",
        };
        match revoke_token(
            &endpoint,
            &auth.client_id,
            auth.client_secret.as_deref(),
            token,
            kind,
        )
        .await
        {
            Ok(()) => revoked_any = true,
            Err(RevokeError::UnsupportedTokenType) if kind == TokenKind::Access => {}
            Err(RevokeError::UnsupportedTokenType) => {
                failures.push(format!("{label}: unsupported_token_type"))
            }
            Err(RevokeError::Failed(e)) => failures.push(format!("{label}: {e}")),
        }
    }
    match (failures.is_empty(), revoked_any) {
        (true, true) => ProviderRevocation::Revoked,
        (true, false) => ProviderRevocation::Unsupported,
        (false, _) => ProviderRevocation::Failed(failures.join("; ")),
    }
}

fn update(server: &str, change: impl FnOnce(&mut StoredAuth)) -> Result<(), String> {
    let guard = credential_witness::acquire()?;
    let (current, _) = read_current(server);
    let mut auth = match &current {
        Current::Witnessed(auth, _) | Current::Legacy(auth) => auth.clone(),
        Current::Absent | Current::Tombstone(_) | Current::Corrupt => return Ok(()),
        Current::Unavailable(e) => return Err(e.clone()),
    };
    change(&mut auth);
    write_auth(&guard, server, &current, &auth)
}

fn commit_unless_superseded(
    server: &str,
    started_from: &str,
    auth: &StoredAuth,
) -> Result<bool, String> {
    let guard = credential_witness::acquire()?;
    let (current, raw) = read_current(server);
    if let Current::Unavailable(error) = &current {
        return Err(error.clone());
    }
    if raw.as_deref() != Some(started_from) {
        return Ok(false);
    }
    write_auth(&guard, server, &current, auth)?;
    Ok(true)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OAuthWitness {
    Never,
    SignedOut(CredentialGeneration),
    SignedIn(CatalogOAuthContext),
    Unwitnessed,
    Unavailable(String),
}

pub fn witness(server: &str) -> OAuthWitness {
    match read_current(server).0 {
        Current::Absent => OAuthWitness::Never,
        Current::Tombstone(generation) => OAuthWitness::SignedOut(generation),
        Current::Witnessed(auth, generation) => OAuthWitness::SignedIn(CatalogOAuthContext {
            issuer: auth.issuer,
            resource: auth.resource,
            client_id: auth.client_id,
            scopes: auth.scopes,
            generation,
        }),
        Current::Legacy(_) => OAuthWitness::Unwitnessed,
        Current::Corrupt => {
            OAuthWitness::Unavailable(format!("Stored OAuth record for {server} is corrupt"))
        }
        Current::Unavailable(e) => OAuthWitness::Unavailable(e),
    }
}

pub fn status(server: &str) -> OAuthStatus {
    match load(server) {
        Ok(Some(auth)) if auth.rejected_at.is_some() => OAuthStatus::rejected(),
        Ok(Some(auth)) if auth.is_expired() && auth.refresh_token.is_none() => {
            OAuthStatus::needs_auth()
        }
        Ok(Some(auth)) => OAuthStatus::authorized(auth.scopes, auth.needs_scopes),
        Ok(None) => OAuthStatus::needs_auth(),
        Err(error) => OAuthStatus::error(error),
    }
}

pub fn record_scope_step_up(server: &str, required: &[String]) {
    if required.is_empty() {
        return;
    }
    let result = update(server, |auth| {
        let mut union = auth.scopes.clone();
        for scope in required {
            if !union.contains(scope) {
                union.push(scope.clone());
            }
        }
        auth.needs_scopes = union
            .into_iter()
            .filter(|s| !auth.scopes.contains(s))
            .collect();
    });
    if let Err(e) = result {
        log::warn!("Failed to record OAuth scope step-up for {server}: {e}");
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejection {
    Retry,
    NeedsAuth,
    Unchanged,
    Unavailable(String),
}

pub async fn reject(server: &str, presented: Option<&str>, may_refresh: bool) -> Rejection {
    let (mut auth, started_from) = match read_current(server) {
        (Current::Witnessed(auth, _) | Current::Legacy(auth), Some(raw)) => (auth, raw),
        (Current::Unavailable(error), _) => return Rejection::Unavailable(error),
        (Current::Corrupt, _) => {
            return Rejection::Unavailable(format!("Stored OAuth record for {server} is corrupt"))
        }
        _ => return Rejection::Unchanged,
    };
    if auth.rejected_at.is_some() {
        return Rejection::Unchanged;
    }
    let superseded = match presented {
        Some(token) => token != auth.access_token,
        None => !auth.is_expired(),
    };
    if superseded {
        return Rejection::Retry;
    }
    let may_refresh = may_refresh || presented.is_none();

    if let Some(refresh_token) = auth.refresh_token.clone().filter(|_| may_refresh) {
        match refresh_access_token(
            &auth.token_endpoint,
            &auth.client_id,
            auth.client_secret.as_deref(),
            &refresh_token,
            &auth.resource,
            scope_param(&auth.scopes).as_deref(),
        )
        .await
        {
            Ok(tokens) => {
                auth.apply_tokens(tokens);
                return match commit_unless_superseded(server, &started_from, &auth) {
                    Ok(_) => Rejection::Retry,
                    Err(e) => {
                        log::warn!("Failed to persist refreshed OAuth tokens for {server}: {e}");
                        Rejection::Unavailable(e)
                    }
                };
            }
            Err(TokenRequestError::Refused(e)) => {
                log::info!("OAuth refresh for {server} was refused after a 401: {e}");
            }
            Err(TokenRequestError::Failed(e)) => {
                log::warn!("OAuth refresh for {server} failed after a 401: {e}");
                return Rejection::Unchanged;
            }
        }
    }

    auth.rejected_at = Some(chrono::Utc::now().timestamp());
    match commit_unless_superseded(server, &started_from, &auth) {
        Ok(true) => {
            log::warn!(
                "MCP server {server} rejected its OAuth credential; it needs authorizing again"
            );
            Rejection::NeedsAuth
        }
        Ok(false) => Rejection::Retry,
        Err(e) => {
            log::warn!("Failed to record the OAuth rejection for {server}: {e}");
            Rejection::Unavailable(e)
        }
    }
}

pub async fn get_valid_access_token(
    server: &str,
    presented_to: Option<&str>,
) -> Result<Option<String>, String> {
    let bound = |auth: &StoredAuth| match presented_to {
        Some(url) if !resource_covers(&auth.resource, url) => Err(format!(
            "The OAuth authorization stored for MCP server '{server}' was issued for {}, which \
             does not cover its configured URL {url}, so it was not sent there. Sign out of \
             the server and authorize it again.",
            auth.resource
        )),
        _ => Ok(()),
    };
    let (current, raw) = read_current(server);
    let mut auth = match current {
        Current::Witnessed(auth, _) | Current::Legacy(auth) if auth.rejected_at.is_none() => auth,
        Current::Unavailable(error) => return Err(error),
        Current::Corrupt => return Err(format!("Stored OAuth record for {server} is corrupt")),
        _ => return Ok(None),
    };
    bound(&auth)?;
    if !auth.is_expired() {
        return Ok(Some(auth.access_token));
    }
    let (Some(started_from), Some(refresh_token)) = (raw, auth.refresh_token.clone()) else {
        return Ok(None);
    };
    match refresh_access_token(
        &auth.token_endpoint,
        &auth.client_id,
        auth.client_secret.as_deref(),
        &refresh_token,
        &auth.resource,
        scope_param(&auth.scopes).as_deref(),
    )
    .await
    {
        Ok(tokens) => {
            auth.apply_tokens(tokens);
            match commit_unless_superseded(server, &started_from, &auth)? {
                true => Ok(Some(auth.access_token)),
                false => match load(server)?
                    .filter(|current| !current.is_expired() && current.rejected_at.is_none())
                {
                    Some(current) => {
                        bound(&current)?;
                        Ok(Some(current.access_token))
                    }
                    None => Ok(None),
                },
            }
        }
        Err(TokenRequestError::Refused(error)) => {
            log::warn!("OAuth token refresh for {server} was refused: {error}");
            Ok(None)
        }
        Err(TokenRequestError::Failed(error)) => {
            Err(format!("OAuth token refresh for {server} failed: {error}"))
        }
    }
}

fn scope_param(scopes: &[String]) -> Option<String> {
    if scopes.is_empty() {
        None
    } else {
        Some(scopes.join(" "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::secrets::mock_keychain;

    #[tokio::test]
    async fn unavailable_reads_are_not_missing_authorization() {
        mock_keychain::install();
        let server = "oauth-unavailable-read";
        entry(server).unwrap().set_secret(&[255]).unwrap();
        assert!(load(server).unwrap_err().contains("Keychain unavailable"));
        let status = status(server);
        assert_eq!(status.state, "error");
        assert!(status.detail.unwrap().contains("Keychain unavailable"));
        assert!(get_valid_access_token(server, None)
            .await
            .unwrap_err()
            .contains("Keychain unavailable"));
        assert!(matches!(
            reject(server, Some("token"), false).await,
            Rejection::Unavailable(_)
        ));
        assert!(commit_unless_superseded(server, "old", &sample("new")).is_err());
        assert!(save(server, &sample("new")).is_err());
        assert!(delete(server).is_err());
    }

    #[test]
    fn sign_out_invalidates_a_read_that_started_after_its_comparison() {
        use std::time::Duration;
        mock_keychain::install();
        let server = "oauth-signout-inflight-read";
        save(server, &sample("old-token")).unwrap();
        let guard = credential_witness::acquire().unwrap();
        let (current, _) = read_current(server);
        let tombstone = next_generation(server, &current).unwrap();
        let svc = service();
        let gate = mock_keychain::block_reads(&svc, server);
        let reader = std::thread::spawn(move || load(server));
        assert!(gate.wait_for_reads(1, Duration::from_secs(2)));
        write_entry(
            &guard,
            server,
            &StoredEntry::Tombstone(Tombstone { tombstone }),
        )
        .unwrap();
        assert!(load(server).unwrap_err().contains("changed"));
        assert!(reader.join().unwrap().unwrap_err().contains("changed"));
        gate.release();
    }

    fn sample(server_token: &str) -> StoredAuth {
        StoredAuth {
            issuer: Some("https://auth.example.com".to_string()),
            resource: "https://api.example.com/mcp".to_string(),
            authorization_endpoint: "https://auth.example.com/authorize".to_string(),
            token_endpoint: "https://auth.example.com/token".to_string(),
            registration_endpoint: None,
            revocation_endpoint: None,
            client_id: "client-123".to_string(),
            client_secret: None,
            access_token: server_token.to_string(),
            refresh_token: Some("refresh-abc".to_string()),
            expires_at: Some(chrono::Utc::now().timestamp() + 3600),
            scopes: vec!["read".to_string()],
            needs_scopes: Vec::new(),
            rejected_at: None,
        }
    }

    #[test]
    fn pending_authorization_is_consumed_once() {
        mock_keychain::install();
        let key = "pending-consumed-once";
        let pending = PendingAuthorization {
            state: "state".to_string(),
            code_verifier: "verifier".to_string(),
            created_at: 123,
        };

        save_pending(key, &pending).unwrap();
        assert_eq!(take_pending(key).unwrap(), Some(pending));
        assert_eq!(take_pending(key).unwrap(), None);
    }

    #[test]
    fn save_load_delete_roundtrip() {
        mock_keychain::install();
        let server = "store-roundtrip";
        assert!(load(server).unwrap().is_none());

        let auth = sample("access-1");
        save(server, &auth).unwrap();
        assert_eq!(load(server).unwrap(), Some(auth.clone()));
        let st = status(server);
        assert_eq!(st.state, "authorized");
        assert_eq!(st.scopes, vec!["read".to_string()]);

        delete(server).unwrap();
        assert!(load(server).unwrap().is_none());
    }

    #[test]
    fn status_reflects_token_usability_not_mere_presence() {
        mock_keychain::install();

        let server = "store-status-expired-refreshable";
        let mut auth = sample("stale");
        auth.expires_at = Some(chrono::Utc::now().timestamp() - 10);
        assert!(auth.refresh_token.is_some());
        save(server, &auth).unwrap();
        assert_eq!(status(server).state, "authorized");

        let server = "store-status-expired-dead";
        let mut auth = sample("dead");
        auth.expires_at = Some(chrono::Utc::now().timestamp() - 10);
        auth.refresh_token = None;
        save(server, &auth).unwrap();
        assert_eq!(status(server).state, "needs_auth");
    }

    #[test]
    fn records_are_scoped_per_server() {
        mock_keychain::install();
        let mut first = sample("a-token");
        first.issuer = Some("https://issuer-a.example.com".to_string());
        let mut second = sample("b-token");
        second.issuer = Some("https://issuer-b.example.com".to_string());
        save("store-a", &first).unwrap();
        save("store-b", &second).unwrap();
        let loaded_first = load("store-a").unwrap().unwrap();
        let loaded_second = load("store-b").unwrap().unwrap();
        assert_eq!(loaded_first.access_token, "a-token");
        assert_eq!(
            loaded_first.issuer.as_deref(),
            Some("https://issuer-a.example.com")
        );
        assert_eq!(loaded_second.access_token, "b-token");
        assert_eq!(
            loaded_second.issuer.as_deref(),
            Some("https://issuer-b.example.com")
        );
    }

    #[test]
    fn legacy_record_without_issuer_remains_readable() {
        let mut value = serde_json::to_value(sample("legacy-token")).unwrap();
        value.as_object_mut().unwrap().remove("issuer");

        let auth: StoredAuth = serde_json::from_value(value).unwrap();
        assert_eq!(auth.issuer, None);
        assert_eq!(auth.access_token, "legacy-token");
    }

    #[test]
    fn is_expired_respects_skew() {
        let mut auth = sample("t");
        auth.expires_at = Some(chrono::Utc::now().timestamp() + EXPIRY_SKEW_SECS - 5);
        assert!(auth.is_expired());
        auth.expires_at = Some(chrono::Utc::now().timestamp() + EXPIRY_SKEW_SECS + 120);
        assert!(!auth.is_expired());
        auth.expires_at = None;
        assert!(!auth.is_expired());
    }

    #[test]
    fn apply_tokens_keeps_prior_refresh_and_updates_scopes() {
        let mut auth = sample("old-access");
        auth.apply_tokens(TokenSet {
            access_token: "new-access".to_string(),
            refresh_token: None,
            expires_at: Some(123),
            scope: Some("read write".to_string()),
            token_type: "Bearer".to_string(),
        });
        assert_eq!(auth.refresh_token.as_deref(), Some("refresh-abc"));
        assert_eq!(auth.expires_at, Some(123));
        assert_eq!(auth.scopes, vec!["read".to_string(), "write".to_string()]);
    }

    #[test]
    fn step_up_records_only_missing_scopes() {
        mock_keychain::install();
        let server = "store-stepup";
        save(server, &sample("t")).unwrap();
        record_scope_step_up(server, &["read".to_string(), "admin".to_string()]);
        let auth = load(server).unwrap().unwrap();
        assert_eq!(auth.needs_scopes, vec!["admin".to_string()]);
        assert_eq!(status(server).needs_scopes, vec!["admin".to_string()]);
    }

    #[tokio::test]
    async fn valid_token_returned_without_refresh() {
        mock_keychain::install();
        let server = "store-valid";
        save(server, &sample("still-good")).unwrap();
        assert_eq!(
            get_valid_access_token(server, None)
                .await
                .unwrap()
                .as_deref(),
            Some("still-good")
        );
    }

    #[tokio::test]
    async fn missing_server_yields_none() {
        mock_keychain::install();
        assert!(get_valid_access_token("store-absent", None)
            .await
            .unwrap()
            .is_none());
    }

    fn signed_in(server: &str) -> CatalogOAuthContext {
        match witness(server) {
            OAuthWitness::SignedIn(context) => context,
            other => panic!("expected a signed-in witness, got {other:?}"),
        }
    }

    #[test]
    fn every_save_advances_the_generation_even_with_identical_context() {
        mock_keychain::install();
        let server = "witness-refresh-identical";
        save(server, &sample("token-1")).unwrap();
        let first = signed_in(server);
        save(server, &sample("token-2")).unwrap();
        let second = signed_in(server);
        assert_eq!(second.generation.counter, first.generation.counter + 1);
        record_scope_step_up(server, &["write".to_string()]);
        assert_eq!(
            signed_in(server).generation.counter,
            second.generation.counter + 1
        );
    }

    #[test]
    fn sign_out_keeps_history_so_signing_in_again_never_reuses_a_generation() {
        mock_keychain::install();
        let server = "witness-sign-out";
        assert_eq!(witness(server), OAuthWitness::Never);
        save(server, &sample("account-a")).unwrap();
        let a = signed_in(server);
        delete(server).unwrap();
        let OAuthWitness::SignedOut(tombstone) = witness(server) else {
            panic!("sign-out must keep its generation in the witness");
        };
        assert!(tombstone.counter > a.generation.counter);
        assert!(load(server).unwrap().is_none());
        assert_eq!(status(server).state, "needs_auth");
        delete(server).unwrap();
        record_scope_step_up(server, &["admin".to_string()]);
        assert_eq!(witness(server), OAuthWitness::SignedOut(tombstone.clone()));
        save(server, &sample("account-b")).unwrap();
        delete(server).unwrap();
        assert!(matches!(witness(server), OAuthWitness::SignedOut(after) if after != tombstone));
        save(server, &sample("account-a")).unwrap();
        let again = signed_in(server);
        assert_eq!(again.generation.incarnation, a.generation.incarnation);
        assert!(again.generation.counter > a.generation.counter + 1);
    }

    #[test]
    fn concurrent_saves_publish_distinct_generations() {
        mock_keychain::install();
        let server = "witness-concurrent-saves";
        save(server, &sample("seed")).unwrap();
        let seed = signed_in(server).generation.counter;
        let writers: Vec<_> = (0..8)
            .map(|writer| {
                std::thread::spawn(move || {
                    for round in 0..10 {
                        save(server, &sample(&format!("{writer}-{round}"))).unwrap();
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        assert_eq!(signed_in(server).generation.counter, seed + 80);
    }

    #[test]
    fn a_refresh_that_finishes_after_a_new_sign_in_is_discarded() {
        mock_keychain::install();
        let server = "witness-stale-refresh";
        save(server, &sample("account-a")).unwrap();
        let (_, started_from) = read_current(server);
        let started_from = started_from.unwrap();
        save(server, &sample("account-b")).unwrap();
        let b = signed_in(server);
        let mut refreshed = sample("account-a");
        refreshed.access_token = "account-a-refreshed".into();
        assert!(!commit_unless_superseded(server, &started_from, &refreshed).unwrap());
        assert_eq!(load(server).unwrap().unwrap().access_token, "account-b");
        assert_eq!(signed_in(server), b);
        let (_, started_from) = read_current(server);
        delete(server).unwrap();
        assert!(!commit_unless_superseded(server, &started_from.unwrap(), &refreshed).unwrap());
        assert!(matches!(witness(server), OAuthWitness::SignedOut(_)));
    }

    #[test]
    fn legacy_records_stay_usable_but_are_not_witnesses() {
        mock_keychain::install();
        let server = "witness-legacy";
        let legacy = sample("legacy-token");
        entry(server)
            .unwrap()
            .set_password(&serde_json::to_string(&legacy).unwrap())
            .unwrap();
        assert_eq!(load(server).unwrap(), Some(legacy.clone()));
        assert_eq!(witness(server), OAuthWitness::Unwitnessed);
        save(server, &legacy).unwrap();
        assert!(matches!(witness(server), OAuthWitness::SignedIn(_)));
    }

    #[test]
    fn a_corrupt_record_is_no_witness_and_sign_out_starts_a_new_incarnation() {
        mock_keychain::install();
        let server = "witness-corrupt-oauth";
        save(server, &sample("token")).unwrap();
        let original = signed_in(server);
        entry(server).unwrap().set_password("{corrupt").unwrap();
        assert!(matches!(witness(server), OAuthWitness::Unavailable(_)));
        assert!(load(server).is_err());
        assert_eq!(status(server).state, "error");
        delete(server).unwrap();
        save(server, &sample("token")).unwrap();
        assert_ne!(
            signed_in(server).generation.incarnation,
            original.generation.incarnation
        );
    }

    async fn token_endpoint(
        status: u16,
        body: &'static str,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let hits = std::sync::Arc::new(AtomicUsize::new(0));
        let counter = hits.clone();
        let app = axum::Router::new().route(
            "/token",
            axum::routing::post(move || {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    (
                        axum::http::StatusCode::from_u16(status).unwrap(),
                        [("content-type", "application/json")],
                        body,
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://127.0.0.1:{port}/token"), hits)
    }

    fn refreshable_at(token_endpoint: &str, access_token: &str) -> StoredAuth {
        StoredAuth {
            token_endpoint: token_endpoint.to_string(),
            ..sample(access_token)
        }
    }

    fn hits(counter: &std::sync::atomic::AtomicUsize) -> usize {
        counter.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[tokio::test]
    async fn a_rejected_token_that_cannot_refresh_needs_auth_until_authorized_again() {
        mock_keychain::install();
        let server = "reject-no-refresh";
        let mut auth = sample("revoked");
        auth.refresh_token = None;
        save(server, &auth).unwrap();
        let before = signed_in(server).generation;

        assert_eq!(
            reject(server, Some("revoked"), true).await,
            Rejection::NeedsAuth
        );
        let st = status(server);
        assert_eq!(st.state, "needs_auth");
        assert!(st.detail.is_some(), "the UI should say why: {st:?}");
        assert!(get_valid_access_token(server, None)
            .await
            .unwrap()
            .is_none());
        assert!(signed_in(server).generation.counter > before.counter);
        assert_eq!(load(server).unwrap().unwrap().client_id, "client-123");
        assert_eq!(
            reject(server, Some("revoked"), true).await,
            Rejection::Unchanged
        );
        assert_eq!(reject(server, None, true).await, Rejection::Unchanged);

        save(server, &sample("fresh")).unwrap();
        assert_eq!(status(server).state, "authorized");
        assert_eq!(
            get_valid_access_token(server, None)
                .await
                .unwrap()
                .as_deref(),
            Some("fresh")
        );
    }

    #[tokio::test]
    async fn a_rejection_of_a_token_no_longer_stored_is_a_retry_and_never_a_write() {
        mock_keychain::install();
        let server = "reject-superseded";
        let mut auth = sample("current");
        auth.refresh_token = None;
        save(server, &auth).unwrap();
        let before = signed_in(server);

        assert_eq!(reject(server, Some("stale"), true).await, Rejection::Retry);
        assert_eq!(reject(server, None, true).await, Rejection::Retry);
        assert_eq!(signed_in(server), before);
        assert_eq!(status(server).state, "authorized");

        delete(server).unwrap();
        let signed_out = witness(server);
        assert_eq!(
            reject(server, Some("current"), true).await,
            Rejection::Unchanged
        );
        assert_eq!(witness(server), signed_out);
        assert_eq!(
            reject("reject-never-stored", None, true).await,
            Rejection::Unchanged
        );
    }

    #[tokio::test]
    async fn a_refreshable_rejection_renews_before_it_demotes() {
        mock_keychain::install();
        let server = "reject-renews";
        let (endpoint, requests) = token_endpoint(
            200,
            r#"{"access_token":"renewed","token_type":"Bearer","expires_in":3600}"#,
        )
        .await;
        save(server, &refreshable_at(&endpoint, "revoked")).unwrap();

        assert_eq!(
            reject(server, Some("revoked"), true).await,
            Rejection::Retry
        );
        assert_eq!(hits(&requests), 1);
        assert_eq!(load(server).unwrap().unwrap().access_token, "renewed");
        assert_eq!(status(server).state, "authorized");

        assert_eq!(
            reject(server, Some("renewed"), false).await,
            Rejection::NeedsAuth
        );
        assert_eq!(hits(&requests), 1);
        assert_eq!(status(server).state, "needs_auth");
    }

    #[tokio::test]
    async fn a_refused_refresh_demotes_and_a_failed_one_changes_nothing() {
        mock_keychain::install();

        let refused = "reject-refresh-refused";
        let (endpoint, requests) = token_endpoint(400, r#"{"error":"invalid_grant"}"#).await;
        save(refused, &refreshable_at(&endpoint, "revoked")).unwrap();
        assert_eq!(
            reject(refused, Some("revoked"), true).await,
            Rejection::NeedsAuth
        );
        assert_eq!(hits(&requests), 1);
        assert_eq!(status(refused).state, "needs_auth");

        let unavailable = "reject-refresh-unavailable";
        let (endpoint, requests) = token_endpoint(503, "upstream unavailable").await;
        save(unavailable, &refreshable_at(&endpoint, "maybe-revoked")).unwrap();
        let before = signed_in(unavailable);
        assert_eq!(
            reject(unavailable, Some("maybe-revoked"), true).await,
            Rejection::Unchanged
        );
        assert_eq!(hits(&requests), 1);
        assert_eq!(signed_in(unavailable), before);
        assert_eq!(status(unavailable).state, "authorized");
    }

    #[tokio::test]
    async fn a_token_is_only_resolved_for_a_url_its_resource_covers() {
        mock_keychain::install();
        let server = "bound-to-resource";
        save(server, &sample("bound-token")).unwrap();
        assert_eq!(
            get_valid_access_token(server, Some("https://api.example.com/mcp"))
                .await
                .unwrap()
                .as_deref(),
            Some("bound-token")
        );
        let refused = get_valid_access_token(server, Some("https://elsewhere.example.net/mcp"))
            .await
            .unwrap_err();
        assert!(refused.contains("does not cover"), "{refused}");
        assert!(!refused.contains("bound-token"), "{refused}");
    }

    type Forms = std::sync::Arc<std::sync::Mutex<Vec<std::collections::HashMap<String, String>>>>;

    async fn authorization_server(
        advertise_revocation: bool,
        revoke_status: u16,
    ) -> (String, Forms) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let issuer = format!("http://{}", listener.local_addr().unwrap());
        let revocation = if advertise_revocation {
            format!(r#","revocation_endpoint":"{issuer}/revoke""#)
        } else {
            String::new()
        };
        let metadata = format!(
            r#"{{"issuer":"{issuer}","authorization_endpoint":"{issuer}/authorize","token_endpoint":"{issuer}/token","code_challenge_methods_supported":["S256"]{revocation}}}"#
        );
        let forms: Forms = Default::default();
        let recorded = forms.clone();
        let app = axum::Router::new()
            .route(
                "/.well-known/oauth-authorization-server",
                axum::routing::get(move || async move { metadata }),
            )
            .route(
                "/revoke",
                axum::routing::post(move |body: String| {
                    let recorded = recorded.clone();
                    async move {
                        recorded.lock().unwrap().push(
                            url::form_urlencoded::parse(body.as_bytes())
                                .into_owned()
                                .collect(),
                        );
                        axum::http::StatusCode::from_u16(revoke_status).unwrap()
                    }
                }),
            );
        cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (issuer, forms)
    }

    fn form(pairs: &[(&str, &str)]) -> std::collections::HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[tokio::test]
    async fn sign_out_revokes_both_tokens_with_the_client_authentication_and_deletes() {
        mock_keychain::install();
        let server = "sign-out-revokes";
        let (issuer, forms) = authorization_server(true, 200).await;
        save(
            server,
            &StoredAuth {
                issuer: Some(issuer.clone()),
                revocation_endpoint: Some(format!("{issuer}/revoke")),
                client_secret: Some("secret-xyz".into()),
                ..sample("access-1")
            },
        )
        .unwrap();

        assert_eq!(sign_out(server).await, Ok(ProviderRevocation::Revoked));
        let client = [("client_id", "client-123"), ("client_secret", "secret-xyz")];
        assert_eq!(
            *forms.lock().unwrap(),
            [
                form(
                    &[
                        &[
                            ("token", "refresh-abc"),
                            ("token_type_hint", "refresh_token")
                        ][..],
                        &client
                    ]
                    .concat()
                ),
                form(
                    &[
                        &[("token", "access-1"), ("token_type_hint", "access_token")][..],
                        &client
                    ]
                    .concat()
                ),
            ]
        );
        assert!(load(server).unwrap().is_none());
        assert!(matches!(witness(server), OAuthWitness::SignedOut(_)));
        assert_eq!(
            sign_out(server).await,
            Ok(ProviderRevocation::NothingStored)
        );
        assert_eq!(forms.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_record_that_predates_the_stored_endpoint_rediscovers_it_from_its_issuer() {
        mock_keychain::install();
        let server = "sign-out-rediscovers";
        let (issuer, forms) = authorization_server(true, 200).await;
        save(
            server,
            &StoredAuth {
                issuer: Some(issuer),
                ..sample("access-1")
            },
        )
        .unwrap();
        assert_eq!(sign_out(server).await, Ok(ProviderRevocation::Revoked));
        assert_eq!(forms.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn without_a_revocation_endpoint_nothing_is_sent_and_the_grant_is_reported_live() {
        mock_keychain::install();
        let server = "sign-out-unsupported";
        let (issuer, forms) = authorization_server(false, 200).await;
        save(
            server,
            &StoredAuth {
                issuer: Some(issuer),
                ..sample("access-1")
            },
        )
        .unwrap();
        let outcome = sign_out(server).await.unwrap();
        assert_eq!(outcome, ProviderRevocation::Unsupported);
        assert!(outcome.describe().contains("stays live"));
        assert!(forms.lock().unwrap().is_empty());
        assert!(load(server).unwrap().is_none());
    }

    #[tokio::test]
    async fn local_deletion_happens_even_when_revocation_fails() {
        mock_keychain::install();
        let server = "sign-out-revocation-fails";
        let (issuer, forms) = authorization_server(true, 503).await;
        save(
            server,
            &StoredAuth {
                revocation_endpoint: Some(format!("{issuer}/revoke")),
                ..sample("access-1")
            },
        )
        .unwrap();
        let outcome = sign_out(server).await.unwrap();
        assert!(
            matches!(&outcome, ProviderRevocation::Failed(cause) if cause.contains("503")),
            "{outcome:?}"
        );
        assert!(outcome.describe().contains("may still be live"));
        assert_eq!(forms.lock().unwrap().len(), 2);
        assert!(load(server).unwrap().is_none());
        assert_eq!(status(server).state, "needs_auth");
    }

    #[test]
    fn the_witness_projection_carries_no_token_material() {
        mock_keychain::install();
        let server = "witness-token-free";
        let mut auth = sample("access-Zx91Qw82");
        auth.client_secret = Some("client-secret-Ab12".into());
        auth.refresh_token = Some("refresh-Cd34".into());
        save(server, &auth).unwrap();
        let projected = serde_json::to_string(&signed_in(server)).unwrap();
        for secret in ["access-Zx91Qw82", "client-secret-Ab12", "refresh-Cd34"] {
            assert!(!projected.contains(secret));
        }
    }
}
