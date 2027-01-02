use cairn_packs::server_config::{CatalogOAuthContext, CredentialGeneration};
use cairn_secret_store::{Expected, Provenance, SlotKind, SlotState, SlotValue, SlotWrite, Via};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use std::time::Duration;

use super::login_lease::{off_the_runtime, LoginLease, NewLogin};
use super::{
    fetch_auth_server_metadata, refresh_access_token, resource_covers, revoke_token, RevokeError,
    TokenKind, TokenRequestError, TokenSet, EXPIRY_SKEW_SECS,
};
use crate::config::secrets::{generation, place, Place};
use crate::security::broker::{store as slots, CredentialSource};

pub(crate) const AUTH_FIELD: &str = "auth";
pub(crate) const PENDING_FIELD: &str = "pending";
pub(crate) const PENDING_MAX_AGE_SECS: i64 = 600;

const PENDING_SUFFIX: &str = "/pending";
const RECORD: &str = "record";
const ACCESS_TOKEN: &str = "access_token";
const REFRESH_TOKEN: &str = "refresh_token";
const CLIENT_SECRET: &str = "client_secret";
const PURPOSE: &str = "mcp sign-in";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PendingAuthorization {
    pub state: String,
    pub code_verifier: String,
    pub created_at: i64,
}

fn source(key: &str) -> CredentialSource {
    CredentialSource::McpOAuth {
        credential_key: key.to_string(),
    }
}

fn secret(value: &str) -> Zeroizing<String> {
    Zeroizing::new(value.to_string())
}

pub(crate) fn pending_slot(
    place: &Place,
    key: &str,
    pending: &PendingAuthorization,
    provenance: Provenance,
) -> Result<SlotWrite, String> {
    let record = serde_json::to_string(pending)
        .map_err(|e| format!("Failed to serialize pending OAuth authorization: {e}"))?;
    Ok(SlotWrite {
        locator: place.oauth(PENDING_FIELD)?,
        kind: SlotKind::Secret,
        label: format!("Unfinished sign-in for {key}"),
        provenance,
        audience: None,
        value: SlotValue::single(RECORD, Zeroizing::new(record))
            .with("code_verifier", secret(&pending.code_verifier)),
    })
}

pub(crate) fn auth_slot(
    place: &Place,
    key: &str,
    auth: &StoredAuth,
    provenance: Provenance,
) -> Result<SlotWrite, String> {
    let record = StoredAuth {
        access_token: String::new(),
        refresh_token: None,
        client_secret: None,
        ..auth.clone()
    };
    let record = serde_json::to_string(&record)
        .map_err(|e| format!("Failed to serialize OAuth record: {e}"))?;
    let mut value = SlotValue::single(RECORD, Zeroizing::new(record));
    for (field, token) in [
        (ACCESS_TOKEN, Some(&auth.access_token)),
        (REFRESH_TOKEN, auth.refresh_token.as_ref()),
        (CLIENT_SECRET, auth.client_secret.as_ref()),
    ] {
        if let Some(token) = token.filter(|token| !token.is_empty()) {
            value = value.with(field, secret(token));
        }
    }
    Ok(SlotWrite {
        locator: place.oauth(AUTH_FIELD)?,
        kind: SlotKind::Secret,
        label: format!("Sign-in for {key}"),
        provenance,
        audience: None,
        value,
    })
}

fn pending_place(key: &str) -> Result<(Place, &str), String> {
    let key = key.strip_suffix(PENDING_SUFFIX).unwrap_or(key);
    Ok((place(key)?, key))
}

pub fn save_pending(key: &str, pending: &PendingAuthorization) -> Result<(), String> {
    let (place, key) = pending_place(key)?;
    let write = pending_slot(&place, key, pending, slots::from_this_machine(Via::Minted)?)?;
    slots::put(&source(key), write, &[])
        .map(|_| ())
        .map_err(|e| format!("Failed to store pending OAuth authorization: {e}"))
}

pub fn take_pending(key: &str) -> Result<Option<PendingAuthorization>, String> {
    let (place, key) = pending_place(key)?;
    let locator = place.oauth(PENDING_FIELD)?;
    let record = slots::resolve_at(&locator, &source(key), RECORD, PURPOSE)
        .map_err(|e| format!("Failed to read pending OAuth authorization: {e}"))?;
    let deleted = slots::delete(&locator, &[])
        .map_err(|e| format!("Failed to clear pending OAuth authorization: {e}"))?;
    match record.filter(|_| deleted) {
        None => Ok(None),
        Some(record) => serde_json::from_str(record.expose())
            .map(Some)
            .map_err(|_| "Stored pending OAuth authorization is corrupt".to_string()),
    }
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

enum Current {
    Absent,
    Auth(Box<StoredAuth>, Expected),
    Corrupt(String),
    Unavailable(String),
}

fn corrupt(server: &str) -> Current {
    Current::Corrupt(format!("Stored OAuth record for {server} is corrupt"))
}

fn read_current(server: &str) -> Current {
    let unavailable =
        |e: String| Current::Unavailable(format!("Failed to read OAuth tokens for {server}: {e}"));
    let locator = match place(server).and_then(|place| place.oauth(AUTH_FIELD)) {
        Ok(locator) => locator,
        Err(e) => return unavailable(e),
    };
    let meta = match slots::lookup(&locator) {
        Ok(Some(meta)) => meta,
        Ok(None) => return Current::Absent,
        Err(e) => return unavailable(e.to_string()),
    };
    if meta.state == SlotState::Unrecoverable {
        return corrupt(server);
    }
    let fields = [RECORD, ACCESS_TOKEN, REFRESH_TOKEN, CLIENT_SECRET];
    let (generation, mut values) =
        match slots::resolve_fields(&meta.slot_ref, &fields, None, &|_| source(server), PURPOSE) {
            Ok(slots::SlotFields::Resolved { generation, values }) => (generation, values),
            Ok(_) => return Current::Absent,
            Err(e) => return unavailable(e.to_string()),
        };
    let record = values
        .remove(RECORD)
        .and_then(|record| serde_json::from_str::<StoredAuth>(record.expose()).ok());
    let Some(record) = record else {
        return corrupt(server);
    };
    let mut take = |field| values.remove(field).map(|value| value.expose().to_string());
    let auth = StoredAuth {
        access_token: take(ACCESS_TOKEN).unwrap_or_default(),
        refresh_token: take(REFRESH_TOKEN),
        client_secret: take(CLIENT_SECRET),
        ..record
    };
    Current::Auth(
        Box::new(auth),
        Expected {
            slot_ref: meta.slot_ref,
            generation,
        },
    )
}

pub fn load(server: &str) -> Result<Option<StoredAuth>, String> {
    match read_current(server) {
        Current::Auth(auth, _) => Ok(Some(*auth)),
        Current::Absent => Ok(None),
        Current::Corrupt(e) | Current::Unavailable(e) => Err(e),
    }
}

pub fn save(server: &str, auth: &StoredAuth) -> Result<(), String> {
    let place = place(server)?;
    let write = auth_slot(
        &place,
        server,
        auth,
        slots::from_this_machine(Via::Settings)?,
    )?;
    slots::put(&source(server), write, &[&place.oauth_group()])
        .map(|_| ())
        .map_err(|e| format!("Failed to store OAuth tokens: {e}"))
}

pub struct SignIn {
    login: NewLogin,
    server: String,
}

impl SignIn {
    pub async fn begin(server: &str) -> Result<Self, String> {
        let server = server.to_string();
        off_the_runtime(move || {
            Ok(Self {
                login: NewLogin::begin(&server)?,
                server,
            })
        })
        .await
    }

    pub async fn save(self, auth: StoredAuth) -> Result<(), String> {
        self.save_while(auth, ()).await
    }

    // WHY: `held` goes with the work, which carries on if the caller stops waiting for it.
    pub async fn save_while(
        self,
        auth: StoredAuth,
        held: impl Send + 'static,
    ) -> Result<(), String> {
        off_the_runtime(move || {
            let _held = held;
            save(&self.server, &auth)?;
            self.login.lease.forget_unsaved();
            Ok(())
        })
        .await
    }
}

pub fn delete(server: &str) -> Result<(), String> {
    remove_under_lease(server).map(drop)
}

fn remove_under_lease(server: &str) -> Result<(LoginLease, Removed), String> {
    let lease = LoginLease::of(server)?;
    lease.refuse_while_moving()?;
    let removed = remove(server)?;
    lease.forget_unsaved();
    Ok((lease, removed))
}

pub(crate) enum Removed {
    Nothing,
    Unreadable,
    Auth(Box<StoredAuth>),
}

pub(crate) fn remove(server: &str) -> Result<Removed, String> {
    let place = place(server)?;
    let removed = match read_current(server) {
        Current::Absent => return Ok(Removed::Nothing),
        Current::Auth(auth, _) => Removed::Auth(auth),
        Current::Corrupt(_) => Removed::Unreadable,
        Current::Unavailable(e) => {
            // WHY: a sign-in still waiting to leave the keychain cannot be read, but signing
            // out of it is recorded so it is never moved in later.
            return match slots::delete(&place.oauth(AUTH_FIELD)?, &[&place.oauth_group()]) {
                Ok(true) => Ok(Removed::Unreadable),
                Ok(false) | Err(_) => Err(e),
            };
        }
    };
    slots::delete(&place.oauth(AUTH_FIELD)?, &[&place.oauth_group()])
        .map_err(|e| format!("Failed to delete OAuth tokens: {e}"))?;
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
    let key = server.to_string();
    let (_lease, removed) = off_the_runtime(move || remove_under_lease(&key)).await?;
    Ok(match removed {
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

fn update(server: &str, change: impl Fn(&mut StoredAuth)) -> Result<(), String> {
    loop {
        let (mut auth, expected) = match read_current(server) {
            Current::Auth(auth, expected) => (*auth, expected),
            Current::Absent | Current::Corrupt(_) => return Ok(()),
            Current::Unavailable(e) => return Err(e),
        };
        change(&mut auth);
        if commit_unless_superseded(server, &expected, &auth)? {
            return Ok(());
        }
    }
}

fn commit_unless_superseded(
    server: &str,
    started_from: &Expected,
    auth: &StoredAuth,
) -> Result<bool, String> {
    let place = place(server)?;
    let write = auth_slot(
        &place,
        server,
        auth,
        slots::from_this_machine(Via::Refresh)?,
    )?;
    slots::put_fields_if(
        &|_| source(server),
        write,
        &[&place.oauth_group()],
        started_from,
    )
    .map(|written| written.is_some())
    .map_err(|e| format!("Failed to store OAuth tokens: {e}"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OAuthWitness {
    Never,
    SignedOut(CredentialGeneration),
    SignedIn(CatalogOAuthContext),
    Unavailable(String),
}

pub fn witness(server: &str) -> OAuthWitness {
    let group = || {
        let group = place(server)?.oauth_group();
        slots::group_generation(&group).map_err(|e| e.to_string())
    };
    loop {
        let before = match group() {
            Ok(group) => group,
            Err(e) => return OAuthWitness::Unavailable(e),
        };
        let current = read_current(server);
        match group() {
            Ok(after) if after == before => {}
            Ok(_) => continue,
            Err(e) => return OAuthWitness::Unavailable(e),
        }
        return match (current, before.map(generation)) {
            (Current::Corrupt(e) | Current::Unavailable(e), _) => OAuthWitness::Unavailable(e),
            (Current::Absent, None) => OAuthWitness::Never,
            (Current::Absent, Some(generation)) => OAuthWitness::SignedOut(generation),
            (Current::Auth(..), None) => {
                OAuthWitness::Unavailable(format!("The sign-in history for {server} is missing"))
            }
            (Current::Auth(auth, _), Some(generation)) => {
                OAuthWitness::SignedIn(CatalogOAuthContext {
                    issuer: auth.issuer,
                    resource: auth.resource,
                    client_id: auth.client_id,
                    scopes: auth.scopes,
                    generation,
                })
            }
        };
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

const RENEWAL_STOPPED: &str = "The renewal stopped before it finished; try again in a moment";
const SAVE_ATTEMPTS_BEFORE_ANSWERING: u32 = 3;
const SAVE_RETRY_DELAY: Duration = Duration::from_millis(100);
const MAX_SAVE_RETRY_DELAY: Duration = Duration::from_secs(5);
#[cfg(not(test))]
const SAVE_GIVE_UP_AFTER: Duration = Duration::from_secs(120);
#[cfg(test)]
const SAVE_GIVE_UP_AFTER: Duration = Duration::from_millis(1500);

struct Answer<T>(Option<tokio::sync::oneshot::Sender<T>>);

impl<T> Answer<T> {
    fn send(&mut self, value: T) {
        if let Some(waiting) = self.0.take() {
            let _ = waiting.send(value);
        }
    }
}

// WHY: a caller may stop waiting at any time, and dropping a request after the provider spent the
// refresh token would lose its replacement.
async fn outliving_the_caller<T, F>(
    work: impl FnOnce(Answer<T>) -> F,
) -> Result<T, tokio::sync::oneshot::error::RecvError>
where
    T: Send + 'static,
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let (sender, answer) = tokio::sync::oneshot::channel();
    cairn_common::task::spawn(work(Answer(Some(sender))));
    answer.await
}

enum NotRenewed {
    Refused(String),
    Failed(String),
    Unavailable(String),
}

async fn renew(
    server: &str,
    lease: &LoginLease,
    auth: &StoredAuth,
    refresh_token: &str,
    unsaved: &mut (dyn FnMut(String) + Send),
) -> Result<Option<StoredAuth>, NotRenewed> {
    lease
        .refuse_while_moving()
        .map_err(NotRenewed::Unavailable)?;
    let spending = lease.begin_spend().map_err(NotRenewed::Unavailable)?;
    let requested = refresh_access_token(
        &auth.token_endpoint,
        &auth.client_id,
        auth.client_secret.as_deref(),
        refresh_token,
        &auth.resource,
        scope_param(&auth.scopes).as_deref(),
    )
    .await;
    match requested {
        Ok(tokens) => {
            let saved = save_renewed(server, refresh_token, tokens, unsaved)
                .await
                .map_err(NotRenewed::Unavailable)?;
            spending.settled();
            Ok(saved)
        }
        Err(TokenRequestError::Refused(error)) => {
            spending.settled();
            Err(NotRenewed::Refused(error))
        }
        Err(TokenRequestError::NotSent(error)) => {
            spending.never_sent();
            Err(NotRenewed::Failed(error))
        }
        Err(TokenRequestError::Failed(error)) => Err(NotRenewed::Failed(error)),
    }
}

async fn save_renewed(
    server: &str,
    spent: &str,
    tokens: TokenSet,
    unsaved: &mut (dyn FnMut(String) + Send),
) -> Result<Option<StoredAuth>, String> {
    let started = std::time::Instant::now();
    let mut delay = SAVE_RETRY_DELAY;
    let mut attempts = 0;
    loop {
        let (key, spent, tokens) = (server.to_string(), spent.to_string(), tokens.clone());
        let error = match off_the_runtime(move || apply_renewed(&key, &spent, &tokens)).await {
            Ok(saved) => return Ok(saved),
            Err(error) => error,
        };
        attempts += 1;
        if started.elapsed() >= SAVE_GIVE_UP_AFTER {
            log::error!(
                "The renewed sign-in for {server} could not be saved after {attempts} attempts and is lost; authorize it again if it stops working: {error}"
            );
            return Err(error);
        }
        log::warn!("Saving the renewed sign-in for {server} failed (attempt {attempts}): {error}");
        if attempts == SAVE_ATTEMPTS_BEFORE_ANSWERING {
            unsaved(error);
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_SAVE_RETRY_DELAY);
    }
}

// WHY: merged into the record as it is now, because a scope step-up may have rewritten it during
// the request and the tokens it holds are already spent.
fn apply_renewed(
    server: &str,
    spent: &str,
    tokens: &TokenSet,
) -> Result<Option<StoredAuth>, String> {
    loop {
        let (mut auth, expected) = match read_current(server) {
            Current::Auth(auth, expected) => (*auth, expected),
            Current::Absent => return Ok(None),
            Current::Corrupt(error) | Current::Unavailable(error) => return Err(error),
        };
        if auth.refresh_token.as_deref() != Some(spent) {
            return Ok(None);
        }
        auth.apply_tokens(tokens.clone());
        if commit_unless_superseded(server, &expected, &auth)? {
            return Ok(Some(auth));
        }
    }
}

fn demote(server: &str, mut auth: StoredAuth, started_from: &Expected) -> Rejection {
    auth.rejected_at = Some(chrono::Utc::now().timestamp());
    match commit_unless_superseded(server, started_from, &auth) {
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

async fn demote_off_the_runtime(
    server: &str,
    auth: StoredAuth,
    started_from: Expected,
) -> Rejection {
    let key = server.to_string();
    off_the_runtime(move || Ok(demote(&key, auth, &started_from)))
        .await
        .unwrap_or_else(Rejection::Unavailable)
}

async fn lease_of(server: &str) -> Result<LoginLease, String> {
    let key = server.to_string();
    off_the_runtime(move || LoginLease::of(&key)).await
}

fn rejected_login(
    server: &str,
    presented: Option<&str>,
) -> Result<(StoredAuth, Expected), Rejection> {
    let (auth, started_from) = match read_current(server) {
        Current::Auth(auth, expected) => (*auth, expected),
        Current::Corrupt(error) | Current::Unavailable(error) => {
            return Err(Rejection::Unavailable(error))
        }
        Current::Absent => return Err(Rejection::Unchanged),
    };
    if auth.rejected_at.is_some() {
        return Err(Rejection::Unchanged);
    }
    let superseded = match presented {
        Some(token) => token != auth.access_token,
        None => !auth.is_expired(),
    };
    if superseded {
        return Err(Rejection::Retry);
    }
    Ok((auth, started_from))
}

pub async fn reject(server: &str, presented: Option<&str>, may_refresh: bool) -> Rejection {
    if let Err(settled) = rejected_login(server, presented) {
        return settled;
    }
    let (server, presented) = (server.to_string(), presented.map(str::to_string));
    outliving_the_caller(move |mut answer| async move {
        let outcome =
            reject_under_lease(&server, presented.as_deref(), may_refresh, &mut answer).await;
        answer.send(outcome);
    })
    .await
    .unwrap_or_else(|_| Rejection::Unavailable(RENEWAL_STOPPED.to_string()))
}

// WHY: a renewal after a rejected token can be lost while the stored token still looks valid, so this
// treats the stored token as rejected instead of waiting for it to expire.
pub(crate) async fn renew_now(server: &str) {
    if let Current::Auth(auth, _) = read_current(server) {
        reject(server, Some(&auth.access_token), true).await;
    }
}

async fn reject_under_lease(
    server: &str,
    presented: Option<&str>,
    may_refresh: bool,
    answer: &mut Answer<Rejection>,
) -> Rejection {
    let lease = lease_of(server).await;
    let (auth, started_from) = match rejected_login(server, presented) {
        Ok(login) => login,
        Err(settled) => return settled,
    };
    let lease = match lease {
        Ok(lease) => lease,
        Err(error) => return Rejection::Unavailable(error),
    };
    if let Err(refusal) = lease.refuse_while_moving() {
        return Rejection::Unavailable(refusal);
    }
    let may_refresh = may_refresh || presented.is_none();
    if let Some(refresh_token) = auth.refresh_token.clone().filter(|_| may_refresh) {
        let mut unsaved = |error| answer.send(Rejection::Unavailable(error));
        match renew(server, &lease, &auth, &refresh_token, &mut unsaved).await {
            Ok(_) => return Rejection::Retry,
            Err(NotRenewed::Refused(e)) => {
                log::info!("OAuth refresh for {server} was refused after a 401: {e}");
            }
            Err(NotRenewed::Failed(e)) => {
                log::warn!("OAuth refresh for {server} failed after a 401: {e}");
                return Rejection::Unchanged;
            }
            Err(NotRenewed::Unavailable(e)) => return Rejection::Unavailable(e),
        }
    }
    demote_off_the_runtime(server, auth, started_from).await
}

enum Presentable {
    Token(String),
    Nothing,
    Expired(Box<StoredAuth>, String, Expected),
}

fn presentable(server: &str, presented_to: Option<&str>) -> Result<Presentable, String> {
    let (auth, started_from) = match read_current(server) {
        Current::Auth(auth, expected) if auth.rejected_at.is_none() => (auth, expected),
        Current::Corrupt(error) | Current::Unavailable(error) => return Err(error),
        Current::Auth(..) | Current::Absent => return Ok(Presentable::Nothing),
    };
    if let Some(url) = presented_to.filter(|url| !resource_covers(&auth.resource, url)) {
        return Err(format!(
            "The OAuth authorization stored for MCP server '{server}' was issued for {}, which \
             does not cover its configured URL {url}, so it was not sent there. Sign out of \
             the server and authorize it again.",
            auth.resource
        ));
    }
    if !auth.is_expired() {
        return Ok(Presentable::Token(auth.access_token));
    }
    Ok(match auth.refresh_token.clone() {
        Some(refresh_token) => Presentable::Expired(auth, refresh_token, started_from),
        None => Presentable::Nothing,
    })
}

pub async fn get_valid_access_token(
    server: &str,
    presented_to: Option<&str>,
) -> Result<Option<String>, String> {
    match presentable(server, presented_to)? {
        Presentable::Token(token) => return Ok(Some(token)),
        Presentable::Nothing => return Ok(None),
        Presentable::Expired(..) => {}
    }
    let (server, presented_to) = (server.to_string(), presented_to.map(str::to_string));
    outliving_the_caller(move |mut answer| async move {
        let outcome = renewed_token(&server, presented_to.as_deref(), &mut answer).await;
        answer.send(outcome);
    })
    .await
    .unwrap_or_else(|_| Err(RENEWAL_STOPPED.to_string()))
}

async fn renewed_token(
    server: &str,
    presented_to: Option<&str>,
    answer: &mut Answer<Result<Option<String>, String>>,
) -> Result<Option<String>, String> {
    let lease = lease_of(server).await;
    let (auth, refresh_token, started_from) = match presentable(server, presented_to)? {
        Presentable::Token(token) => return Ok(Some(token)),
        Presentable::Nothing => return Ok(None),
        Presentable::Expired(auth, refresh_token, expected) => (*auth, refresh_token, expected),
    };
    let lease = lease?;
    let failed = |error: String| format!("OAuth token refresh for {server} failed: {error}");
    let mut unsaved = |error| answer.send(Err(failed(error)));
    match renew(server, &lease, &auth, &refresh_token, &mut unsaved).await {
        Ok(Some(renewed)) => Ok(Some(renewed.access_token)),
        Ok(None) => match presentable(server, presented_to)? {
            Presentable::Token(token) => Ok(Some(token)),
            Presentable::Nothing | Presentable::Expired(..) => Ok(None),
        },
        Err(NotRenewed::Refused(error)) => {
            log::warn!("OAuth token refresh for {server} was refused: {error}");
            demote_off_the_runtime(server, auth, started_from).await;
            Ok(None)
        }
        Err(NotRenewed::Failed(error) | NotRenewed::Unavailable(error)) => Err(failed(error)),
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
    use crate::security::secret_store::open_for_test;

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
        open_for_test();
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
        open_for_test();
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
        open_for_test();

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
        open_for_test();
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
        open_for_test();
        let server = "store-stepup";
        save(server, &sample("t")).unwrap();
        record_scope_step_up(server, &["read".to_string(), "admin".to_string()]);
        let auth = load(server).unwrap().unwrap();
        assert_eq!(auth.needs_scopes, vec!["admin".to_string()]);
        assert_eq!(status(server).needs_scopes, vec!["admin".to_string()]);
    }

    #[tokio::test]
    async fn valid_token_returned_without_refresh() {
        open_for_test();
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
        open_for_test();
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
        open_for_test();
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
        open_for_test();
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
        open_for_test();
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

    fn started_from(server: &str) -> Expected {
        match read_current(server) {
            Current::Auth(_, expected) => expected,
            _ => panic!("expected a stored sign-in"),
        }
    }

    #[test]
    fn a_refresh_that_finishes_after_a_new_sign_in_or_a_sign_out_is_discarded() {
        open_for_test();
        let server = "witness-stale-refresh";
        save(server, &sample("account-a")).unwrap();
        let started = started_from(server);
        save(server, &sample("account-b")).unwrap();
        let b = signed_in(server);
        let refreshed = sample("account-a-refreshed");
        assert!(!commit_unless_superseded(server, &started, &refreshed).unwrap());
        assert_eq!(load(server).unwrap().unwrap().access_token, "account-b");
        assert_eq!(signed_in(server), b);
        let started = started_from(server);
        delete(server).unwrap();
        assert!(!commit_unless_superseded(server, &started, &refreshed).unwrap());
        assert!(matches!(witness(server), OAuthWitness::SignedOut(_)));
    }

    use cairn_common::installation_move::{
        write_record, MovePhase, MoveRecord, Reservation, RECORD_VERSION,
    };
    use cairn_secret_store::unsaved_renewal;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use crate::security::mcp_oauth::drain_renewals;
    use crate::security::mcp_oauth::login_lease::Relocation;
    use crate::security::secret_store::{break_for_test, home};

    struct Issuer {
        endpoint: String,
        current: std::sync::Mutex<String>,
        spent: AtomicUsize,
        reused: AtomicUsize,
        lose_replies: AtomicBool,
        entered: tokio::sync::Semaphore,
        replies: tokio::sync::Semaphore,
    }

    impl Issuer {
        async fn start(replies: usize) -> Arc<Self> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let issuer = Arc::new(Self {
                endpoint: format!("http://{}/token", listener.local_addr().unwrap()),
                current: std::sync::Mutex::new("refresh-0".into()),
                spent: AtomicUsize::new(0),
                reused: AtomicUsize::new(0),
                lose_replies: AtomicBool::new(false),
                entered: tokio::sync::Semaphore::new(0),
                replies: tokio::sync::Semaphore::new(replies),
            });
            let serving = issuer.clone();
            let app = axum::Router::new().route(
                "/token",
                axum::routing::post(move |body: String| {
                    let issuer = serving.clone();
                    async move { issuer.answer(&body).await }
                }),
            );
            cairn_common::task::spawn(async move { axum::serve(listener, app).await.unwrap() });
            issuer
        }

        async fn answer(&self, body: &str) -> (axum::http::StatusCode, String) {
            use axum::http::StatusCode;
            let presented = url::form_urlencoded::parse(body.as_bytes())
                .find(|(name, _)| name == "refresh_token")
                .map(|(_, value)| value.into_owned())
                .unwrap();
            let issued = {
                let mut current = self.current.lock().unwrap();
                if *current == presented {
                    let count = self.spent.fetch_add(1, Ordering::SeqCst) + 1;
                    *current = format!("refresh-{count}");
                    Some(count)
                } else {
                    self.reused.fetch_add(1, Ordering::SeqCst);
                    None
                }
            };
            self.entered.add_permits(1);
            self.replies.acquire().await.unwrap().forget();
            if self.lose_replies.load(Ordering::SeqCst) {
                return (StatusCode::BAD_GATEWAY, String::new());
            }
            match issued {
                Some(count) => (
                    StatusCode::OK,
                    format!(
                        r#"{{"access_token":"access-{count}","refresh_token":"refresh-{count}","expires_in":3600}}"#
                    ),
                ),
                None => (
                    StatusCode::BAD_REQUEST,
                    r#"{"error":"invalid_grant"}"#.to_string(),
                ),
            }
        }

        fn login(&self) -> StoredAuth {
            StoredAuth {
                refresh_token: Some(self.current.lock().unwrap().clone()),
                ..expired(&self.endpoint)
            }
        }

        async fn wait_for_request(&self) {
            self.entered.acquire().await.unwrap().forget();
        }

        fn counts(&self) -> (usize, usize) {
            (hits(&self.spent), hits(&self.reused))
        }
    }

    fn expired(endpoint: &str) -> StoredAuth {
        StoredAuth {
            expires_at: Some(chrono::Utc::now().timestamp() - 10),
            ..refreshable_at(endpoint, "access-0")
        }
    }

    fn record_move(state: MovePhase) {
        let record = MoveRecord {
            return_trip: None,
            version: RECORD_VERSION,
            destination: None,
            move_id: "move-1".into(),
            since_ms: 1,
            state,
        };
        write_record(&home().unwrap(), &record).unwrap();
    }

    fn go_quiet() {
        record_move(MovePhase::Quiet {
            reservation: Reservation::NotOwed,
            build_id: None,
            export: None,
            choices: Default::default(),
        });
    }

    fn unsaved() -> Vec<String> {
        unsaved_renewal::outstanding(&home().unwrap())
            .unwrap()
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    async fn drain(wait: Duration) -> Result<(), String> {
        off_the_runtime(move || drain_renewals(wait)).await
    }

    async fn eventually(what: &str, done: impl Fn() -> bool) {
        for _ in 0..600 {
            if done() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("never happened: {what}");
    }

    fn token(result: Result<Option<String>, String>) -> String {
        result.unwrap().expect("a token")
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn two_callers_at_either_site_spend_a_refresh_token_once() {
        open_for_test();
        let issuer = Issuer::start(9).await;
        save("spend-once", &issuer.login()).unwrap();
        let (first, second) = tokio::join!(
            get_valid_access_token("spend-once", None),
            get_valid_access_token("spend-once", None)
        );
        assert_eq!(
            (token(first), token(second)),
            ("access-1".into(), "access-1".into())
        );
        assert_eq!(issuer.counts(), (1, 0));

        let (first, second) = tokio::join!(
            reject("spend-once", Some("access-1"), true),
            reject("spend-once", Some("access-1"), true)
        );
        assert_eq!((first, second), (Rejection::Retry, Rejection::Retry));
        assert_eq!(issuer.counts(), (2, 0));
        assert_eq!(
            load("spend-once").unwrap().unwrap().access_token,
            "access-2"
        );
        assert!(unsaved().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_caller_that_stops_waiting_does_not_lose_the_new_token() {
        open_for_test();
        let issuer = Issuer::start(0).await;
        save("cancelled", &issuer.login()).unwrap();
        let caller =
            cairn_common::task::spawn(async { get_valid_access_token("cancelled", None).await });
        issuer.wait_for_request().await;
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        issuer.replies.add_permits(1);
        eventually("the renewed token is saved", || {
            load("cancelled").unwrap().unwrap().access_token == "access-1"
        })
        .await;
        eventually("the renewal is settled", || unsaved().is_empty()).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_reply_stays_recorded_until_a_later_renewal_settles_it() {
        open_for_test();
        let issuer = Issuer::start(9).await;
        save("lost-reply", &issuer.login()).unwrap();
        issuer.lose_replies.store(true, Ordering::SeqCst);
        assert!(get_valid_access_token("lost-reply", None).await.is_err());
        assert_eq!(status("lost-reply").state, "authorized");
        go_quiet();
        let refused = drain(Duration::ZERO).await.unwrap_err();
        assert!(refused.contains("lost-reply"), "{refused}");

        record_move(MovePhase::Abandoned);
        assert!(drain(Duration::ZERO).await.is_err(), "renewals still run");
        issuer.lose_replies.store(false, Ordering::SeqCst);
        assert_eq!(get_valid_access_token("lost-reply", None).await, Ok(None));
        assert_eq!(status("lost-reply").state, "needs_auth");
        go_quiet();
        drain(Duration::ZERO).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_retry_settles_a_doubtful_renewal_of_any_login_even_before_its_token_expires() {
        use crate::config::secrets::credential_key;
        use crate::security::mcp_oauth::retry_unsaved_renewals;

        open_for_test();
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            cairn_core_base::storage::LocalDb::open_migrated_for_test(dir.path().join("p.db"))
                .await
                .unwrap(),
        );
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('p-1','w','One','one','/one',1,1);",
        )
        .await
        .unwrap();
        crate::security::broker::slot::install(db);

        let ours = credential_key("linear", Some(std::path::Path::new("/one")));
        let (saved, lost) = (Issuer::start(9).await, Issuer::start(9).await);
        for (server, issuer) in [("linear", &saved), (ours.as_str(), &lost)] {
            let mut login = issuer.login();
            login.expires_at = Some(chrono::Utc::now().timestamp() + 3600);
            save(server, &login).unwrap();
            drop(LoginLease::of(server).unwrap().begin_spend().unwrap());
        }
        *lost.current.lock().unwrap() = "refresh-that-never-arrived".into();
        assert_eq!(unsaved().len(), 2);

        assert_eq!(retry_unsaved_renewals().await, Ok(Vec::new()));
        assert_eq!(load("linear").unwrap().unwrap().access_token, "access-1");
        assert_eq!(status(&ours).state, "needs_auth");
        assert_eq!((saved.counts(), lost.counts()), ((1, 0), (0, 1)));

        lost.lose_replies.store(true, Ordering::SeqCst);
        save(&ours, &lost.login()).unwrap();
        drop(LoginLease::of(&ours).unwrap().begin_spend().unwrap());
        let still = retry_unsaved_renewals().await.unwrap();
        let still: Vec<_> = still.iter().map(ToString::to_string).collect();
        assert_eq!(still, ["linear (project p-1)"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_save_is_temporary_and_is_retried_with_the_token_it_holds() {
        open_for_test();
        let issuer = Issuer::start(0).await;
        save("save-retried", &issuer.login()).unwrap();
        let caller = cairn_common::task::spawn(async {
            reject("save-retried", Some("access-0"), true).await
        });
        issuer.wait_for_request().await;
        let broken = break_for_test();
        issuer.replies.add_permits(1);
        assert!(matches!(caller.await.unwrap(), Rejection::Unavailable(_)));
        assert_eq!(unsaved(), ["save-retried"]);
        drop(broken);
        eventually("the held token is saved", || unsaved().is_empty()).await;
        assert_eq!(
            load("save-retried").unwrap().unwrap().access_token,
            "access-1"
        );
        assert_eq!(issuer.counts(), (1, 0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_save_that_never_succeeds_lets_go_and_is_reported_by_the_drain() {
        open_for_test();
        let issuer = Issuer::start(0).await;
        save("save-lost", &issuer.login()).unwrap();
        let caller =
            cairn_common::task::spawn(async { get_valid_access_token("save-lost", None).await });
        issuer.wait_for_request().await;
        let broken = break_for_test();
        issuer.replies.add_permits(1);
        assert!(caller.await.unwrap().is_err());
        let released = off_the_runtime(|| LoginLease::of("save-lost").map(drop)).await;
        assert_eq!(released, Ok(()));
        drop(broken);
        assert_eq!(status("save-lost").state, "authorized");
        go_quiet();
        let refused = drain(Duration::ZERO).await.unwrap_err();
        assert!(refused.contains("save-lost"), "{refused}");
    }

    #[tokio::test]
    async fn nothing_is_spent_when_the_renewal_cannot_be_recorded() {
        open_for_test();
        let issuer = Issuer::start(9).await;
        save("unrecordable", &issuer.login()).unwrap();
        let records = home().unwrap().join(unsaved_renewal::UNSAVED_RENEWALS_DIR);
        std::fs::write(records, "").unwrap();
        assert!(get_valid_access_token("unrecordable", None).await.is_err());
        assert!(matches!(
            reject("unrecordable", Some("access-0"), true).await,
            Rejection::Unavailable(_)
        ));
        assert_eq!(issuer.counts(), (0, 0));
        assert_eq!(status("unrecordable").state, "authorized");
    }

    #[tokio::test]
    async fn a_request_that_never_left_clears_only_its_own_record() {
        open_for_test();
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}/token", closed.local_addr().unwrap());
        drop(closed);
        save("unreachable", &expired(&endpoint)).unwrap();
        assert!(get_valid_access_token("unreachable", None).await.is_err());
        assert!(unsaved().is_empty());
        drop(
            LoginLease::of("unreachable")
                .unwrap()
                .begin_spend()
                .unwrap(),
        );
        assert!(get_valid_access_token("unreachable", None).await.is_err());
        assert_eq!(unsaved(), ["unreachable"]);
        delete("unreachable").unwrap();
        assert!(unsaved().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_drain_waits_for_a_renewal_in_progress_and_nothing_is_spent_after_it() {
        open_for_test();
        let issuer = Issuer::start(0).await;
        save("draining", &issuer.login()).unwrap();
        let caller =
            cairn_common::task::spawn(async { get_valid_access_token("draining", None).await });
        issuer.wait_for_request().await;
        go_quiet();
        assert!(drain(Duration::from_millis(100)).await.is_err());
        let draining = cairn_common::task::spawn(drain(Duration::from_secs(30)));
        issuer.replies.add_permits(1);
        assert_eq!(token(caller.await.unwrap()), "access-1");
        draining.await.unwrap().unwrap();

        issuer.replies.add_permits(9);
        assert_eq!(
            get_valid_access_token("draining", None).await,
            Ok(Some("access-1".into()))
        );
        assert!(matches!(
            reject("draining", Some("access-1"), true).await,
            Rejection::Unavailable(_)
        ));
        save("draining", &issuer.login()).unwrap();
        assert!(get_valid_access_token("draining", None).await.is_err());
        assert_eq!(issuer.counts(), (1, 0));
        assert_eq!(status("draining").state, "authorized");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_sign_in_holds_is_let_go_only_once_it_is_stored() {
        struct Held(std::sync::mpsc::Sender<bool>);
        impl Drop for Held {
            fn drop(&mut self) {
                let _ = self.0.send(load("held-sign-in").unwrap().is_some());
            }
        }
        open_for_test();
        let (released, stored_by_then) = std::sync::mpsc::channel();
        let sign_in = SignIn::begin("held-sign-in").await.unwrap();
        sign_in
            .save_while(sample("held"), Held(released))
            .await
            .unwrap();
        assert!(stored_by_then.recv().unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_drain_waits_for_a_first_sign_in_that_no_slot_names_yet() {
        open_for_test();
        let sign_in = SignIn::begin("first-sign-in").await.unwrap();
        go_quiet();
        assert!(drain(Duration::from_millis(100)).await.is_err());
        sign_in.save(sample("first")).await.unwrap();
        drain(Duration::from_secs(30)).await.unwrap();
        assert!(SignIn::begin("second-sign-in").await.is_err());
        assert!(Relocation::begin("first-sign-in", "elsewhere").is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_scope_step_up_during_a_renewal_keeps_the_new_tokens() {
        open_for_test();
        let issuer = Issuer::start(0).await;
        save("stepped-up", &issuer.login()).unwrap();
        let caller =
            cairn_common::task::spawn(async { get_valid_access_token("stepped-up", None).await });
        issuer.wait_for_request().await;
        record_scope_step_up("stepped-up", &["admin".to_string()]);
        issuer.replies.add_permits(1);
        assert_eq!(token(caller.await.unwrap()), "access-1");
        let saved = load("stepped-up").unwrap().unwrap();
        assert_eq!(saved.refresh_token.as_deref(), Some("refresh-1"));
        assert_eq!(saved.needs_scopes, ["admin"]);
    }

    #[tokio::test]
    async fn only_a_dead_grant_ends_a_login() {
        open_for_test();
        for (server, code, body) in [
            ("bad-client", 401, r#"{"error":"invalid_client"}"#),
            ("bad-request", 400, r#"{"error":"invalid_request"}"#),
            ("busy-issuer", 400, r#"{"error":"temporarily_unavailable"}"#),
            ("proxy-page", 400, "<html>bad gateway</html>"),
        ] {
            let (endpoint, _) = token_endpoint(code, body).await;
            save(server, &expired(&endpoint)).unwrap();
            assert!(get_valid_access_token(server, None).await.is_err());
            assert_eq!(
                reject(server, Some("access-0"), true).await,
                Rejection::Unchanged
            );
            assert_eq!(status(server).state, "authorized", "{server}");
            assert!(unsaved().contains(&server.to_string()), "{server}");
        }
    }

    #[tokio::test]
    async fn an_unusable_token_response_never_reaches_the_error() {
        open_for_test();
        for body in [
            r#"{"access_token":"body-secret-1","expires_in":"body-secret-2"}"#,
            r#"{"access_token":"body-secret-1","refresh_token":"body-sec"#,
            "body-secret-1",
        ] {
            let (endpoint, _) = token_endpoint(200, body).await;
            save("unusable-response", &expired(&endpoint)).unwrap();
            let error = get_valid_access_token("unusable-response", None)
                .await
                .unwrap_err();
            assert!(error.contains("unusable token response"), "{error}");
            assert!(!error.contains("body-sec"), "{error}");
            assert_eq!(
                reject("unusable-response", Some("access-0"), true).await,
                Rejection::Unchanged
            );
        }
    }

    #[tokio::test]
    async fn a_refusal_repeats_only_known_error_names() {
        open_for_test();
        for (status, body) in [
            (400, r#"{"error":"opaque_credential"}"#),
            (
                401,
                r#"{"error":"invalid_client","error_description":"opaque_credential"}"#,
            ),
            (503, "opaque_credential"),
        ] {
            let (endpoint, _) = token_endpoint(status, body).await;
            save("echoing-issuer", &expired(&endpoint)).unwrap();
            let error = get_valid_access_token("echoing-issuer", None)
                .await
                .unwrap_err();
            assert!(error.contains(&status.to_string()), "{error}");
            assert!(!error.contains("opaque"), "{error}");
            assert_eq!(error.contains("invalid_client"), status == 401, "{error}");
        }
    }

    #[test]
    fn a_relocated_login_keeps_the_doubt_about_its_last_renewal() {
        open_for_test();
        save("moved-from", &sample("a")).unwrap();
        drop(LoginLease::of("moved-from").unwrap().begin_spend().unwrap());
        let relocation = Relocation::begin("moved-from", "moved-to").unwrap();
        relocation.carry_unsaved().unwrap();
        relocation.source_removed();
        assert_eq!(unsaved(), ["moved-to"]);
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
        open_for_test();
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
        open_for_test();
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
        open_for_test();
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
        open_for_test();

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
        open_for_test();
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
        open_for_test();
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
        open_for_test();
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
        open_for_test();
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
        open_for_test();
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
        open_for_test();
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
