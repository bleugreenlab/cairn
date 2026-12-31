use std::sync::{Arc, Mutex};

use serde_json::Value;

use crate::accounts::{
    account_lease_scope, ApiProvider, CredentialAccess, LoginError, ProviderAuth,
    ProviderSlotVersion, OAUTH_FIELD,
};
use crate::subscription::ModelHost;

pub const GENERATION_FIELD: &str = "cairn_refresh_generation";

const CODEX_PROVIDER: &str = "openai";

// WHY: deliberately not Debug, so a token set cannot reach a panic message or a
// log line.
#[derive(Clone)]
pub struct CodexOAuthTokens {
    pub id_token: String,
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub chatgpt_account_id: Option<String>,
}

impl CodexOAuthTokens {
    pub fn visit_secret_values<E>(
        &self,
        mut visit: impl FnMut(&str, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        let tokens = self;
        visit("id", &tokens.id_token)?;
        visit("access", &tokens.access_token)?;
        if let Some(refresh) = tokens.refresh_token.as_deref() {
            visit("refresh", refresh)?;
        }
        Ok(())
    }
}

// WHY: deliberately not Debug, and it has no refresh token: a session holds only
// what it presents, and the renewer alone reads the token it spends.
#[derive(Clone)]
pub struct CodexSessionLogin {
    pub slot: ProviderSlotVersion,
    pub id_token: String,
    pub access_token: String,
    pub chatgpt_account_id: String,
}

impl CodexSessionLogin {
    pub fn new(slot: ProviderSlotVersion, tokens: &CodexOAuthTokens) -> Result<Self, String> {
        Ok(Self {
            slot,
            id_token: tokens.id_token.clone(),
            access_token: tokens.access_token.clone(),
            chatgpt_account_id: tokens
                .chatgpt_account_id
                .clone()
                .ok_or_else(|| "Missing ChatGPT account id in Codex auth tokens".to_string())?,
        })
    }
}

pub struct CodexAuthState {
    account_id: String,
    login: CodexSessionLogin,
    refusal: Option<String>,
}

fn register_codex_token(host: &dyn ModelHost, account_id: &str, name: &str, value: &str) {
    host.register_secret(CODEX_PROVIDER, &format!("{account_id}/{name}"), value);
}

impl CodexAuthState {
    pub fn new(host: &dyn ModelHost, account_id: String, login: CodexSessionLogin) -> Self {
        let state = Self {
            account_id,
            login,
            refusal: None,
        };
        state.register_login(host);
        state
    }

    pub fn open(
        host: &dyn ModelHost,
        account_id: &str,
        access: CredentialAccess,
    ) -> Result<Self, LoginError> {
        let not_connected =
            || format!("Cairn account {account_id} is no longer a connected OpenAI OAuth account");
        let metadata = host
            .store()
            .metadata()
            .map_err(LoginError::Unavailable)?
            .ok_or_else(not_connected)?;
        let account = metadata
            .accounts
            .iter()
            .find(|account| account.id == account_id)
            .ok_or_else(not_connected)?;
        let (ApiProvider::OpenAI, ProviderAuth::OAuthToken { value: slot }) =
            (&account.api_provider, &account.auth)
        else {
            return Err(not_connected().into());
        };
        let (stored, mut fields) = host
            .account_secrets()
            .ok_or_else(|| {
                LoginError::Unavailable(
                    "The secret store is not available in this process".to_string(),
                )
            })?
            .read_slot_with_access(
                slot,
                &[OAUTH_FIELD],
                account.api_provider.as_str(),
                account_id,
                "Codex session",
                access,
            )?
            .ok_or_else(|| format!("The sealed login for Cairn account {account_id} is missing"))?;
        let sealed = fields.remove(OAUTH_FIELD).ok_or_else(|| {
            format!("The sealed login for Cairn account {account_id} is incomplete")
        })?;
        let tokens = parse_codex_oauth_tokens(sealed.expose())?;
        // WHY: the broker registers the sealed JSON as one value, so each token in
        // it is registered here before anything can print one on its own.
        let Ok(()) = tokens.visit_secret_values(|name, value| {
            register_codex_token(host, account_id, name, value);
            Ok::<_, std::convert::Infallible>(())
        });
        let slot = ProviderSlotVersion {
            slot_ref: stored.slot_ref,
            generation: stored.generation,
        };
        Ok(Self::new(
            host,
            account_id.to_string(),
            CodexSessionLogin::new(slot, &tokens)?,
        ))
    }

    fn register_login(&self, host: &dyn ModelHost) {
        register_codex_token(host, &self.account_id, "id", &self.login.id_token);
        register_codex_token(host, &self.account_id, "access", &self.login.access_token);
    }

    pub fn login(&self) -> &CodexSessionLogin {
        &self.login
    }

    pub fn access_token_expires_at(&self) -> Option<i64> {
        crate::accounts::jwt_claims(&self.login.access_token)?
            .get("exp")?
            .as_i64()
    }

    pub fn cairn_account_id(&self) -> &str {
        &self.account_id
    }

    pub fn token_refusal(&self) -> Option<String> {
        self.refusal.clone()
    }

    pub(crate) fn set_token_refusal(&mut self, refusal: Option<String>) {
        self.refusal = refusal;
    }

    pub fn refresh_request(&self) -> CodexRefreshRequest {
        CodexRefreshRequest {
            cairn_account_id: self.account_id.clone(),
            slot: self.login.slot.clone(),
        }
    }

    fn adopt(
        &mut self,
        host: &dyn ModelHost,
        asked: &ProviderSlotVersion,
        answer: CodexSessionLogin,
    ) {
        if supersedes(&answer.slot, asked, &self.login.slot) {
            self.login = answer;
            self.register_login(host);
        }
    }
}

// WHY: a renewed token that is still being saved arrives under the version it was
// minted from, so an answer to the version still held replaces it. A recreated slot
// restarts its generations, so versions of different slots have no order: whichever
// slot differs from the one asked about is the later one.
fn supersedes(
    answer: &ProviderSlotVersion,
    asked: &ProviderSlotVersion,
    held: &ProviderSlotVersion,
) -> bool {
    if answer.slot_ref == held.slot_ref {
        answer.generation > held.generation || (answer == held && held == asked)
    } else {
        held.slot_ref == asked.slot_ref
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexRefreshRequest {
    pub cairn_account_id: String,
    pub slot: ProviderSlotVersion,
}

pub fn refresh_session_tokens(
    host: &dyn ModelHost,
    state: &Arc<Mutex<CodexAuthState>>,
    refresh: impl FnOnce(CodexRefreshRequest) -> Result<CodexSessionLogin, CodexRefreshFailure>,
) -> Result<CodexSessionLogin, CodexRefreshFailure> {
    let lock = || {
        state
            .lock()
            .map_err(|_| CodexRefreshFailure::transient(None, "auth state lock poisoned"))
    };
    let request = lock()?.refresh_request();
    let asked = request.slot.clone();
    let outcome = refresh(request);
    let mut state = lock()?;
    match outcome {
        Ok(answer) => state.adopt(host, &asked, answer),
        Err(failure) if state.login.slot == asked => return Err(failure),
        Err(failure) => log::debug!(
            "Codex renewal for Cairn account {} failed ({}) after a newer login was adopted",
            state.account_id,
            failure.kind.as_str()
        ),
    }
    Ok(state.login.clone())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexAccountRef {
    pub cairn_account_id: String,
    pub label: String,
    pub email: Option<String>,
}

impl CodexAccountRef {
    pub fn display(&self) -> String {
        match &self.email {
            Some(email) => format!(
                "\"{}\" ({email}, Cairn account {})",
                self.label, self.cairn_account_id
            ),
            None => format!(
                "\"{}\" (Cairn account {})",
                self.label, self.cairn_account_id
            ),
        }
    }

    pub fn lease_scope(&self) -> String {
        account_lease_scope(ApiProvider::OpenAI, &self.cairn_account_id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexRefreshFailureKind {
    Busy,
    Transient,
    Unavailable,
    Unrecoverable,
}

impl CodexRefreshFailureKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Busy => "busy",
            Self::Transient => "transient",
            Self::Unavailable => "unavailable",
            Self::Unrecoverable => "unrecoverable",
        }
    }
}

#[derive(Debug, Clone)]
pub struct CodexRefreshFailure {
    pub account: Option<Box<CodexAccountRef>>,
    pub kind: CodexRefreshFailureKind,
    pub detail: String,
}

impl CodexRefreshFailure {
    pub fn new(
        account: Option<&CodexAccountRef>,
        kind: CodexRefreshFailureKind,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            account: account.cloned().map(Box::new),
            kind,
            detail: detail.into(),
        }
    }

    pub fn busy(account: &CodexAccountRef, detail: impl Into<String>) -> Self {
        Self::new(Some(account), CodexRefreshFailureKind::Busy, detail)
    }

    pub fn transient(account: Option<&CodexAccountRef>, detail: impl Into<String>) -> Self {
        Self::new(account, CodexRefreshFailureKind::Transient, detail)
    }

    pub fn unrecoverable(account: Option<&CodexAccountRef>, detail: impl Into<String>) -> Self {
        Self::new(account, CodexRefreshFailureKind::Unrecoverable, detail)
    }

    pub fn operator_message(&self) -> String {
        let who = match &self.account {
            Some(account) => format!("Codex account {}", account.display()),
            None => "this session's Codex account".to_string(),
        };
        match self.kind {
            CodexRefreshFailureKind::Busy => format!(
                "{who} is being renewed by another Cairn process and did not finish in time ({}). Cairn will retry.",
                self.detail
            ),
            CodexRefreshFailureKind::Transient | CodexRefreshFailureKind::Unavailable => format!(
                "Renewing {who} failed: {}. Cairn will retry on the next request.",
                self.detail
            ),
            CodexRefreshFailureKind::Unrecoverable => format!(
                "{who} can no longer be renewed: {}. Reconnect that account from Settings → Providers.",
                self.detail
            ),
        }
    }
}

impl std::fmt::Display for CodexRefreshFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.operator_message())
    }
}

pub(crate) fn json_string(value: Option<&Value>) -> Option<String> {
    value.and_then(Value::as_str).map(str::to_owned)
}

pub fn codex_refresh_generation(auth_json: &str) -> u64 {
    serde_json::from_str::<Value>(auth_json)
        .ok()
        .and_then(|value| value.get(GENERATION_FIELD).and_then(Value::as_u64))
        .unwrap_or(0)
}

pub fn codex_credential_refresh_token(auth_json: &str) -> Option<String> {
    parse_codex_oauth_tokens(auth_json)
        .ok()
        .and_then(|tokens| tokens.refresh_token)
}

pub fn parse_codex_oauth_tokens(auth_json: &str) -> Result<CodexOAuthTokens, String> {
    let value: Value =
        serde_json::from_str(auth_json).map_err(|e| format!("Invalid Codex OAuth JSON: {}", e))?;
    let tokens = value
        .get("tokens")
        .and_then(|v| v.as_object())
        .ok_or_else(|| "Missing tokens field".to_string())?;
    let id_token =
        json_string(tokens.get("id_token")).ok_or_else(|| "Missing id_token".to_string())?;
    let access_token = json_string(tokens.get("access_token"))
        .ok_or_else(|| "Missing access_token".to_string())?;
    let refresh_token = json_string(tokens.get("refresh_token"));
    let chatgpt_account_id = token_chatgpt_account_id(tokens, &access_token);
    if chatgpt_account_id.is_none() {
        return Err("Missing ChatGPT account id in Codex auth tokens".to_string());
    }
    Ok(CodexOAuthTokens {
        id_token,
        access_token,
        refresh_token,
        chatgpt_account_id,
    })
}

// WHY: unverified on purpose: the id only selects which stored account a token
// belongs to and never authorizes anything.
pub fn extract_chatgpt_account_id_from_jwt(jwt: &str) -> Option<String> {
    json_string(
        crate::accounts::jwt_claims(jwt)?
            .pointer("/https:~1~1api.openai.com~1auth/chatgpt_account_id"),
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexAccountIdentity {
    pub chatgpt_account_id: String,
    pub email: Option<String>,
    pub plan: Option<String>,
}

pub fn codex_account_identity(auth_json: &str) -> Result<CodexAccountIdentity, String> {
    let tokens = parse_codex_oauth_tokens(auth_json)?;
    let chatgpt_account_id = tokens
        .chatgpt_account_id
        .ok_or_else(|| "Missing ChatGPT account id in Codex auth tokens".to_string())?;
    let claims = crate::accounts::jwt_claims(&tokens.id_token).unwrap_or(Value::Null);
    let email = json_string(claims.get("email"))
        .or_else(|| json_string(claims.pointer("/https:~1~1api.openai.com~1profile/email")));
    let plan = json_string(claims.pointer("/https:~1~1api.openai.com~1auth/chatgpt_plan_type"));
    Ok(CodexAccountIdentity {
        chatgpt_account_id,
        email,
        plan,
    })
}

fn token_chatgpt_account_id(
    tokens: &serde_json::Map<String, Value>,
    access_token: &str,
) -> Option<String> {
    extract_chatgpt_account_id_from_jwt(access_token)
        .or_else(|| json_string(tokens.get("account_id")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;

    fn unsigned_jwt(payload: &str) -> String {
        format!("header.{}.signature", URL_SAFE_NO_PAD.encode(payload))
    }

    #[test]
    fn a_refresh_request_debug_names_only_the_cairn_account_and_slot_version() {
        let request = CodexRefreshRequest {
            cairn_account_id: "cairn-123".to_string(),
            slot: crate::subscription::testing::codex_slot(1, 7),
        };
        assert_eq!(
            format!("{request:?}"),
            format!(
                "CodexRefreshRequest {{ cairn_account_id: \"cairn-123\", slot: {:?} }}",
                request.slot
            )
        );
    }

    #[test]
    fn account_identity_reads_id_token_claims() {
        let access_token =
            unsigned_jwt(r#"{"https://api.openai.com/auth":{"chatgpt_account_id":"acct-123"}}"#);
        let id_token = unsigned_jwt(
            r#"{"email":"pilot@example.com","https://api.openai.com/auth":{"chatgpt_plan_type":"pro"}}"#,
        );
        let auth_json = serde_json::json!({
            "auth_mode": "chatgpt",
            "tokens": {
                "id_token": id_token,
                "access_token": access_token,
                "refresh_token": "refresh-token",
            }
        });

        let identity = codex_account_identity(&auth_json.to_string()).expect("identity parsed");

        assert_eq!(identity.chatgpt_account_id, "acct-123");
        assert_eq!(identity.email.as_deref(), Some("pilot@example.com"));
        assert_eq!(identity.plan.as_deref(), Some("pro"));
    }

    #[test]
    fn account_identity_without_profile_claims_still_has_an_account_id() {
        let access_token = unsigned_jwt(r#"{"sub":"user"}"#);
        let auth_json = serde_json::json!({
            "auth_mode": "chatgpt",
            "tokens": {
                "id_token": "not-a-jwt",
                "access_token": access_token,
                "refresh_token": "refresh-token",
                "account_id": "acct-fallback"
            }
        });

        let identity = codex_account_identity(&auth_json.to_string()).expect("identity parsed");

        assert_eq!(identity.chatgpt_account_id, "acct-fallback");
        assert!(identity.email.is_none());
        assert!(identity.plan.is_none());
    }
}
