use std::sync::{Arc, Mutex};

use serde_json::Value;

use crate::accounts::{ApiProvider, CredentialStore, ProviderAccount, ProviderAuth};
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

pub struct CodexAuthState {
    account_id: Option<String>,
    tokens: CodexOAuthTokens,
    refusal: Option<String>,
}

fn register_codex_tokens(
    host: &dyn ModelHost,
    account_id: Option<&str>,
    tokens: &CodexOAuthTokens,
) {
    let account = account_id.unwrap_or("default");
    let Ok(()) = tokens.visit_secret_values(|suffix, value| {
        host.register_secret(CODEX_PROVIDER, &format!("{account}/{suffix}"), value);
        Ok::<_, std::convert::Infallible>(())
    });
}

impl CodexAuthState {
    pub fn new_for_account(
        host: &dyn ModelHost,
        raw_json: &str,
        account_id: Option<String>,
    ) -> Result<Self, String> {
        let tokens = parse_codex_oauth_tokens(raw_json)?;
        register_codex_tokens(host, account_id.as_deref(), &tokens);
        Ok(Self {
            account_id,
            tokens,
            refusal: None,
        })
    }

    pub fn tokens(&self) -> CodexOAuthTokens {
        self.tokens.clone()
    }

    pub fn id_access_pair(&self) -> (String, String) {
        (
            self.tokens.id_token.clone(),
            self.tokens.access_token.clone(),
        )
    }

    pub fn chatgpt_account_id(&self) -> Option<String> {
        self.tokens.chatgpt_account_id.clone()
    }

    pub fn access_token_expires_at(&self) -> Option<i64> {
        crate::accounts::jwt_claims(&self.tokens.access_token)?
            .get("exp")?
            .as_i64()
    }

    pub fn cairn_account_id(&self) -> Option<String> {
        self.account_id.clone()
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
            chatgpt_account_id: self.tokens.chatgpt_account_id.clone(),
            spending: self.tokens.refresh_token.clone(),
        }
    }

    pub fn adopt(&mut self, host: &dyn ModelHost, published_json: &str) -> Result<(), String> {
        let tokens = parse_codex_oauth_tokens(published_json)?;
        register_codex_tokens(host, self.account_id.as_deref(), &tokens);
        self.tokens = tokens;
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct CodexRefreshRequest {
    pub cairn_account_id: Option<String>,
    pub chatgpt_account_id: Option<String>,
    pub spending: Option<String>,
}

impl std::fmt::Debug for CodexRefreshRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodexRefreshRequest")
            .field("cairn_account_id", &self.cairn_account_id)
            .field("chatgpt_account_id", &self.chatgpt_account_id)
            .field("has_spending_token", &self.spending.is_some())
            .finish()
    }
}

pub fn refresh_session_tokens(
    host: &dyn ModelHost,
    state_arc: &Arc<Mutex<CodexAuthState>>,
    refresh: impl FnOnce(CodexRefreshRequest) -> Result<(String, CodexAccountRef), CodexRefreshFailure>,
) -> Result<CodexOAuthTokens, CodexRefreshFailure> {
    let request = state_arc
        .lock()
        .map_err(|_| CodexRefreshFailure::transient(None, "auth state lock poisoned"))?
        .refresh_request();
    let (published, account) = refresh(request)?;
    let mut guard = state_arc
        .lock()
        .map_err(|_| CodexRefreshFailure::transient(Some(&account), "auth state lock poisoned"))?;
    guard
        .adopt(host, &published)
        .map_err(|e| CodexRefreshFailure::transient(Some(&account), e))?;
    Ok(guard.tokens())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodexAccountRef {
    pub cairn_account_id: String,
    pub chatgpt_account_id: Option<String>,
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

    // WHY: every Cairn process on the machine contends on this exact name;
    // renaming it splits the single-spender lock.
    pub fn lease_scope(&self) -> String {
        format!("openai-oauth-{}", self.cairn_account_id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexRefreshFailureKind {
    Busy,
    Transient,
    Unrecoverable,
}

impl CodexRefreshFailureKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Busy => "busy",
            Self::Transient => "transient",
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
            CodexRefreshFailureKind::Transient => format!(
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

pub fn openai_oauth_json(account: &ProviderAccount) -> Option<String> {
    match (&account.api_provider, &account.auth) {
        (ApiProvider::OpenAI, ProviderAuth::OAuthToken { value }) => Some(value.clone()),
        _ => None,
    }
}

pub fn stored_chatgpt_account_id(auth_json: &str) -> Option<String> {
    parse_codex_oauth_tokens(auth_json)
        .ok()
        .and_then(|tokens| tokens.chatgpt_account_id)
}

pub fn find_codex_oauth_account_id(store: &CredentialStore, auth_json: &str) -> Option<String> {
    if let Some(wanted) = stored_chatgpt_account_id(auth_json) {
        if let Some(account) = store.accounts.iter().find(|account| {
            openai_oauth_json(account)
                .and_then(|json| stored_chatgpt_account_id(&json))
                .as_deref()
                == Some(wanted.as_str())
        }) {
            return Some(account.id.clone());
        }
    }
    store
        .accounts
        .iter()
        .find(|account| openai_oauth_json(account).as_deref() == Some(auth_json))
        .map(|account| account.id.clone())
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
    fn refresh_request_debug_never_prints_the_token() {
        let token = "fixture-refresh-secret";
        let mut request = CodexRefreshRequest {
            cairn_account_id: Some("cairn-123".to_string()),
            chatgpt_account_id: Some("chatgpt-456".to_string()),
            spending: Some(token.to_string()),
        };
        let debug = format!("{request:?}");
        assert!(!debug.contains(token));
        assert!(debug.contains("cairn-123"));
        assert!(debug.contains("chatgpt-456"));
        assert!(debug.contains("has_spending_token: true"));

        request.spending = None;
        assert!(format!("{request:?}").contains("has_spending_token: false"));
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
