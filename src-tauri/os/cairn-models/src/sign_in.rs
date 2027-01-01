use std::future::Future;
use std::pin::Pin;

use serde::Serialize;

use crate::accounts::{AccountInfo, ApiProvider, CredentialStore, OAuthLogin, RoutedProvider};
use crate::codex::tokens::codex_account_identity;

pub type SignInFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInTarget {
    New,
    Account(String),
    NewOrMatching,
}

impl SignInTarget {
    pub fn account_id(&self) -> Option<&str> {
        match self {
            Self::Account(id) => Some(id),
            Self::New | Self::NewOrMatching => None,
        }
    }

    pub fn admits(&self, held: Option<&str>) -> Result<(), String> {
        match (self, held) {
            (Self::Account(id), Some(held)) if held == id => Ok(()),
            (Self::Account(id), _) => Err(format!(
                "The browser signed in as a different account than `{id}`, so nothing was stored. Sign in again as that account, or add the other one as a new account."
            )),
            (Self::New, Some(held)) => Err(format!(
                "That account is already held as `{held}`, so nothing was stored. Re-authenticate `{held}` instead of adding it again."
            )),
            (Self::New | Self::NewOrMatching, _) => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignInRecordError {
    pub kind: SignInFailureKind,
    pub message: String,
}

impl SignInRecordError {
    pub fn other(message: impl Into<String>) -> Self {
        Self {
            kind: SignInFailureKind::Other,
            message: message.into(),
        }
    }
}

impl From<String> for SignInRecordError {
    fn from(message: String) -> Self {
        Self::other(message)
    }
}

impl std::fmt::Display for SignInRecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

pub fn store_codex_sign_in(
    store: &mut CredentialStore,
    label: String,
    auth_json: String,
    project_id: Option<String>,
    target: &SignInTarget,
    now: i64,
) -> Result<AccountInfo, SignInRecordError> {
    let identity = codex_account_identity(&auth_json)?;
    let signed_in = identity.chatgpt_account_id.clone();
    let same_login = |stored: &str| {
        codex_account_identity(stored).is_ok_and(|held| held.chatgpt_account_id == signed_in)
    };
    let project_id = match target {
        SignInTarget::Account(id) => store
            .accounts
            .iter()
            .find(|account| account.id == *id)
            .map(|account| account.project_id.clone())
            .ok_or_else(|| {
                SignInRecordError::other(format!(
                    "Account `{id}` no longer exists, so nothing was stored."
                ))
            })?,
        SignInTarget::New | SignInTarget::NewOrMatching => project_id,
    };
    let held = store
        .held_oauth_account(ApiProvider::OpenAI, project_id.as_deref(), same_login)
        .map(|account| account.id.clone());
    target
        .admits(held.as_deref())
        .map_err(|message| SignInRecordError {
            kind: SignInFailureKind::WrongAccount,
            message,
        })?;
    Ok(store.upsert_oauth_account(
        ApiProvider::OpenAI,
        label,
        OAuthLogin {
            value: auth_json,
            email: identity.email,
            plan: identity.plan,
        },
        project_id,
        now,
        same_login,
    ))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignInRequest {
    pub sign_in_ref: String,
    pub provider: RoutedProvider,
    pub target: SignInTarget,
    pub project_id: Option<String>,
    pub device_code: bool,
}

// WHY: whoever holds this code while it lasts can attach their own login to the sign-in, so it has no
// readable Debug form and is serialized only into the answer to whoever started the sign-in.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct UserCode(String);

impl UserCode {
    pub fn new(code: impl Into<String>) -> Self {
        Self(code.into())
    }
}

impl std::fmt::Debug for UserCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UserCode(..)")
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum SignInStart {
    Connected {
        account: Box<AccountInfo>,
    },
    #[serde(rename_all = "camelCase")]
    Pending {
        #[serde(rename = "loginId")]
        sign_in_ref: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        account_id: Option<String>,
        #[serde(rename = "manualUrl")]
        open_url: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        user_code: Option<UserCode>,
        #[serde(skip_serializing_if = "Option::is_none")]
        warning: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum SignInStatus {
    Pending {
        #[serde(rename = "manualUrl", skip_serializing_if = "Option::is_none")]
        open_url: Option<String>,
        #[serde(rename = "userCode", skip_serializing_if = "Option::is_none")]
        user_code: Option<UserCode>,
    },
    Reconnecting {
        email: String,
        #[serde(rename = "manualUrl", skip_serializing_if = "Option::is_none")]
        open_url: Option<String>,
    },
    Connected {
        account: Box<AccountInfo>,
    },
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum SubmitCodeResult {
    Connected { account: Box<AccountInfo> },
    InvalidCode { message: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInError {
    BadRequest(String),
    Failed(String),
    Provider {
        message: String,
        reason: SignInReason,
    },
}

impl SignInError {
    pub fn message(&self) -> &str {
        match self {
            Self::BadRequest(message) | Self::Failed(message) | Self::Provider { message, .. } => {
                message
            }
        }
    }

    // WHY: `message` can hold a provider's own output, which only the person signing in may see.
    pub fn recordable(&self) -> &str {
        match self {
            Self::BadRequest(message) | Self::Failed(message) => message,
            Self::Provider { reason, .. } => reason.as_str(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignInReason(String);

impl SignInReason {
    pub fn cairn(text: impl Into<String>) -> Self {
        Self(text.into())
    }

    // WHY: no filter recognises every code a provider may print, so none of its text is kept:
    // only which of these known conditions it named, and an HTTP status.
    pub fn from_provider(what_failed: &str, output: &str) -> Self {
        const CONDITIONS: &[(&str, &[&str])] = &[
            (
                "access denied",
                &["access denied", "access_denied", "forbidden"],
            ),
            ("the code was not valid", &["invalid code", "invalid_grant"]),
            ("expired", &["expired"]),
            ("timed out", &["timed out", "timeout"]),
            ("rate limited", &["rate limit", "too many requests"]),
            (
                "network error",
                &[
                    "network",
                    "econn",
                    "enotfound",
                    "connection refused",
                    "connection reset",
                ],
            ),
            ("certificate error", &["certificate"]),
        ];
        let output = output.to_ascii_lowercase();
        let mut known: Vec<String> = CONDITIONS
            .iter()
            .filter(|(_, phrases)| phrases.iter().any(|phrase| output.contains(phrase)))
            .map(|(condition, _)| condition.to_string())
            .collect();
        known.extend(http_status(&output).map(|status| format!("HTTP {status}")));
        Self(if known.is_empty() {
            format!("{what_failed}. It gave an error Cairn does not recognise.")
        } else {
            format!("{what_failed}: {}.", known.join(", "))
        })
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn http_status(output: &str) -> Option<u16> {
    let words: Vec<&str> = output
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
        .collect();
    words.iter().enumerate().find_map(|(at, word)| {
        let next = match *word {
            "http" => at + 1,
            "status" if words.get(at + 1) == Some(&"code") => at + 2,
            "status" => at + 1,
            _ => return None,
        };
        words
            .get(next)?
            .parse()
            .ok()
            .filter(|status| (400..600).contains(status))
    })
}

impl std::fmt::Display for SignInError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSignIn {
    pub sign_in_ref: String,
    pub provider: RoutedProvider,
    pub account_id: Option<String>,
    pub started_at: i64,
    pub open_url: Option<String>,
    pub user_code: Option<UserCode>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignInFailureKind {
    Timeout,
    InvalidCode,
    ProviderRejected,
    CliUnavailable,
    WrongAccount,
    Abandoned,
    Other,
}

impl SignInFailureKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::InvalidCode => "invalid_code",
            Self::ProviderRejected => "provider_rejected",
            Self::CliUnavailable => "cli_unavailable",
            Self::WrongAccount => "wrong_account",
            Self::Abandoned => "abandoned",
            Self::Other => "other",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "timeout" => Self::Timeout,
            "invalid_code" => Self::InvalidCode,
            "provider_rejected" => Self::ProviderRejected,
            "cli_unavailable" => Self::CliUnavailable,
            "wrong_account" => Self::WrongAccount,
            "abandoned" => Self::Abandoned,
            "other" => Self::Other,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignInOutcome {
    Completed {
        account_id: String,
        email: Option<String>,
        plan: Option<String>,
    },
    Failed {
        kind: SignInFailureKind,
        account_id: Option<String>,
        reason: SignInReason,
    },
    Cancelled {
        account_id: Option<String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reason_from_a_provider_holds_none_of_its_text() {
        for (output, kept) in [
            (
                "Login failed: code: maplefern",
                "Claude refused the sign-in. It gave an error Cairn does not recognise.",
            ),
            (
                "Login failed: Request failed with status code 403 for maplefern",
                "Claude refused the sign-in: HTTP 403.",
            ),
            (
                "access_denied: maplefern expired",
                "Claude refused the sign-in: access denied, expired.",
            ),
            (
                "status code 123456, http maplefern",
                "Claude refused the sign-in. It gave an error Cairn does not recognise.",
            ),
        ] {
            assert_eq!(
                SignInReason::from_provider("Claude refused the sign-in", output).as_str(),
                kept
            );
        }
    }

    #[test]
    fn serializes_the_contract_the_frontend_switches_on() {
        let pending = serde_json::to_value(SignInStart::Pending {
            sign_in_ref: "abc".to_string(),
            account_id: None,
            open_url: Some("https://example.invalid/sign-in".to_string()),
            user_code: None,
            warning: None,
        })
        .expect("serializes");
        assert_eq!(
            pending,
            serde_json::json!({
                "status": "pending",
                "loginId": "abc",
                "manualUrl": "https://example.invalid/sign-in",
            })
        );

        let waiting = serde_json::to_value(SignInStatus::Pending {
            open_url: None,
            user_code: None,
        })
        .expect("serializes");
        assert_eq!(waiting, serde_json::json!({ "status": "pending" }));

        let with_code = SignInStatus::Pending {
            open_url: None,
            user_code: Some(UserCode::new("ABCD-1234")),
        };
        assert!(!format!("{with_code:?}").contains("ABCD"));
        assert_eq!(
            serde_json::to_value(with_code).expect("serializes"),
            serde_json::json!({ "status": "pending", "userCode": "ABCD-1234" })
        );

        let invalid = serde_json::to_value(SubmitCodeResult::InvalidCode {
            message: "Invalid code.".to_string(),
        })
        .expect("serializes");
        assert_eq!(
            invalid,
            serde_json::json!({ "status": "invalidCode", "message": "Invalid code." })
        );
    }

    #[test]
    fn failure_kinds_round_trip_through_their_stored_names() {
        for kind in [
            SignInFailureKind::Timeout,
            SignInFailureKind::InvalidCode,
            SignInFailureKind::ProviderRejected,
            SignInFailureKind::CliUnavailable,
            SignInFailureKind::WrongAccount,
            SignInFailureKind::Abandoned,
            SignInFailureKind::Other,
        ] {
            assert_eq!(SignInFailureKind::parse(kind.as_str()), Some(kind));
        }
        assert_eq!(SignInFailureKind::parse("cancelled"), None);
    }

    #[test]
    fn a_target_admits_only_the_account_it_was_authorized_for() {
        let account = SignInTarget::Account("acc_a".to_string());
        assert!(account.admits(Some("acc_a")).is_ok());
        assert!(account.admits(Some("acc_b")).is_err());
        assert!(account.admits(None).is_err());
        assert!(SignInTarget::New.admits(None).is_ok());
        assert!(SignInTarget::New.admits(Some("acc_a")).is_err());
        assert!(SignInTarget::NewOrMatching.admits(Some("acc_a")).is_ok());
        assert!(SignInTarget::NewOrMatching.admits(None).is_ok());
    }

    fn codex_auth(chatgpt_account_id: &str, refresh_token: &str) -> String {
        serde_json::json!({
            "auth_mode": "chatgpt",
            "tokens": {
                "id_token": "id",
                "access_token": "access",
                "refresh_token": refresh_token,
                "account_id": chatgpt_account_id,
            }
        })
        .to_string()
    }

    fn store() -> CredentialStore {
        CredentialStore {
            user_id: "test".to_string(),
            accounts: Vec::new(),
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::from("/nonexistent"),
        }
    }

    fn record(
        store: &mut CredentialStore,
        auth: String,
        target: &SignInTarget,
    ) -> Result<AccountInfo, SignInRecordError> {
        store_codex_sign_in(store, "Codex".to_string(), auth, None, target, 0)
    }

    fn refresh_token_of(store: &CredentialStore, id: &str) -> String {
        let account = store
            .accounts
            .iter()
            .find(|account| account.id == id)
            .unwrap();
        match &account.auth {
            crate::accounts::ProviderAuth::OAuthToken { value } => value.clone(),
            other => panic!("unexpected auth {other:?}"),
        }
    }

    #[test]
    fn a_reauthentication_completed_as_another_account_stores_nothing() {
        let mut store = store();
        let a = record(
            &mut store,
            codex_auth("chatgpt-a", "rt-a"),
            &SignInTarget::New,
        )
        .unwrap();
        let refused = record(
            &mut store,
            codex_auth("chatgpt-b", "rt-b"),
            &SignInTarget::Account(a.id.clone()),
        )
        .unwrap_err();
        assert_eq!(refused.kind, SignInFailureKind::WrongAccount);
        assert_eq!(store.accounts.len(), 1);
        assert!(refresh_token_of(&store, &a.id).contains("rt-a"));

        let renewed = record(
            &mut store,
            codex_auth("chatgpt-a", "rt-a2"),
            &SignInTarget::Account(a.id.clone()),
        )
        .unwrap();
        assert_eq!(renewed.id, a.id);
        assert!(refresh_token_of(&store, &a.id).contains("rt-a2"));
    }

    #[test]
    fn a_new_account_completed_as_a_held_one_overwrites_nothing() {
        let mut store = store();
        let held = record(
            &mut store,
            codex_auth("chatgpt-a", "rt-a"),
            &SignInTarget::New,
        )
        .unwrap();
        let refused = record(
            &mut store,
            codex_auth("chatgpt-a", "rt-new"),
            &SignInTarget::New,
        )
        .unwrap_err();
        assert_eq!(refused.kind, SignInFailureKind::WrongAccount);
        assert_eq!(store.accounts.len(), 1);
        assert!(refresh_token_of(&store, &held.id).contains("rt-a\""));

        let replaced = record(
            &mut store,
            codex_auth("chatgpt-a", "rt-new"),
            &SignInTarget::NewOrMatching,
        )
        .unwrap();
        assert_eq!(replaced.id, held.id);
        assert_eq!(store.accounts.len(), 1);
    }
}
