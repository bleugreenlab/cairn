use cairn_common::authorization::{AuthorityDecision, AuthorityRequest};
use cairn_common::contract::SIGN_IN_PROVIDERS;
use cairn_models::accounts::{AccountInfo, ApiProvider, RoutedProvider};
use cairn_models::interface::{ModelScope, Models};
use cairn_models::subscription::PendingSignIn;
use cairn_uri::{parse_uri, CairnResource};
use serde_json::Value;

use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::account_events::SignInInitiator;
use cairn_core::internal::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ModelAccountChange {
    StartSignIn {
        provider: RoutedProvider,
    },
    ReSignIn {
        account_id: String,
        provider: RoutedProvider,
    },
    SubmitCode {
        account_id: String,
        code: String,
    },
    CancelSignIn {
        account_id: String,
    },
    RefreshProvider {
        backend: String,
    },
    RefreshAccount {
        account_id: String,
        backend: Option<String>,
    },
    SetPlan {
        account_id: String,
        plan: Option<String>,
    },
    UseReset {
        account_id: String,
    },
}

impl ModelAccountChange {
    pub(crate) fn authority(&self) -> Option<AuthorityRequest> {
        use cairn_core::authorization::{normalize, WORKSPACE_ID};
        match self {
            Self::StartSignIn { provider } => {
                Some(normalize::provider_sign_in(WORKSPACE_ID, *provider, None))
            }
            Self::ReSignIn {
                account_id,
                provider,
            } => Some(normalize::provider_sign_in(
                WORKSPACE_ID,
                *provider,
                Some(account_id),
            )),
            Self::UseReset { account_id } => Some(normalize::usage_reset_spend(
                RoutedProvider::Codex,
                account_id,
            )),
            Self::SubmitCode { .. }
            | Self::CancelSignIn { .. }
            | Self::RefreshProvider { .. }
            | Self::RefreshAccount { .. }
            | Self::SetPlan { .. } => None,
        }
    }
}

fn sign_in_provider(value: &str) -> Result<RoutedProvider, String> {
    RoutedProvider::for_backend(value).ok_or_else(|| {
        format!(
            "payload.provider '{value}' cannot be signed in here; a sign-in is for a subscription: {SIGN_IN_PROVIDERS}. Add an API key, host, or custom endpoint through cairn://settings `accounts` or Settings → Providers."
        )
    })
}

fn payload_text<'a>(payload: Option<&'a Value>, key: &str) -> Option<&'a str> {
    payload?.get(key)?.as_str().map(str::trim)
}

fn credential_kind(account: &AccountInfo) -> String {
    match account.auth_type.as_str() {
        "api_key" => "an API key".to_string(),
        "base_url" => "a host".to_string(),
        "actual_target" => "an Actual target".to_string(),
        "custom_endpoint" => "a custom endpoint".to_string(),
        other => format!("a `{other}` credential"),
    }
}

fn subscription_of(account: &AccountInfo) -> Result<RoutedProvider, String> {
    match (account.auth_type.as_str(), account.api_provider) {
        ("claude_profile", _) => Ok(RoutedProvider::Claude),
        ("agy_profile", ApiProvider::Agy) => Ok(RoutedProvider::Agy),
        ("oauth_token", ApiProvider::OpenAI) => Ok(RoutedProvider::Codex),
        _ => Err(format!(
            "Account `{}` holds {}, not a subscription sign-in, so there is nothing to sign in to. Change its credential through cairn://settings `accounts` or Settings → Providers.",
            account.id,
            credential_kind(account)
        )),
    }
}

fn usage_backend(account: &AccountInfo) -> Option<String> {
    if let Ok(provider) = subscription_of(account) {
        return Some(provider.backend().to_string());
    }
    let reported = serde_json::to_value(account).unwrap_or_default();
    reported["compatibleBackends"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .find(|backend| !matches!(*backend, "claude" | "codex"))
        .map(ToString::to_string)
}

fn workspace_account(orch: &Orchestrator, id: &str) -> Result<AccountInfo, String> {
    orch.list_accounts(None)?
        .into_iter()
        .find(|account| account.id == id)
        .ok_or_else(|| {
            format!(
                "No account `{id}` in this workspace. Accounts and recent failed sign-ins are listed at cairn://models/accounts."
            )
        })
}

pub(crate) fn parse_models_account_change(
    orch: &Orchestrator,
    item: &ChangeItem,
) -> Option<Result<ModelAccountChange, String>> {
    let resource = parse_uri(&item.target)?;
    let payload = item.payload.as_ref();
    Some(match (resource, item.mode) {
        (CairnResource::ModelsAccounts, ChangeMode::Append) => {
            match payload_text(payload, "provider") {
                Some(provider) => sign_in_provider(provider)
                    .map(|provider| ModelAccountChange::StartSignIn { provider }),
                None => Err(format!(
                    "payload.provider is required: the subscription to sign in to ({SIGN_IN_PROVIDERS})."
                )),
            }
        }
        (CairnResource::ModelsAccounts, ChangeMode::Patch) => {
            match payload_text(payload, "action") {
                Some("refresh_usage") => refresh_provider(orch, payload_text(payload, "provider")),
                Some("set_plan") => set_plan(orch, payload),
                Some("use_reset") => use_reset(orch, payload),
                Some(other) => Err(format!(
                    "payload.action '{other}' is not supported on cairn://models/accounts; refresh_usage re-measures one provider's accounts, set_plan names an account's plan, and use_reset spends one of a Codex account's usage resets. To sign in, append {{provider}}; to act on one account, patch cairn://models/accounts/<id>."
                )),
                None => Err(
                    "payload.action is required: refresh_usage | set_plan | use_reset.".to_string(),
                ),
            }
        }
        (CairnResource::ModelsAccount { id }, ChangeMode::Patch) => {
            account_change(orch, &id, payload)
        }
        _ => return None,
    })
}

fn set_plan(orch: &Orchestrator, payload: Option<&Value>) -> Result<ModelAccountChange, String> {
    let id = payload_text(payload, "account")
        .filter(|id| !id.is_empty())
        .ok_or("payload.account is required with set_plan: the account id.")?;
    let account = workspace_account(orch, id)?;
    let Some(subscription) = account.subscription() else {
        return Err(format!(
            "Account `{id}` is not a subscription, so it has no plan to set."
        ));
    };
    let keys: Vec<&str> = subscription
        .options
        .iter()
        .map(|option| option.key.as_str())
        .collect();
    if keys.is_empty() {
        return Err(format!(
            "Account `{id}`'s plan is {}, as its provider reports it; there is nothing to choose.",
            subscription.label
        ));
    }
    let plan = match payload.and_then(|payload| payload.get("plan")) {
        None => {
            return Err(format!(
                "payload.plan is required with set_plan: {} (or null to clear).",
                keys.join(" | ")
            ))
        }
        Some(Value::Null) => None,
        Some(Value::String(plan)) if keys.contains(&plan.trim()) => Some(plan.trim().to_string()),
        Some(other) => {
            return Err(format!(
                "payload.plan {other} is not one of account `{id}`'s plans: {} (or null to clear).",
                keys.join(" | ")
            ))
        }
    };
    Ok(ModelAccountChange::SetPlan {
        account_id: account.id,
        plan,
    })
}

fn use_reset(orch: &Orchestrator, payload: Option<&Value>) -> Result<ModelAccountChange, String> {
    let provider = payload_text(payload, "provider")
        .filter(|provider| !provider.is_empty())
        .ok_or("payload.provider is required with use_reset: codex.")?;
    let id = payload_text(payload, "account")
        .filter(|id| !id.is_empty())
        .ok_or("payload.account is required with use_reset: the account id.")?;
    if provider != "codex" {
        return Err(
            cairn_core::internal::orchestrator::usage_refresh::usage_reset_unsupported(provider),
        );
    }
    let account = workspace_account(orch, id)?;
    match subscription_of(&account) {
        Ok(RoutedProvider::Codex) => Ok(ModelAccountChange::UseReset {
            account_id: account.id,
        }),
        Ok(other) => Err(format!(
            "Account `{id}` is a {} sign-in, not a codex one.",
            other.backend()
        )),
        Err(error) => Err(error),
    }
}

fn refresh_provider(
    orch: &Orchestrator,
    provider: Option<&str>,
) -> Result<ModelAccountChange, String> {
    installed_provider(orch, provider, "re-measure")
        .map(|backend| ModelAccountChange::RefreshProvider { backend })
}

pub(crate) fn installed_provider(
    orch: &Orchestrator,
    provider: Option<&str>,
    purpose: &str,
) -> Result<String, String> {
    let catalog = Models::catalog(orch, &ModelScope::workspace())?;
    let installed: Vec<String> = catalog
        .installed()
        .map(|provider| provider.descriptor.key.to_string())
        .collect();
    match provider {
        Some(key) if installed.iter().any(|installed| installed == key) => Ok(key.to_string()),
        Some(key) => Err(format!(
            "No installed provider '{key}'. Installed: {}.",
            installed.join(", ")
        )),
        None => Err(format!(
            "payload.provider is required: the installed provider to {purpose} ({}).",
            installed.join(", ")
        )),
    }
}

fn submit_code(account_id: &str, payload: Option<&Value>) -> Result<ModelAccountChange, String> {
    match payload_text(payload, "code") {
        Some(code) if !code.is_empty() => Ok(ModelAccountChange::SubmitCode {
            account_id: account_id.to_string(),
            code: code.to_string(),
        }),
        _ => Err(
            "payload.code is required with submit_code: the whole code the sign-in page shows."
                .to_string(),
        ),
    }
}

// WHY: a new Antigravity account has no row until it is signed in, so what continues its
// sign-in is matched here rather than against the accounts.
fn unlisted_sign_in_change(
    pending: &[PendingSignIn],
    id: &str,
    payload: Option<&Value>,
) -> Option<Result<ModelAccountChange, String>> {
    pending.iter().find(|pending| {
        pending.provider == RoutedProvider::Agy && pending.account_id.as_deref() == Some(id)
    })?;
    match payload_text(payload, "action")? {
        "submit_code" => Some(submit_code(id, payload)),
        "cancel_sign_in" => Some(Ok(ModelAccountChange::CancelSignIn {
            account_id: id.to_string(),
        })),
        _ => None,
    }
}

fn account_change(
    orch: &Orchestrator,
    id: &str,
    payload: Option<&Value>,
) -> Result<ModelAccountChange, String> {
    if let Some(change) = unlisted_sign_in_change(&orch.pending_provider_sign_ins(), id, payload) {
        return change;
    }
    let action = payload_text(payload, "action");
    let account = workspace_account(orch, id)?;
    let account_id = account.id.clone();
    match action {
        Some("sign_in") => subscription_of(&account)
            .map(|provider| ModelAccountChange::ReSignIn { account_id, provider }),
        Some("submit_code") => submit_code(&account_id, payload),
        Some("cancel_sign_in") => Ok(ModelAccountChange::CancelSignIn { account_id }),
        Some("refresh_usage") => Ok(ModelAccountChange::RefreshAccount {
            backend: usage_backend(&account),
            account_id,
        }),
        Some(other) => Err(format!(
            "payload.action '{other}' is not supported on an account; expected sign_in | submit_code | cancel_sign_in | refresh_usage."
        )),
        None => Err(
            "payload.action is required: sign_in | submit_code | cancel_sign_in | refresh_usage."
                .to_string(),
        ),
    }
}

pub(crate) fn models_account_authority(
    orch: &Orchestrator,
    item: &ChangeItem,
) -> Option<Result<AuthorityRequest, String>> {
    match parse_models_account_change(orch, item)? {
        Ok(change) => change.authority().map(Ok),
        Err(error) => Some(Err(error)),
    }
}

pub(crate) async fn authorize_account_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    authority: &AuthorityRequest,
) -> Result<Option<String>, String> {
    let Some(actor) = cairn_core::authorization::resolve_actor(orch, request).await else {
        return Err(format!(
            "Denied: only an authenticated run can be authorized to {}.",
            authority.summary
        ));
    };
    let (decision, event_id) =
        cairn_core::authorization::authorize_recorded(&actor, authority).await?;
    match decision {
        AuthorityDecision::Direct | AuthorityDecision::AllowedByGrant { .. } => Ok(event_id),
        AuthorityDecision::ApprovalRequired(reason) | AuthorityDecision::Forbidden(reason) => Err(
            cairn_core::authorization::refusal_message(authority, reason),
        ),
    }
}

pub(crate) async fn authorize_sign_in(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    authority: &AuthorityRequest,
) -> Result<SignInInitiator, String> {
    let event_id = authorize_account_change(orch, request, authority).await?;
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    let (principal, appearance) = agent.appearance(orch.services.clock.now())?;
    SignInInitiator::attributed(principal, appearance, event_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_new_antigravity_sign_in_takes_its_code_before_the_account_exists() {
        let pending = [PendingSignIn {
            user_code: None,
            sign_in_ref: "ref".into(),
            provider: RoutedProvider::Agy,
            account_id: Some("acc_new".into()),
            started_at: 0,
            open_url: None,
        }];
        let change =
            |id: &str, payload: Value| unlisted_sign_in_change(&pending, id, Some(&payload));
        assert_eq!(
            change("acc_new", json!({"action": "submit_code", "code": "abc"})),
            Some(Ok(ModelAccountChange::SubmitCode {
                account_id: "acc_new".into(),
                code: "abc".into(),
            }))
        );
        assert!(matches!(
            change("acc_new", json!({"action": "submit_code"})),
            Some(Err(_))
        ));
        assert!(change("acc_new", json!({"action": "sign_in"})).is_none());
        assert!(change("acc_other", json!({"action": "cancel_sign_in"})).is_none());
    }
}
