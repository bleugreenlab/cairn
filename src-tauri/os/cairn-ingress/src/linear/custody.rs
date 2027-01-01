use cairn_secret_store::{Family, Locator, Presence, Scope, SlotKind, SlotValue, SlotWrite, Via};
use zeroize::Zeroizing;

use super::api::LinearUrls;
use super::store;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::broker::{store as slots, CredentialSource};
use cairn_core::security::mcp_oauth::{
    refresh_access_token, revoke_token, RevokeError, TokenKind, TokenRequestError, TokenSet,
};

pub const CLIENT_SECRET: &str = "client_secret";
pub const WEBHOOK_SECRET: &str = "webhook_secret";
const TOKENS: &str = "tokens";
const FIELDS: [&str; 3] = [CLIENT_SECRET, WEBHOOK_SECRET, TOKENS];

const OWNER: &str = "linear";
const ACCESS_TOKEN: &str = "access_token";
const REFRESH_TOKEN: &str = "refresh_token";
const PURPOSE: &str = "linear";
const REFRESH_MARGIN_SECS: i64 = 300;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenError {
    NeedsSignIn(String),
    Unavailable(String),
    Replaced,
    SignedInAgain,
}

impl std::fmt::Display for TokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NeedsSignIn(detail) | Self::Unavailable(detail) => f.write_str(detail),
            Self::Replaced => {
                f.write_str("the project is connected to another Linear app or workspace")
            }
            Self::SignedInAgain => f.write_str("Linear was signed in to again"),
        }
    }
}

fn locator(project_id: &str, field: &str) -> Result<Locator, String> {
    Scope::project(project_id)
        .and_then(|scope| Locator::new(Family::Linear, scope, OWNER, field))
        .map_err(|error| error.to_string())
}

fn source(project_id: &str, slot: &str, field: &str) -> CredentialSource {
    CredentialSource::SecretSlot {
        scope: format!("project:{project_id}"),
        name: format!("{OWNER}/{slot}"),
        field: field.to_string(),
    }
}

fn put(
    project_id: &str,
    slot: &str,
    label: &str,
    via: Via,
    value: SlotValue,
) -> Result<(), String> {
    let write = SlotWrite {
        locator: locator(project_id, slot)?,
        kind: SlotKind::Secret,
        label: label.to_string(),
        provenance: slots::from_this_machine(via)?,
        audience: None,
        value,
    };
    slots::put_fields(&|field| source(project_id, slot, field), write, &[])
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn read(project_id: &str, slot: &str, field: &str) -> Result<Option<Zeroizing<String>>, String> {
    slots::resolve_at(
        &locator(project_id, slot)?,
        &source(project_id, slot, field),
        field,
        PURPOSE,
    )
    .map(|value| value.map(|value| Zeroizing::new(value.expose().to_string())))
    .map_err(|error| error.to_string())
}

pub fn store_client_secret(project_id: &str, value: &str) -> Result<(), String> {
    put(
        project_id,
        CLIENT_SECRET,
        "Linear app client secret",
        Via::Settings,
        SlotValue::single(CLIENT_SECRET, Zeroizing::new(value.to_string())),
    )
}

pub fn store_webhook_secret(project_id: &str, value: &str) -> Result<(), String> {
    put(
        project_id,
        WEBHOOK_SECRET,
        "Linear webhook signing secret",
        Via::Settings,
        SlotValue::single(WEBHOOK_SECRET, Zeroizing::new(value.to_string())),
    )
}

pub fn client_secret(project_id: &str) -> Result<Option<Zeroizing<String>>, String> {
    read(project_id, CLIENT_SECRET, CLIENT_SECRET)
}

pub fn webhook_secret(project_id: &str) -> Result<Option<Zeroizing<String>>, String> {
    read(project_id, WEBHOOK_SECRET, WEBHOOK_SECRET)
}

pub fn held(project_id: &str, slot: &str) -> Result<bool, String> {
    slots::presence(&locator(project_id, slot)?)
        .map(|presence| presence == Presence::Present)
        .map_err(|error| error.to_string())
}

pub fn store_tokens(project_id: &str, tokens: &TokenSet, via: Via) -> Result<(), String> {
    let mut value = SlotValue::single(ACCESS_TOKEN, Zeroizing::new(tokens.access_token.clone()));
    if let Some(refresh) = &tokens.refresh_token {
        value = value.with(REFRESH_TOKEN, Zeroizing::new(refresh.clone()));
    }
    put(project_id, TOKENS, "Linear sign-in", via, value)
}

pub fn forget_tokens(project_id: &str) -> Result<(), String> {
    slots::delete(&locator(project_id, TOKENS)?, &[])
        .map(|_| ())
        .map_err(|error| error.to_string())
}

pub fn forget_all(project_id: &str) -> Result<(), String> {
    let mut failed = Vec::new();
    for field in FIELDS {
        let deleted = locator(project_id, field)
            .and_then(|locator| slots::delete(&locator, &[]).map_err(|error| error.to_string()));
        if let Err(error) = deleted {
            failed.push(format!("{field}: {error}"));
        }
    }
    if failed.is_empty() {
        Ok(())
    } else {
        Err(failed.join("; "))
    }
}

pub async fn access_token(
    orch: &Orchestrator,
    urls: &LinearUrls,
    project_id: &str,
    sign_in: &store::SignIn,
    rejected: Option<&str>,
) -> Result<Zeroizing<String>, TokenError> {
    let lock = orch.linear.refresh_lock(project_id);
    let _guard = lock.lock().await;
    let db = &orch.db.local;
    let connection = store::connection(db, project_id)
        .await
        .map_err(TokenError::Unavailable)?
        .ok_or_else(|| TokenError::NeedsSignIn("Linear is not connected".into()))?;
    if !connection.is_installation(&sign_in.installation) {
        return Err(TokenError::Replaced);
    }
    if connection.connected_at != sign_in.connected_at {
        return Err(TokenError::SignedInAgain);
    }
    if connection.status != store::CONNECTED {
        return Err(TokenError::NeedsSignIn("Linear needs a new sign-in".into()));
    }
    let current = read(project_id, TOKENS, ACCESS_TOKEN).map_err(TokenError::Unavailable)?;
    let fresh = connection
        .token_expires_at
        .is_none_or(|expires_at| expires_at - REFRESH_MARGIN_SECS > store::now());
    if let Some(token) = current {
        if fresh && rejected != Some(token.as_str()) {
            return Ok(token);
        }
    }
    refresh(orch, urls, &connection).await
}

async fn refresh(
    orch: &Orchestrator,
    urls: &LinearUrls,
    connection: &store::Connection,
) -> Result<Zeroizing<String>, TokenError> {
    let project_id = connection.project_id.as_str();
    let refresh_token = read(project_id, TOKENS, REFRESH_TOKEN).map_err(TokenError::Unavailable)?;
    let secret = client_secret(project_id).map_err(TokenError::Unavailable)?;
    let (Some(refresh_token), Some(client_id)) = (refresh_token, connection.client_id.as_deref())
    else {
        return needs_sign_in(orch, project_id, "Linear's sign-in cannot be renewed").await;
    };
    let renewed = refresh_access_token(
        &urls.token,
        client_id,
        secret.as_ref().map(|secret| secret.as_str()),
        &refresh_token,
        "",
        None,
    )
    .await;
    match renewed {
        Ok(tokens) => {
            store_tokens(project_id, &tokens, Via::Refresh).map_err(TokenError::Unavailable)?;
            store::set_token_expiry(&orch.db.local, project_id, tokens.expires_at)
                .await
                .map_err(TokenError::Unavailable)?;
            Ok(Zeroizing::new(tokens.access_token))
        }
        Err(TokenRequestError::Refused(_)) => {
            needs_sign_in(orch, project_id, "Linear refused to renew the sign-in").await
        }
        Err(TokenRequestError::Failed(error) | TokenRequestError::NotSent(error)) => {
            Err(TokenError::Unavailable(error))
        }
    }
}

// WHY: a refusal can arrive after a new sign-in replaced the token it was about. Ok means the
// token was replaced and the request is worth sending again.
pub async fn scope_refused(
    orch: &Orchestrator,
    project_id: &str,
    installation: &store::InstallationKey,
    token: &str,
    reason: &str,
) -> Result<(), TokenError> {
    let lock = orch.linear.refresh_lock(project_id);
    let _guard = lock.lock().await;
    let connection = store::connection(&orch.db.local, project_id)
        .await
        .map_err(TokenError::Unavailable)?
        .filter(|connection| connection.is_installation(installation))
        .ok_or(TokenError::Replaced)?;
    if connection.status != store::CONNECTED {
        return Err(TokenError::NeedsSignIn("Linear needs a new sign-in".into()));
    }
    let current = read(project_id, TOKENS, ACCESS_TOKEN).map_err(TokenError::Unavailable)?;
    if current.is_some_and(|current| current.as_str() != token) {
        return Ok(());
    }
    needs_sign_in(orch, project_id, reason).await
}

async fn needs_sign_in<T>(
    orch: &Orchestrator,
    project_id: &str,
    reason: &str,
) -> Result<T, TokenError> {
    store::set_status(
        &orch.db.local,
        project_id,
        store::NEEDS_SIGN_IN,
        Some(reason),
    )
    .await
    .map_err(TokenError::Unavailable)?;
    Err(TokenError::NeedsSignIn(reason.to_string()))
}

pub async fn revoke_at_linear(
    urls: &LinearUrls,
    project_id: &str,
    client_id: &str,
) -> Result<(), String> {
    let secret = client_secret(project_id)?;
    let (token, kind) = match read(project_id, TOKENS, REFRESH_TOKEN)? {
        Some(token) => (token, TokenKind::Refresh),
        None => match read(project_id, TOKENS, ACCESS_TOKEN)? {
            Some(token) => (token, TokenKind::Access),
            None => return Ok(()),
        },
    };
    match revoke_token(
        &urls.revoke,
        client_id,
        secret.as_ref().map(|secret| secret.as_str()),
        &token,
        kind,
    )
    .await
    {
        Ok(()) => Ok(()),
        Err(RevokeError::UnsupportedTokenType) => {
            Err("Linear does not revoke this kind of token".into())
        }
        Err(RevokeError::Failed(error)) => Err(error),
    }
}
