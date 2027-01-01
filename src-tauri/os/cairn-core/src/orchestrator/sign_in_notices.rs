use std::sync::Mutex;

use crate::credentials::sign_in::{utc, SIGN_IN_FINAL_WARNING_SECS, SIGN_IN_WARNING_SECS};
use crate::credentials::{
    AccountHoldKind, CredentialStoreHandle, ProviderAccount, ProviderMetadata, SignInExpiry,
    SignInExpirySource, SignInStage,
};
use crate::notifications::{Hold, HoldSource};

pub(crate) const SOURCE: &str = "sign_in_expiry";

pub struct SignInExpiryNotices {
    store: CredentialStoreHandle,
    announced: Mutex<Vec<String>>,
}

impl SignInExpiryNotices {
    pub fn new(store: CredentialStoreHandle) -> Self {
        Self {
            store,
            announced: Mutex::new(Vec::new()),
        }
    }

    pub fn changed(&self, now: i64) -> bool {
        let current: Vec<String> = self
            .store
            .metadata()
            .ok()
            .flatten()
            .map(|store| notices(&store, now))
            .unwrap_or_default()
            .into_iter()
            .map(|notice| notice.id)
            .collect();
        let Ok(mut announced) = self.announced.lock() else {
            return true;
        };
        if *announced == current {
            return false;
        }
        *announced = current;
        true
    }
}

impl HoldSource for SignInExpiryNotices {
    fn name(&self) -> &'static str {
        SOURCE
    }

    fn holds(&self, _project_id: &str) -> Vec<Hold> {
        self.store
            .metadata()
            .ok()
            .flatten()
            .map(|store| notices(&store, chrono::Utc::now().timestamp()))
            .unwrap_or_default()
    }
}

fn provider_name<S>(account: &ProviderAccount<S>) -> &'static str {
    match account.api_provider {
        crate::credentials::ApiProvider::Anthropic => "Claude",
        crate::credentials::ApiProvider::OpenAI => "ChatGPT",
        crate::credentials::ApiProvider::Agy => "Antigravity",
        _ => "subscription",
    }
}

pub fn time_left(now: i64, at: i64) -> String {
    let left = at - now;
    let days = left / (24 * 60 * 60);
    let hours = left / (60 * 60);
    match (days, hours) {
        (2.., _) => format!("in {days} days"),
        (1, _) => "in 1 day".to_string(),
        (_, 2..) => format!("in {hours} hours"),
        (_, 1) => "in 1 hour".to_string(),
        _ => "in under an hour".to_string(),
    }
}

fn notices(metadata: &ProviderMetadata, now: i64) -> Vec<Hold> {
    metadata
        .accounts
        .iter()
        .filter_map(|account| {
            let expiry = metadata
                .subscriptions
                .get(&account.id)
                .and_then(|subscription| subscription.sign_in_expiry);
            notice(
                account,
                expiry,
                metadata.holds_a_replaced_login(account),
                now,
            )
        })
        .collect()
}

pub fn notice<S>(
    account: &ProviderAccount<S>,
    expiry: Option<SignInExpiry>,
    replaced_login: bool,
    now: i64,
) -> Option<Hold> {
    let who = account.email.as_deref().unwrap_or(&account.label);
    let provider = provider_name(account);
    let source_uri = Some(format!("cairn://models/accounts/{}", account.id));
    let hold = |id: String, reason: String, opened_at: i64| Hold {
        id,
        project_id: None,
        reason,
        expected_release: None,
        override_label: None,
        source_uri: source_uri.clone(),
        opened_at,
        released_at: None,
    };
    if account.signed_in_elsewhere() {
        return Some(hold(
            format!("{}:elsewhere", account.id),
            format!("Sign in as {who} ({provider}) on this machine from Settings → Providers: it is signed in on another machine, and nothing is routed to it here until then."),
            account.created_at,
        ));
    }
    if let Some(refused) = account
        .health
        .as_ref()
        .and_then(|health| health.held.as_ref())
        .filter(|held| !replaced_login && held.kind == AccountHoldKind::SignInExpired)
    {
        return Some(hold(
            format!("{}:refused:{}", account.id, refused.since),
            if account.api_provider == crate::credentials::ApiProvider::Agy {
                format!(
                    "Reconnect {who} ({provider}) from Settings → Providers. {} Nothing is routed to it until then.",
                    refused.detail
                )
            } else {
                format!(
                    "Reconnect {who} ({provider}) from Settings → Providers: the provider will no longer renew its sign-in ({}). Nothing is routed to it until then.",
                    refused.detail
                )
            },
            refused.since,
        ));
    }
    if let Some(advice) = account.reconnect_advice() {
        return Some(hold(
            format!("{}:login-named-keychain", account.id),
            format!("{who} ({provider}): {advice}"),
            account.created_at,
        ));
    }
    let expiry = expiry?;
    let inferred = if expiry.source == SignInExpirySource::Inferred {
        " (inferred: the sign-in declared no deadline, so Cairn assumes 30 days)"
    } else {
        ""
    };
    let deadline = utc(expiry.expires_at);
    let (stage, opened_at, reason) = match expiry.stage(now) {
        SignInStage::Current => return None,
        SignInStage::Expiring => (
            "3d",
            expiry.expires_at - SIGN_IN_WARNING_SECS,
            format!(
                "Reconnect {who} ({provider}) by {deadline}: its sign-in expires {}{inferred}.",
                time_left(now, expiry.expires_at)
            ),
        ),
        SignInStage::ExpiringSoon => (
            "1d",
            expiry.expires_at - SIGN_IN_FINAL_WARNING_SECS,
            format!(
                "Reconnect {who} ({provider}) now: its sign-in expires {}, at {deadline}{inferred}.",
                time_left(now, expiry.expires_at)
            ),
        ),
        SignInStage::Lapsed => (
            "lapsed",
            expiry.expires_at,
            format!(
                "Reconnect {who} ({provider}) from Settings → Providers: its sign-in expired at {deadline}{inferred}. Nothing is routed to it until then."
            ),
        ),
    };
    Some(hold(
        format!("{}:{}:{stage}", account.id, expiry.expires_at),
        reason,
        opened_at,
    ))
}
