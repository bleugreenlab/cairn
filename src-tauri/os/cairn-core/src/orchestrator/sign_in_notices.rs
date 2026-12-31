use std::sync::Mutex;

use crate::credentials::sign_in::{utc, SIGN_IN_FINAL_WARNING_SECS, SIGN_IN_WARNING_SECS};
use crate::credentials::{
    AccountHoldKind, CredentialStoreHandle, ProviderAccount, ProviderMetadata, SignInExpiry,
    SignInExpirySource, SignInStage,
};
use crate::notifications::{Hold, HoldSource};

pub(crate) const SOURCE: &str = "sign_in_expiry";

pub(crate) struct SignInExpiryNotices {
    store: CredentialStoreHandle,
    announced: Mutex<Vec<String>>,
}

impl SignInExpiryNotices {
    pub(crate) fn new(store: CredentialStoreHandle) -> Self {
        Self {
            store,
            announced: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn changed(&self, now: i64) -> bool {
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

fn notice<S>(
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::credentials::sign_in::CLAUDE_REFRESH_EXPIRES_AT_FIELD;
    use crate::credentials::{
        AccountHold, AccountSource, ApiProvider, CredentialStore, ProviderAuth,
        SubscriptionMetadata,
    };

    fn notice(account: &ProviderAccount, now: i64) -> Option<Hold> {
        super::notice(account, account.sign_in_expiry(), false, now)
    }

    const DAY: i64 = 24 * 60 * 60;

    fn account(expires_at: Option<i64>) -> ProviderAccount {
        let mut oauth = serde_json::json!({"accessToken": "at", "refreshToken": "rt"});
        if let Some(at) = expires_at {
            oauth[CLAUDE_REFRESH_EXPIRES_AT_FIELD] = serde_json::json!(at * 1000);
        }
        ProviderAccount {
            id: "acc_d2db".into(),
            label: "Claude".into(),
            api_provider: ApiProvider::Anthropic,
            source: AccountSource::Configured,
            auth: ProviderAuth::ClaudeProfile {
                oauth: Some(oauth.to_string()),
            },
            project_id: None,
            sort_order: 0,
            created_at: 0,
            last_used_at: None,
            email: Some("bleugreenagain@gmail.com".into()),
            plan: None,
            plan_choice: None,
            health: None,
        }
    }

    #[test]
    fn the_operator_hears_at_three_days_again_inside_the_last_day_and_at_the_lapse() {
        let deadline = 100 * DAY;
        let account = account(Some(deadline));
        assert!(notice(&account, deadline - 4 * DAY).is_none());

        let first = notice(&account, deadline - 2 * DAY).unwrap();
        assert_eq!(first.opened_at, deadline - 3 * DAY);
        assert!(
            first
                .reason
                .contains("Reconnect bleugreenagain@gmail.com (Claude) by"),
            "{}",
            first.reason
        );
        assert!(first.reason.contains("in 2 days"), "{}", first.reason);
        assert!(first.project_id.is_none(), "workspace-wide");
        assert_eq!(first.override_label, None, "a reconnect, not a button");

        let second = notice(&account, deadline - 5 * 60 * 60).unwrap();
        assert_ne!(
            second.id, first.id,
            "a dismissed first notice does not silence the second"
        );
        assert!(second.reason.contains("in 5 hours"), "{}", second.reason);

        let lapsed = notice(&account, deadline).unwrap();
        assert_ne!(lapsed.id, second.id);
        assert!(lapsed.reason.contains("expired at"), "{}", lapsed.reason);
        assert!(
            lapsed.reason.contains("Nothing is routed to it"),
            "{}",
            lapsed.reason
        );
    }

    #[test]
    fn a_refused_sign_in_is_announced_whatever_its_deadline_says() {
        let mut refused = account(Some(1_000 * DAY));
        refused.health = Some(crate::credentials::ProviderAccountHealth {
            held: Some(AccountHold {
                since: 50,
                kind: AccountHoldKind::SignInExpired,
                detail: "Refresh token expired".into(),
            }),
            ..Default::default()
        });
        let refusal = notice(&refused, 60).unwrap();
        assert!(
            refusal.reason.contains("Refresh token expired"),
            "{}",
            refusal.reason
        );
        assert_eq!(refusal.opened_at, 50);
        assert!(notice(&account(None), 60).is_none());
    }

    #[test]
    fn a_change_is_reported_once() {
        let root = tempfile::tempdir().unwrap();
        let account = account(Some(10 * DAY));
        let expiry = account.sign_in_expiry().unwrap();
        let account = account
            .try_map_secrets(|_, _| {
                cairn_secret_store::SecretRef::parse(
                    "secret-store/sl_0123456789abcdef0123456789abcdef",
                )
            })
            .unwrap();
        let mut metadata = ProviderMetadata::from(CredentialStore {
            user_id: "u".into(),
            accounts: vec![account],
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: root.path().to_path_buf(),
        });
        metadata.subscriptions.insert(
            "acc_d2db".into(),
            SubscriptionMetadata {
                sign_in_expiry: Some(expiry),
                ..Default::default()
            },
        );
        let store = CredentialStoreHandle::new(root.path().to_path_buf(), None);
        store
            .update_metadata(|| Ok(metadata), |_| Ok(((), true)))
            .unwrap();
        let notices = SignInExpiryNotices::new(store);
        assert!(!notices.changed(DAY), "nothing to announce yet");
        assert!(notices.changed(8 * DAY), "entered the window");
        assert!(!notices.changed(8 * DAY + 60));
        assert!(notices.changed(9 * DAY + 60), "inside the last day");
    }
}
