use cairn_models_types::subscription::{
    resolve, settle, AccountPlan, PlanResolution, SubscriptionProvider,
};
use serde_json::Value;

use crate::{AccountInfo, ApiProvider, CredentialStore, ProviderAccount, ProviderAuth};

// WHY: claims are read unverified; pass only tokens the provider issued to Cairn
// over TLS, which it verifies on every spend.
pub fn jwt_claims(jwt: &str) -> Option<Value> {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;

    let payload = jwt.split('.').nth(1)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload).ok()?;
    serde_json::from_slice(&bytes).ok()
}

const CHATGPT_PLAN_CLAIM: &str = "/https:~1~1api.openai.com~1auth/chatgpt_plan_type";

fn nonempty(value: Option<&Value>) -> Option<String> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

pub(crate) fn claude_plan_and_tier(oauth: &str) -> (Option<String>, Option<String>) {
    let stored: Value = serde_json::from_str(oauth).unwrap_or_default();
    (
        nonempty(stored.get("subscriptionType")),
        nonempty(stored.get("rateLimitTier")),
    )
}

pub(crate) fn codex_claimed_plan(oauth: &str) -> Option<String> {
    let auth: Value = serde_json::from_str(oauth).ok()?;
    let claims = jwt_claims(&nonempty(auth.pointer("/tokens/id_token"))?)?;
    nonempty(claims.pointer(CHATGPT_PLAN_CLAIM))
}

pub fn subscription_plan(
    account: &ProviderAccount,
) -> Option<(SubscriptionProvider, PlanResolution)> {
    let (plan, tier) = match &account.auth {
        ProviderAuth::ClaudeProfile { oauth: Some(value) } => claude_plan_and_tier(value),
        ProviderAuth::OAuthToken { value } if account.api_provider == ApiProvider::OpenAI => {
            (codex_claimed_plan(value), None)
        }
        _ => (None, None),
    };
    plan_from_metadata(
        account,
        plan.as_deref().or(account.plan.as_deref()),
        tier.as_deref(),
    )
}

pub(crate) fn plan_from_metadata<S>(
    account: &ProviderAccount<S>,
    plan: Option<&str>,
    tier: Option<&str>,
) -> Option<(SubscriptionProvider, PlanResolution)> {
    let (provider, plan, tier) = match (&account.api_provider, &account.auth) {
        (ApiProvider::Anthropic, ProviderAuth::ClaudeProfile { oauth })
            if oauth.is_some() || plan.is_some() =>
        {
            (SubscriptionProvider::Claude, plan, tier)
        }
        (ApiProvider::OpenAI, ProviderAuth::OAuthToken { .. }) => {
            (SubscriptionProvider::Codex, plan, None)
        }
        (ApiProvider::Agy, ProviderAuth::AgyProfile { .. }) => (
            SubscriptionProvider::Agy,
            Some(cairn_models_types::subscription::recognized_agy_plan(
                plan?,
            )?),
            None,
        ),
        (ApiProvider::OpenCode, ProviderAuth::ApiKey { .. }) => {
            (SubscriptionProvider::OpenCodeGo, None, None)
        }
        _ => return None,
    };
    Some((provider, resolve(provider, plan, tier)))
}

impl ProviderAccount {
    pub fn account_plan(&self) -> Option<AccountPlan> {
        let (provider, resolution) = subscription_plan(self)?;
        Some(settle(provider, &resolution, self.plan_choice.as_deref()))
    }

    fn plan_choice_is_current(&self) -> bool {
        self.plan_choice.as_deref().is_none_or(|choice| {
            subscription_plan(self).is_some_and(|(_, resolution)| resolution.admits_choice(choice))
        })
    }
}

impl CredentialStore {
    pub fn set_plan_choice(
        &mut self,
        id: &str,
        choice: Option<String>,
    ) -> Result<AccountInfo, String> {
        let account = self
            .accounts
            .iter_mut()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        validate_plan_choice(id, choice.as_deref(), subscription_plan(account))?;
        account.plan_choice = choice;
        Ok(AccountInfo::from(&*account))
    }

    pub fn clear_stale_plan_choices(&mut self) -> bool {
        let mut cleared = false;
        for account in &mut self.accounts {
            if !account.plan_choice_is_current() {
                account.plan_choice = None;
                cleared = true;
            }
        }
        cleared
    }
}

fn validate_plan_choice(
    id: &str,
    choice: Option<&str>,
    resolution: Option<(SubscriptionProvider, PlanResolution)>,
) -> Result<(), String> {
    if let Some(choice) = choice {
        let Some((_, resolution)) = resolution else {
            return Err(format!("Account {id} is not a subscription"));
        };
        if !resolution.admits_choice(choice) {
            let candidates = match &resolution {
                PlanResolution::Ambiguous { candidates, .. } => candidates.join(", "),
                _ => String::new(),
            };
            return Err(if candidates.is_empty() {
                format!("Account {id}'s plan is not a choice")
            } else {
                format!("`{choice}` is not one of account {id}'s plans: {candidates}")
            });
        }
    }
    Ok(())
}

impl crate::ProviderMetadata {
    pub fn set_plan_choice(
        &mut self,
        id: &str,
        choice: Option<String>,
    ) -> Result<AccountInfo, String> {
        let index = self
            .accounts
            .iter()
            .position(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        let account = &self.accounts[index];
        let tier = self
            .subscriptions
            .get(id)
            .and_then(|sign_in| sign_in.rate_limit_tier.as_deref());
        let resolution = plan_from_metadata(account, account.plan.as_deref(), tier);
        validate_plan_choice(id, choice.as_deref(), resolution)?;
        self.accounts[index].plan_choice = choice;
        Ok(self.account_info(&self.accounts[index]))
    }

    pub fn clear_stale_plan_choices(&mut self) -> bool {
        let mut cleared = false;
        for account in &mut self.store.accounts {
            let Some(choice) = account.plan_choice.as_deref() else {
                continue;
            };
            let tier = self
                .subscriptions
                .get(&account.id)
                .and_then(|sign_in| sign_in.rate_limit_tier.as_deref());
            let resolution = plan_from_metadata(account, account.plan.as_deref(), tier);
            if validate_plan_choice(&account.id, Some(choice), resolution).is_err() {
                account.plan_choice = None;
                cleared = true;
            }
        }
        cleared
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AccountSource;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;

    fn account(api_provider: ApiProvider, auth: ProviderAuth) -> ProviderAccount {
        ProviderAccount {
            id: "acc_1".to_string(),
            label: "one".to_string(),
            api_provider,
            source: AccountSource::Configured,
            auth,
            project_id: None,
            sort_order: 0,
            created_at: 0,
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        }
    }

    fn claude(oauth: Option<&str>) -> ProviderAccount {
        account(
            ApiProvider::Anthropic,
            ProviderAuth::ClaudeProfile {
                oauth: oauth.map(str::to_string),
            },
        )
    }

    fn codex(plan_type: &str) -> ProviderAccount {
        let claims =
            format!(r#"{{"https://api.openai.com/auth":{{"chatgpt_plan_type":"{plan_type}"}}}}"#);
        let id_token = format!("h.{}.s", URL_SAFE_NO_PAD.encode(claims));
        let auth = serde_json::json!({"tokens": {"id_token": id_token, "access_token": "a"}});
        account(
            ApiProvider::OpenAI,
            ProviderAuth::OAuthToken {
                value: auth.to_string(),
            },
        )
    }

    fn store(accounts: Vec<ProviderAccount>) -> CredentialStore {
        CredentialStore {
            user_id: "user".to_string(),
            accounts,
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::new(),
        }
    }

    #[test]
    fn a_stored_claude_credential_names_its_plan() {
        let max = claude(Some(
            r#"{"accessToken":"at","subscriptionType":"max","rateLimitTier":"default_claude_max_20x"}"#,
        ));
        let plan = max.account_plan().expect("a subscription");
        assert_eq!(
            (plan.label.as_str(), plan.monthly_usd),
            ("Max 20x", Some(200.0))
        );

        let mut recorded = claude(Some(r#"{"accessToken":"at"}"#));
        recorded.plan = Some("pro".to_string());
        assert_eq!(recorded.account_plan().unwrap().monthly_usd, Some(20.0));

        assert_eq!(claude(None).account_plan(), None);
    }

    #[test]
    fn metered_and_local_accounts_have_no_plan() {
        for (provider, auth) in [
            (
                ApiProvider::Anthropic,
                ProviderAuth::ApiKey { value: "k".into() },
            ),
            (
                ApiProvider::OpenAI,
                ProviderAuth::ApiKey { value: "k".into() },
            ),
        ] {
            assert_eq!(account(provider, auth).account_plan(), None);
        }
        let go = account(
            ApiProvider::OpenCode,
            ProviderAuth::ApiKey { value: "k".into() },
        );
        assert_eq!(go.account_plan().unwrap().label, "Go");
    }

    #[test]
    fn a_plan_choice_must_be_a_candidate_and_is_dropped_when_the_plan_changes() {
        let mut store = store(vec![codex("pro")]);
        let refused = store.set_plan_choice("acc_1", Some("plus".to_string()));
        refused.unwrap_err();

        let info = store
            .set_plan_choice("acc_1", Some("pro_500".to_string()))
            .unwrap();
        let shown = serde_json::to_value(&info).unwrap();
        assert_eq!(shown["subscription"]["monthlyUsd"], 500.0);
        assert!(!store.clear_stale_plan_choices());

        let mut moved = codex("plus");
        moved.plan_choice = Some("pro_500".to_string());
        store.accounts[0] = moved;
        assert_eq!(
            store.accounts[0].account_plan().unwrap().monthly_usd,
            Some(20.0)
        );
        assert!(store.clear_stale_plan_choices());
        assert_eq!(store.accounts[0].plan_choice, None);

        store.accounts[0] = codex("pro");
        store.accounts[0].plan_choice = Some("pro_200".to_string());
        store.set_plan_choice("acc_1", None).unwrap();
        assert_eq!(store.accounts[0].plan_choice, None);

        store.accounts[0] = account(
            ApiProvider::OpenRouter,
            ProviderAuth::ApiKey { value: "k".into() },
        );
        store
            .set_plan_choice("acc_1", Some("go".to_string()))
            .unwrap_err();
    }
}
