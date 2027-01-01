use std::sync::{Arc, Mutex};

use cairn_analytics::subscriptions::{reconcile_periods, HeldSubscription};
use cairn_models::accounts::{ApiProvider, ProviderAuth, ProviderMetadata};
use cairn_models::types::subscription::{resolve, settle, SubscriptionProvider};

use super::Orchestrator;

pub(crate) type ReconciledSubscriptions = Arc<Mutex<Option<Vec<HeldSubscription>>>>;

pub(crate) fn held_subscriptions(store: &ProviderMetadata) -> Vec<HeldSubscription> {
    store
        .accounts
        .iter()
        .filter_map(|account| {
            let plan = store.account_info(account).subscription().cloned()?;
            Some(HeldSubscription {
                account_id: account.id.clone(),
                account_label: account
                    .email
                    .clone()
                    .unwrap_or_else(|| account.label.clone()),
                provider: plan.provider,
                plan_key: plan.key,
                plan_label: plan.label,
                created_at: account.created_at,
            })
        })
        .collect()
}

impl Orchestrator {
    pub(crate) fn observe_agy_subscription_tier(
        &self,
        account_id: Option<&str>,
        tier: Option<(&str, &str)>,
    ) {
        let (Some(account_id), Some((_, name))) = (account_id, tier) else {
            return;
        };
        let Some(plan) = cairn_models::types::subscription::recognized_agy_plan(name) else {
            return;
        };
        match self.edit_provider_metadata(|metadata| {
            let Some(account) = metadata.accounts.iter_mut().find(|account| {
                account.id == account_id
                    && account.api_provider == ApiProvider::Agy
                    && matches!(account.auth, ProviderAuth::AgyProfile { .. })
            }) else {
                return Ok((false, false));
            };
            if account.plan.as_deref() == Some(plan) {
                return Ok((false, false));
            }
            account.plan = Some(plan.into());
            metadata.clear_stale_plan_choices();
            Ok((true, true))
        }) {
            Ok(true) => {}
            Ok(false) => return,
            Err(error) => {
                log::warn!("Could not persist Antigravity tier: {error}");
                return;
            }
        }
        self.reconcile_subscription_periods();
        self.emit_config_changed();
    }

    pub(crate) fn reconcile_subscription_periods(&self) {
        let Ok(mut reconciled) = self.reconciled_subscriptions.lock() else {
            return;
        };
        let now = chrono::Utc::now().timestamp();
        let mut held = match self.edit_provider_metadata(|metadata| {
            let changed = metadata.clear_stale_plan_choices();
            Ok((held_subscriptions(metadata), changed))
        }) {
            Ok(held) => held,
            Err(error) => {
                log::warn!(
                    "Provider subscriptions are unavailable for billing reconciliation: {error}"
                );
                return;
            }
        };
        let dedicated_billing = held.iter().any(|account| account.provider == "agy");
        let billing = match crate::config::settings::migrate_legacy_agy_billing(
            &self.config_dir,
            dedicated_billing,
        ) {
            Ok(billing) => billing,
            Err(error) => {
                log::warn!("Could not migrate legacy Antigravity billing: {error}");
                return;
            }
        };
        if let Some(billing) = billing {
            if let Some(tier) = billing.tier {
                let provider = SubscriptionProvider::Agy;
                let plan = settle(
                    provider,
                    &resolve(provider, Some(&tier.name), Some(&tier.id)),
                    billing.plan_choice.as_deref(),
                );
                held.push(HeldSubscription {
                    account_id: "agy".into(),
                    account_label: "Antigravity".into(),
                    provider: plan.provider,
                    plan_key: plan.key,
                    plan_label: plan.label,
                    created_at: tier.observed_at,
                });
            }
        }
        if reconciled.as_ref() == Some(&held) {
            return;
        }
        let db = self.db.local.clone();
        let mut pending = held.clone();
        for account in pending
            .iter_mut()
            .filter(|account| account.provider == "agy")
        {
            account.created_at = now;
        }
        let written = cairn_core_base::storage::run_db_blocking(move || async move {
            reconcile_periods(&db, &pending, now)
                .await
                .map_err(|error| format!("could not record subscription periods: {error}"))
        });
        match written {
            Ok(changed) => {
                *reconciled = Some(held);
                if changed {
                    let _ = self.services.emitter.emit(
                        "db-change",
                        serde_json::json!({"table": "subscription_periods", "action": "update"}),
                    );
                }
            }
            Err(error) => log::warn!("{error}"),
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use super::Orchestrator;

    pub fn observe_agy_subscription_tier(
        orch: &Orchestrator,
        account_id: Option<&str>,
        tier: Option<(&str, &str)>,
    ) {
        orch.observe_agy_subscription_tier(account_id, tier);
    }

    pub fn reconcile_subscription_periods(orch: &Orchestrator) {
        orch.reconcile_subscription_periods();
    }

    pub fn forget_reconciled_subscriptions(orch: &Orchestrator) {
        *orch.reconciled_subscriptions.lock().unwrap() = None;
    }
}
