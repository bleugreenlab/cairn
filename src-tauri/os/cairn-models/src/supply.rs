//! Supply: among the candidates a requirement has already placed in one band,
//! which runs cheapest right now, on which account, and why in one line.
//!
//! Supply never moves work across bands; it only orders what the band holds.
//! The cost of one candidate is its cheapest account's [`Cost`] (see
//! `cairn_models_types::supply` for the classes and the formula). Accounts a
//! provider routes by usage (Claude and Codex subscription logins) are read
//! from the credential store through the same ranked list
//! [`CredentialStore::select_routed_account`] takes its first entry from, so
//! the account a provenance line names is the account the session runs on.

use std::cmp::Ordering;
use std::fmt;

use cairn_credentials::{CredentialStore, RoutedAvailability, RoutedProvider};
use cairn_models_types::supply::{account_cost, metered_cost, Cost};
use cairn_models_types::usage::ProviderUsageWindow;
use serde::{Deserialize, Serialize};

use crate::interface::CatalogProvider;

/// The account a candidate would run on, when its provider routes accounts.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SupplyAccount {
    pub id: String,
    /// The account as agents read it
    /// ([`cairn_models_types::usage::agent_account_name`]): this rides the
    /// provenance line and the stored selection, both agent-facing.
    pub label: String,
}

/// What one candidate costs now, and on which account.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Supply {
    pub cost: Cost,
    pub account: Option<SupplyAccount>,
}

/// Usage windows a provider reported outside the credential store (OpenCode
/// Go's rolling windows), with their capture time.
pub type ProviderWindows<'a> = &'a dyn Fn(&str) -> Option<(Vec<ProviderUsageWindow>, i64)>;

/// Everything supply reads besides the catalog.
pub struct SupplyInputs<'a> {
    pub store: Option<&'a CredentialStore>,
    pub project_id: Option<&'a str>,
    /// Recent `(account id, assigned at)` pairs, which spread equal accounts.
    pub assignments: &'a [(String, i64)],
    pub provider_windows: ProviderWindows<'a>,
    pub now: i64,
}

/// Why no account of a provider can serve a model now.
#[derive(Debug, Clone, PartialEq)]
pub struct Shortfall {
    /// The sentence a refusal or a hold shows.
    pub reason: String,
    /// Whether the model is only out of supply (a usage window, a provider
    /// block, depleted credits), which waiting or a change to the accounts
    /// cures. `false` is configuration: every account is signed out, scoped
    /// elsewhere, or cannot serve this backend.
    pub supply: bool,
    /// The soonest instant an account declares it can serve again.
    pub resets_at: Option<i64>,
    /// The account `resets_at` belongs to, when one does.
    pub reset_account: Option<String>,
}

impl fmt::Display for Shortfall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

/// A launch refused only because nothing can serve it now. One type for the
/// fact wherever it is met: model selection, session routing, or a provider
/// reporting the model at capacity mid-session. It never carries a reset
/// nobody declared.
#[derive(Debug, Clone, PartialEq)]
pub struct CapacityRefusal {
    /// What waits for supply: a `provider/model`, or an allotment as
    /// `[sm, md, lg]`.
    pub subject: String,
    /// The refusal's text, which a held node shows and its run records.
    pub reason: String,
    /// The soonest declared reset among the accounts that could serve it.
    pub retry_at: Option<i64>,
    /// The account whose reset `retry_at` is.
    pub retry_account: Option<String>,
}

impl fmt::Display for CapacityRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl CapacityRefusal {
    /// The refusal of `subject` for want of `shortfall`.
    pub fn of(
        subject: impl Into<String>,
        reason: impl Into<String>,
        shortfall: &Shortfall,
    ) -> Self {
        Self {
            subject: subject.into(),
            reason: reason.into(),
            retry_at: shortfall.resets_at,
            retry_account: shortfall.reset_account.clone(),
        }
    }
}

/// What running `model` on `provider` costs now, on its cheapest account, or
/// why no account of it can serve the model.
pub fn supply_for(
    provider: &CatalogProvider,
    model: &str,
    inputs: &SupplyInputs<'_>,
) -> Result<Supply, Shortfall> {
    let key = provider.descriptor.key.as_ref();
    let name = provider.descriptor.display_name.as_ref();
    if let (Some(routed), Some(store)) = (RoutedProvider::for_backend(key), inputs.store) {
        // Claude and Codex sessions run only on an account Cairn holds, never
        // the CLI's own login, so with neither a subscription account nor an
        // API key in scope the provider is added but cannot run.
        if !store.routes_any(routed, inputs.project_id)
            && store
                .routed_api_key_fallback(routed, inputs.project_id)
                .is_none()
        {
            return Err(Shortfall {
                reason: format!("no {name} account is signed in"),
                supply: false,
                resets_at: None,
                reset_account: None,
            });
        }
        if store.routes_any(routed, inputs.project_id) {
            let ranked = store.routed_account_costs(
                routed,
                inputs.project_id,
                None,
                Some(model),
                inputs.assignments,
                inputs.now,
            );
            // Routing's own fallback: with no subscription account able to
            // serve, a configured API key serves, billed per token, unless the
            // project names its own account. Routing picks the key itself, so
            // the supply names no account.
            if ranked.is_empty()
                && store
                    .routed_project_override(routed, inputs.project_id)
                    .is_none()
                && store
                    .routed_api_key_fallback(routed, inputs.project_id)
                    .is_some()
            {
                return Ok(Supply {
                    cost: metered_cost(provider.pricing(model)),
                    account: None,
                });
            }
            let first = ranked.into_iter().next().ok_or_else(|| {
                // Each account's own reason, so a hold says what releases it
                // (accepting new terms, signing back in) rather than only
                // that nothing is free.
                let diagnostics = store.routed_account_diagnostics(
                    routed,
                    inputs.project_id,
                    None,
                    None,
                    Some(model),
                    inputs.now,
                );
                // An in-scope account routing set aside for no stated cause
                // is one this reading cannot explain, and waiting on it is
                // harmless; only configuration everywhere refuses outright.
                let supply = diagnostics.iter().any(|account| {
                    account
                        .cause
                        .is_none_or(cairn_credentials::RejectionCause::is_supply)
                });
                let reasons: Vec<String> = diagnostics
                    .into_iter()
                    .filter_map(|account| {
                        account
                            .rejection
                            .map(|why| format!("{}: {why}", account.account_id))
                    })
                    .collect();
                let mut refusal =
                    format!("every {name} account is blocked or out of usage for {model}");
                if !reasons.is_empty() {
                    refusal.push_str(&format!(" ({})", reasons.join("; ")));
                }
                let (resets_at, reset_account) = match store.routed_availability(
                    routed,
                    inputs.project_id,
                    None,
                    Some(model),
                    inputs.now,
                ) {
                    RoutedAvailability::At(at, account) => (Some(at), Some(account)),
                    _ => (None, None),
                };
                Shortfall {
                    reason: refusal,
                    supply,
                    resets_at,
                    reset_account,
                }
            })?;
            return Ok(Supply {
                cost: first.cost,
                account: Some(SupplyAccount {
                    id: first.account.id.clone(),
                    label: cairn_models_types::usage::agent_account_name(
                        &first.account.id,
                        &first.account.label,
                    )
                    .to_string(),
                }),
            });
        }
    }
    if let Some((windows, captured_at)) = (inputs.provider_windows)(key) {
        let cost = account_cost(Some((&windows, captured_at)), Some(model), inputs.now)
            .ok_or_else(|| Shortfall {
                reason: format!("{name} is out of usage for {model}"),
                supply: true,
                // Every empty window must reset before the provider serves.
                resets_at: windows
                    .iter()
                    .filter(|window| window.is_live_at(captured_at, inputs.now))
                    .filter(|window| window.matches_model(Some(model)))
                    .filter(|window| window.remaining_percent <= 0.0)
                    .map(|window| window.resets_at)
                    .try_fold(None::<i64>, |latest, at| {
                        at.map(|at| Some(latest.map_or(at, |latest| latest.max(at))))
                    })
                    .flatten(),
                reset_account: None,
            })?;
        return Ok(Supply {
            cost,
            account: None,
        });
    }
    // A CLI-owned subscription provider (such as Antigravity, api_provider: None)
    // is a subscription rather than a per-token metered API. Before its first
    // `agy usage` probe completes, compete as an unmeasured subscription
    // allowance instead of falling to the bottom as "metered, unpriced".
    if provider.descriptor.api_provider.is_none()
        && provider.descriptor.category
            == cairn_models_types::catalog::ProviderCategory::Subscription
        && provider.pricing(model).is_none()
    {
        return Ok(Supply {
            cost: Cost::HeadroomUnknown {
                measured_before: false,
            },
            account: None,
        });
    }
    Ok(Supply {
        cost: metered_cost(provider.pricing(model)),
        account: None,
    })
}

/// One candidate as supply orders it.
#[derive(Debug, Clone, PartialEq)]
pub struct SupplyKey<'a> {
    pub supply: &'a Supply,
    /// Position of the candidate's provider in the workspace's order.
    pub provider_order: usize,
    pub model: &'a str,
}

/// The supply order inside one band, whose members are equally capable by
/// the operator's word: cost, then the workspace's provider order, then the
/// model id, which is stable where display names are not. `Less` runs first.
pub fn compare(left: &SupplyKey<'_>, right: &SupplyKey<'_>) -> Ordering {
    left.supply
        .cost
        .compare(&right.supply.cost)
        .then_with(|| left.provider_order.cmp(&right.provider_order))
        .then_with(|| left.model.cmp(right.model))
}

/// The supply clause of a provenance line: who pays, and what it costs now.
/// `astra (OpenAI): Week 64% left, resets in 14h, ~61% would expire unused`.
pub fn describe(provider_name: &str, supply: &Supply) -> String {
    match &supply.account {
        Some(account) => format!(
            "{} ({provider_name}): {}",
            account.label,
            supply.cost.describe()
        ),
        None => format!("{provider_name}: {}", supply.cost.describe()),
    }
}

/// One selection's provenance, on one line: what was asked for, what was
/// chosen at what effort, why it was the cheapest, and every note (band
/// relaxations, constraints) after it.
pub fn provenance_line(
    asked: &str,
    chosen: &str,
    effort: Option<&str>,
    clause: &str,
    notes: &[String],
) -> String {
    let mut line = pick_line(asked, chosen, effort);
    line.push_str(&format!(": {clause}"));
    for note in notes {
        line.push_str(&format!("; {note}"));
    }
    line
}

/// What was asked for and what was chosen at what effort, without the supply
/// clause: `lg = top of [sm, md, lg] → claude/opus @ medium`.
pub fn pick_line(asked: &str, chosen: &str, effort: Option<&str>) -> String {
    match effort {
        Some(effort) => format!("{asked} → {chosen} @ {effort}"),
        None => format!("{asked} → {chosen}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_models_types::supply::WindowReading;

    fn subscription(label: &str, cost: Cost) -> Supply {
        Supply {
            cost,
            account: Some(SupplyAccount {
                id: label.into(),
                label: label.into(),
            }),
        }
    }

    fn week(remaining: f64, hours: f64, expiring: Option<f64>) -> Cost {
        let window = WindowReading {
            name: "Week".into(),
            remaining_percent: remaining,
            hours_to_reset: Some(hours),
            projected_unused_percent: expiring,
        };
        match expiring {
            Some(percent) => Cost::Expiring { percent, window },
            None => Cost::Headroom {
                percent: remaining,
                window,
            },
        }
    }

    #[test]
    fn cost_decides_before_provider_order_and_provider_order_before_model() {
        let expiring = subscription("a", week(64.0, 14.0, Some(31.0)));
        let headroom = subscription("b", week(90.0, 100.0, None));
        let key = |supply, provider_order, model| SupplyKey {
            supply,
            provider_order,
            model,
        };
        // Expiring allotment beats headroom, whatever the provider order.
        assert_eq!(
            compare(&key(&expiring, 1, "glm"), &key(&headroom, 0, "sonnet")),
            Ordering::Less
        );
        // Equal cost: provider order, then the model id.
        let same = subscription("c", week(90.0, 100.0, None));
        assert_eq!(
            compare(&key(&headroom, 0, "z"), &key(&same, 1, "a")),
            Ordering::Less
        );
        assert_eq!(
            compare(&key(&headroom, 0, "a"), &key(&same, 0, "b")),
            Ordering::Less
        );
        assert_eq!(
            compare(&key(&headroom, 0, "b"), &key(&same, 0, "a")),
            Ordering::Greater
        );
    }

    /// An added Claude or Codex with no account Cairn holds is set aside with
    /// the reason, not offered as an unmeasured metered supply: its session
    /// would refuse to start.
    #[test]
    fn a_routed_provider_with_no_account_is_not_supply() {
        use cairn_models_types::catalog::descriptor;

        let store = cairn_credentials::CredentialStore {
            user_id: "operator".into(),
            accounts: Vec::new(),
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::new(),
        };
        let no_windows = |_key: &str| None;
        let inputs = SupplyInputs {
            store: Some(&store),
            project_id: None,
            assignments: &[],
            provider_windows: &no_windows,
            now: 1_796_322_000,
        };
        for key in ["claude", "codex"] {
            let provider = CatalogProvider {
                descriptor: descriptor(key).expect("shipped").clone(),
                installed: true,
                models: None,
                serves: Vec::new(),
                unable: Vec::new(),
                alias_resolutions: Default::default(),
            };
            let short = supply_for(&provider, "model", &inputs).unwrap_err();
            assert!(!short.supply, "{key}: configuration, not capacity");
            assert!(
                short.reason.contains("account is signed in"),
                "{}",
                short.reason
            );
        }
    }

    #[test]
    fn antigravity_uses_subscription_windows_and_never_falls_to_metered_unpriced() {
        use cairn_models_types::catalog::{descriptor, AGY_BACKEND_KEY};
        use cairn_models_types::supply::CostClass;
        use cairn_models_types::usage::ProviderUsageScope;

        let provider = CatalogProvider {
            descriptor: descriptor(AGY_BACKEND_KEY).expect("agy shipped").clone(),
            installed: true,
            models: None,
            serves: Vec::new(),
            unable: Vec::new(),
            alias_resolutions: Default::default(),
        };
        let now = 1_796_322_000;

        // Before the first `agy usage` probe completes, compete as an
        // unmeasured subscription allowance rather than metered unpriced.
        let no_windows = |_key: &str| None;
        let inputs = SupplyInputs {
            store: None,
            project_id: None,
            assignments: &[],
            provider_windows: &no_windows,
            now,
        };
        let unmeasured = supply_for(&provider, "gemini-4-neon", &inputs).unwrap();
        assert_eq!(
            unmeasured.cost,
            Cost::HeadroomUnknown {
                measured_before: false
            }
        );
        assert_eq!(unmeasured.cost.class(), CostClass::Headroom);

        // Live 5h + weekly windows rank as subscription headroom/expiring.
        let live_windows = |key: &str| {
            (key == AGY_BACKEND_KEY).then(|| {
                (
                    vec![
                        ProviderUsageWindow {
                            id: "gemini-5h".into(),
                            label: "5-hour".into(),
                            scope: ProviderUsageScope::RollingWindow,
                            scope_target: None,
                            used_percent: 3.0,
                            remaining_percent: 97.0,
                            resets_at: Some(now + 4 * 3600),
                            reset_at_text: None,
                            window_duration_mins: Some(300),
                        },
                        ProviderUsageWindow {
                            id: "gemini-weekly".into(),
                            label: "Week".into(),
                            scope: ProviderUsageScope::Weekly,
                            scope_target: None,
                            used_percent: 14.0,
                            remaining_percent: 86.0,
                            resets_at: Some(now + 5 * 86_400),
                            reset_at_text: None,
                            window_duration_mins: Some(7 * 24 * 60),
                        },
                    ],
                    now - 10,
                )
            })
        };
        let measured = supply_for(
            &provider,
            "gemini-4-neon",
            &SupplyInputs {
                store: None,
                project_id: None,
                assignments: &[],
                provider_windows: &live_windows,
                now,
            },
        )
        .unwrap();
        assert!(matches!(
            measured.cost.class(),
            CostClass::Expiring | CostClass::Headroom
        ));

        // An exhausted bucket refuses supply with its declared reset time so
        // pools route around Antigravity instead of spawning into a hold.
        let reset_at = now + 3600;
        let empty_windows = |key: &str| {
            (key == AGY_BACKEND_KEY).then(|| {
                (
                    vec![ProviderUsageWindow {
                        id: "gemini-5h".into(),
                        label: "5-hour".into(),
                        scope: ProviderUsageScope::RollingWindow,
                        scope_target: None,
                        used_percent: 100.0,
                        remaining_percent: 0.0,
                        resets_at: Some(reset_at),
                        reset_at_text: None,
                        window_duration_mins: Some(300),
                    }],
                    now - 10,
                )
            })
        };
        let shortfall = supply_for(
            &provider,
            "gemini-4-neon",
            &SupplyInputs {
                store: None,
                project_id: None,
                assignments: &[],
                provider_windows: &empty_windows,
                now,
            },
        )
        .unwrap_err();
        assert!(shortfall.supply);
        assert_eq!(shortfall.resets_at, Some(reset_at));
    }
}
