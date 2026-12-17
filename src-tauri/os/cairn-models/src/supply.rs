use std::cmp::Ordering;
use std::fmt;

use cairn_credentials::{CredentialStore, RoutedAvailability, RoutedProvider};
use cairn_models_types::supply::{account_cost, metered_cost, Cost};
use cairn_models_types::usage::ProviderUsageWindow;
use serde::{Deserialize, Serialize};

use crate::interface::CatalogProvider;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SupplyAccount {
    pub id: String,
    // WHY: the label is stored in the job's model selection and printed in its
    // provenance line, so it must be agent_account_name, never a raw id or email.
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Supply {
    pub cost: Cost,
    pub account: Option<SupplyAccount>,
}

pub type ProviderWindows<'a> = &'a dyn Fn(&str) -> Option<(Vec<ProviderUsageWindow>, i64)>;

pub struct SupplyInputs<'a> {
    pub store: Option<&'a CredentialStore>,
    pub project_id: Option<&'a str>,
    pub assignments: &'a [(String, i64)],
    pub provider_windows: ProviderWindows<'a>,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Shortfall {
    pub reason: String,
    pub supply: bool,
    pub resets_at: Option<i64>,
    pub reset_account: Option<String>,
}

impl fmt::Display for Shortfall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CapacityRefusal {
    pub subject: String,
    pub reason: String,
    pub retry_at: Option<i64>,
    pub retry_account: Option<String>,
}

impl fmt::Display for CapacityRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl CapacityRefusal {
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

pub fn supply_for(
    provider: &CatalogProvider,
    model: &str,
    inputs: &SupplyInputs<'_>,
) -> Result<Supply, Shortfall> {
    let key = provider.descriptor.key.as_ref();
    let name = provider.descriptor.display_name.as_ref();
    if let (Some(routed), Some(store)) = (RoutedProvider::for_backend(key), inputs.store) {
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
                let diagnostics = store.routed_account_diagnostics(
                    routed,
                    inputs.project_id,
                    None,
                    None,
                    Some(model),
                    inputs.now,
                );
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

#[derive(Debug, Clone, PartialEq)]
pub struct SupplyKey<'a> {
    pub supply: &'a Supply,
    pub provider_order: usize,
    pub model: &'a str,
}

pub fn compare(left: &SupplyKey<'_>, right: &SupplyKey<'_>) -> Ordering {
    left.supply
        .cost
        .compare(&right.supply.cost)
        .then_with(|| left.provider_order.cmp(&right.provider_order))
        .then_with(|| left.model.cmp(right.model))
}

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
        assert_eq!(
            compare(&key(&expiring, 1, "glm"), &key(&headroom, 0, "sonnet")),
            Ordering::Less
        );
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
