use std::time::Duration;

use cairn_models::types::usage::{ProviderUsageResetResult, ProviderUsageSnapshot};

use super::identity::ProviderUsageCaptureReservation;
use super::Orchestrator;
use crate::backends::agy::{collect_agy_usage_snapshot, AGY_BACKEND_KEY};
use crate::backends::opencode::collect_opencode_usage_snapshot;
use crate::backends::openrouter::collect_openrouter_usage_snapshot;
use crate::credentials::{CredentialAccess, RoutedProvider};

// WHY: the Claude PTY probe and the Codex app-server handshake can both hang, and
// without a backstop the caller never hears back.
pub const USAGE_REFRESH_TIMEOUT: Duration = Duration::from_secs(30);

pub const USAGE_FRESHNESS_FLOOR_SECS: i64 = 60;

pub(crate) const AGY_USAGE_CHECK_TIMEOUT: Duration = Duration::from_secs(60);
const AGY_USAGE_CHECK_POLL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageRefreshTarget<'a> {
    Pool { project_id: Option<&'a str> },
    Account(Option<&'a str>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UsageMeasurement {
    Probed,
    Fresh { age_secs: i64 },
    AlreadyMeasuring,
    Discarded,
}

#[derive(Debug, Clone)]
pub struct UsageRefresh {
    pub account_id: Option<String>,
    pub snapshot: ProviderUsageSnapshot,
    pub measurement: UsageMeasurement,
}

pub fn unsupported_usage_snapshot(backend: &str) -> ProviderUsageSnapshot {
    match backend {
        "ollama" => ProviderUsageSnapshot::unsupported(
            "ollama",
            "ollama_usage",
            "Local models have no provider-side usage or cost.",
        ),
        // WHY: Actual's relay exposes no quota endpoint (`/v1/usage` is a 404), and
        // pricing local tokens would invent a bill nobody is sending.
        "actual" => ProviderUsageSnapshot::unsupported(
            "actual",
            "actual_usage",
            "Inference runs on hardware you own, so Actual reports no token budget or cost.",
        ),
        "typesafe" => ProviderUsageSnapshot::unsupported(
            "typesafe",
            "typesafe_usage",
            "TypeSafe reports no balance or usage window; each decision reports the input tokens it billed.",
        ),
        other => ProviderUsageSnapshot::unsupported(
            other,
            "unsupported_provider_usage",
            format!("Unsupported backend: {other}"),
        ),
    }
}

fn is_fresh(captured_at: i64, now: i64, newer_than: Option<i64>) -> bool {
    (0..USAGE_FRESHNESS_FLOOR_SECS).contains(&now.saturating_sub(captured_at))
        && newer_than.is_none_or(|instant| captured_at > instant)
}

fn timed_out(backend: &str) -> ProviderUsageSnapshot {
    ProviderUsageSnapshot::error(
        backend,
        "provider_usage",
        format!(
            "Timed out after {}s waiting for {backend} usage data.",
            USAGE_REFRESH_TIMEOUT.as_secs()
        ),
        None,
    )
}

pub fn usage_reset_unsupported(backend: &str) -> String {
    match backend {
        "claude" => "Claude has no reset API: limit resets and usage credits are redeemed only at https://claude.ai/settings/usage.".to_string(),
        other => format!("{other} has no usage resets; only Codex accounts hold them."),
    }
}

fn reset_failed(error: String) -> ProviderUsageResetResult {
    ProviderUsageResetResult {
        outcome: "error".to_string(),
        snapshot: ProviderUsageSnapshot::error("codex", "codex_rate_limit_reset", error, None),
    }
}

impl Orchestrator {
    pub(super) fn spawn_agy_usage_refresh(&self) {
        if !self.agy_profiles_available() {
            return;
        }
        let orch = self.clone();
        self.spawn_detached(async move {
            let mut ticks = tokio::time::interval(Duration::from_secs(5 * 60));
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticks.tick().await;
                if orch.provider_enabled(AGY_BACKEND_KEY) {
                    orch.refresh_provider_usage(
                        AGY_BACKEND_KEY,
                        UsageRefreshTarget::Pool { project_id: None },
                        CredentialAccess::NoPrompt,
                    )
                    .await;
                }
            }
        });
    }

    pub async fn use_usage_reset(
        &self,
        backend: &str,
        account_id: &str,
    ) -> ProviderUsageResetResult {
        if backend != "codex" {
            return ProviderUsageResetResult {
                outcome: "unsupported".to_string(),
                snapshot: ProviderUsageSnapshot::unsupported(
                    backend,
                    "unsupported_provider_usage_reset",
                    usage_reset_unsupported(backend),
                ),
            };
        }
        let orch = self.clone();
        let account = account_id.to_string();
        let consume = tokio::task::spawn_blocking(move || {
            orch.subscriptions()
                .consume_usage_reset(&orch, RoutedProvider::Codex, &account)
        });
        let result = match tokio::time::timeout(USAGE_REFRESH_TIMEOUT, consume).await {
            Ok(Ok(Ok(result))) => result,
            Ok(Ok(Err(error))) => reset_failed(error),
            Ok(Err(join_error)) => {
                reset_failed(format!("usage reset probe panicked: {join_error}"))
            }
            Err(_) => reset_failed(format!(
                "Timed out after {}s waiting for Codex to use a reset.",
                USAGE_REFRESH_TIMEOUT.as_secs()
            )),
        };
        self.store_provider_account_usage_snapshot(
            Some(account_id.to_string()),
            result.snapshot.clone(),
        );
        result
    }

    pub async fn refresh_provider_usage(
        &self,
        backend: &str,
        target: UsageRefreshTarget<'_>,
        access: CredentialAccess,
    ) -> Vec<UsageRefresh> {
        let accounts: Vec<Option<String>> = match target {
            UsageRefreshTarget::Account(account_id) => vec![account_id.map(ToString::to_string)],
            UsageRefreshTarget::Pool { project_id } => self
                .provider_usage_pool(backend, project_id)
                .accounts
                .into_iter()
                .map(|account| Some(account.account_id))
                .collect(),
        };

        if backend == "openrouter" || backend == "opencode-go" {
            let snapshot = if backend == "openrouter" {
                collect_openrouter_usage_snapshot(self, access).await
            } else {
                collect_opencode_usage_snapshot(self, access).await
            };
            let account_id = accounts.into_iter().next().flatten();
            self.store_provider_account_usage_snapshot(account_id.clone(), snapshot.clone());
            return vec![UsageRefresh {
                account_id,
                snapshot,
                measurement: UsageMeasurement::Probed,
            }];
        }

        if backend == AGY_BACKEND_KEY && target == UsageRefreshTarget::Account(None) {
            return vec![self.refresh_agy_usage(None).await];
        }

        let Some(provider) = RoutedProvider::for_backend(backend) else {
            let snapshot = unsupported_usage_snapshot(backend);
            let accounts = if accounts.is_empty() {
                vec![None]
            } else {
                accounts
            };
            return accounts
                .into_iter()
                .map(|account_id| {
                    self.store_provider_account_usage_snapshot(
                        account_id.clone(),
                        snapshot.clone(),
                    );
                    UsageRefresh {
                        account_id,
                        snapshot: snapshot.clone(),
                        measurement: UsageMeasurement::Probed,
                    }
                })
                .collect();
        };

        let deadline = tokio::time::Instant::now() + USAGE_REFRESH_TIMEOUT;
        let refreshes = accounts.into_iter().map(|account_id| {
            self.refresh_subscription_account(provider, account_id, deadline, None, access)
        });
        futures_util::future::join_all(refreshes).await
    }

    pub(crate) async fn agy_usage_measured_after(
        &self,
        account_id: Option<&str>,
        instant: i64,
    ) -> Result<ProviderUsageSnapshot, String> {
        let measured = async {
            loop {
                let refresh = match account_id {
                    Some(id) => {
                        self.refresh_subscription_account(
                            RoutedProvider::Agy,
                            Some(id.to_string()),
                            tokio::time::Instant::now() + USAGE_REFRESH_TIMEOUT,
                            Some(instant),
                            CredentialAccess::NoPrompt,
                        )
                        .await
                    }
                    None => self.refresh_agy_usage(Some(instant)).await,
                };
                if refresh.measurement != UsageMeasurement::AlreadyMeasuring {
                    return refresh.snapshot;
                }
                tokio::time::sleep(AGY_USAGE_CHECK_POLL).await;
            }
        };
        let snapshot = tokio::time::timeout(AGY_USAGE_CHECK_TIMEOUT, measured)
            .await
            .map_err(|_| {
                format!(
                    "no reading arrived within {} seconds",
                    AGY_USAGE_CHECK_TIMEOUT.as_secs()
                )
            })?;
        match snapshot
            .error
            .clone()
            .or(snapshot.unsupported_reason.clone())
        {
            Some(error) => Err(error),
            None if snapshot.windows.is_empty() => {
                Err("the reading held no quota windows".to_string())
            }
            None => Ok(snapshot),
        }
    }

    async fn refresh_agy_usage(&self, newer_than: Option<i64>) -> UsageRefresh {
        let now = chrono::Utc::now().timestamp();
        let existing = self
            .provider_usage_snapshots
            .read()
            .ok()
            .and_then(|snapshots| snapshots.get(&(AGY_BACKEND_KEY.to_string(), None)).cloned());
        if let Some(snapshot) = existing.as_ref().filter(|snapshot| {
            snapshot.error.is_none()
                && !snapshot.windows.is_empty()
                && snapshot.captured_at > 0
                && is_fresh(snapshot.captured_at, now, newer_than)
        }) {
            return UsageRefresh {
                account_id: None,
                snapshot: snapshot.clone(),
                measurement: UsageMeasurement::Fresh {
                    age_secs: now.saturating_sub(snapshot.captured_at),
                },
            };
        }
        let Some(reservation) = ProviderUsageCaptureReservation::acquire_backend(
            self.provider_usage_captures.clone(),
            AGY_BACKEND_KEY,
            AGY_BACKEND_KEY,
        ) else {
            let snapshot = existing.unwrap_or_else(|| {
                ProviderUsageSnapshot::error(
                    AGY_BACKEND_KEY,
                    "provider_usage",
                    "Antigravity usage is already being measured; its result arrives shortly.",
                    None,
                )
            });
            return UsageRefresh {
                account_id: None,
                snapshot,
                measurement: UsageMeasurement::AlreadyMeasuring,
            };
        };
        let snapshot =
            match tokio::time::timeout(USAGE_REFRESH_TIMEOUT, collect_agy_usage_snapshot(self))
                .await
            {
                Ok(snapshot) => snapshot,
                Err(_) => timed_out(AGY_BACKEND_KEY),
            };
        drop(reservation);
        self.store_provider_account_usage_snapshot(None, snapshot.clone());
        UsageRefresh {
            account_id: None,
            snapshot,
            measurement: UsageMeasurement::Probed,
        }
    }

    async fn refresh_subscription_account(
        &self,
        provider: RoutedProvider,
        account_id: Option<String>,
        deadline: tokio::time::Instant,
        newer_than: Option<i64>,
        access: CredentialAccess,
    ) -> UsageRefresh {
        let backend = provider.backend();
        let account_id = account_id.or_else(|| {
            self.provider_usage_pool(backend, None)
                .accounts
                .into_iter()
                .next()
                .map(|account| account.account_id)
        });
        let Some(account_id) = account_id else {
            let snapshot = self
                .subscriptions
                .probe_usage(self, provider, None, access)
                .0;
            self.store_provider_account_usage_snapshot(None, snapshot.clone());
            return UsageRefresh {
                account_id: None,
                snapshot,
                measurement: UsageMeasurement::Probed,
            };
        };

        let _profile_lease = if provider == RoutedProvider::Agy {
            match self.try_acquire_agy_profile(&account_id) {
                Ok(lease) => Some(lease),
                Err(error) => {
                    return UsageRefresh {
                        account_id: Some(account_id),
                        snapshot: ProviderUsageSnapshot::unsupported(backend, "agy_usage", error),
                        measurement: UsageMeasurement::Discarded,
                    };
                }
            }
        } else {
            None
        };

        if provider == RoutedProvider::Claude {
            if let Err(error) = self.admit_terms_reprobe(&account_id) {
                log::warn!("Failed to admit a terms re-probe for {account_id}: {error}");
            }
        }
        let now = chrono::Utc::now().timestamp();
        if let Some((age_secs, snapshot)) =
            self.fresh_measurement(backend, &account_id, now, newer_than)
        {
            return UsageRefresh {
                account_id: Some(account_id),
                snapshot,
                measurement: UsageMeasurement::Fresh { age_secs },
            };
        }
        let Some(reservation) = ProviderUsageCaptureReservation::acquire(
            self.provider_usage_captures.clone(),
            provider,
            &account_id,
        ) else {
            let snapshot = self
                .current_measurement(backend, &account_id)
                .unwrap_or_else(|| {
                    ProviderUsageSnapshot::error(
                        backend,
                        "provider_usage",
                        "This account is already being measured; its result arrives shortly.",
                        None,
                    )
                });
            return UsageRefresh {
                account_id: Some(account_id),
                snapshot,
                measurement: UsageMeasurement::AlreadyMeasuring,
            };
        };

        if provider == RoutedProvider::Agy {
            use crate::backends::agy::{
                parse_usage_output, run_isolated_operation, IsolatedFailure, IsolatedOperation,
            };

            let probe = run_isolated_operation(self, &account_id, IsolatedOperation::Usage, access);
            let probed = tokio::time::timeout_at(deadline, probe).await;
            let unusable = matches!(&probed, Ok(Err(IsolatedFailure::KeychainUnusable)));
            let mut snapshot = match probed {
                Ok(Ok(output)) => parse_usage_output(output, now),
                Ok(Err(error)) => {
                    ProviderUsageSnapshot::error(backend, "agy_usage", error.to_string(), None)
                }
                Err(_) => timed_out(backend),
            };
            if snapshot.error_kind
                == Some(
                    cairn_models::types::usage::ProviderUsageErrorKind::UsageProbeAuthentication,
                )
            {
                snapshot.error =
                    Some("Reconnect this Antigravity account to refresh usage.".into());
            }
            let measurement = if self
                .apply_captured_account_usage_if_current(
                    provider,
                    &account_id,
                    None,
                    snapshot.clone(),
                )
                .is_ok_and(|applied| applied)
            {
                UsageMeasurement::Probed
            } else {
                UsageMeasurement::Discarded
            };
            if unusable {
                self.hold_agy_profile_with_unusable_keychain(&account_id);
            }
            drop(reservation);
            return UsageRefresh {
                account_id: Some(account_id),
                snapshot,
                measurement,
            };
        }

        // WHY: on timeout the orphaned blocking task runs to completion, kills its own
        // child, and releases the reservation; its result is dropped.
        let orch = self.clone();
        let probe_account = account_id.clone();
        let probe = tokio::task::spawn_blocking(move || {
            let _reservation = reservation;
            orch.subscriptions
                .probe_usage(&orch, provider, Some(&probe_account), access)
        });
        let (snapshot, generation) = match tokio::time::timeout_at(deadline, probe).await {
            Ok(Ok(measured)) => measured,
            Ok(Err(join_err)) => (
                ProviderUsageSnapshot::error(
                    backend,
                    "provider_usage",
                    format!("usage probe panicked: {join_err}"),
                    None,
                ),
                None,
            ),
            Err(_) => (timed_out(backend), None),
        };
        let measurement = match self.apply_captured_account_usage_if_current(
            provider,
            &account_id,
            generation,
            snapshot.clone(),
        ) {
            Ok(true) => UsageMeasurement::Probed,
            Ok(false) => UsageMeasurement::Discarded,
            Err(error) => {
                log::warn!("Failed to record {backend} usage for {account_id}: {error}");
                UsageMeasurement::Probed
            }
        };
        UsageRefresh {
            account_id: Some(account_id),
            snapshot,
            measurement,
        }
    }

    fn fresh_measurement(
        &self,
        backend: &str,
        account_id: &str,
        now: i64,
        newer_than: Option<i64>,
    ) -> Option<(i64, ProviderUsageSnapshot)> {
        let health = self
            .provider_metadata()
            .ok()
            .flatten()?
            .store
            .accounts
            .into_iter()
            .find(|account| account.id == account_id)?
            .health?;
        let captured_at = health.windows_captured_at?;
        if !is_fresh(captured_at, now, newer_than) {
            return None;
        }
        let age_secs = now.saturating_sub(captured_at);
        let snapshot = self
            .current_measurement(backend, account_id)
            .filter(|snapshot| !snapshot.windows.is_empty())
            .unwrap_or_else(|| health_snapshot(backend, health));
        Some((age_secs, snapshot))
    }

    fn current_measurement(
        &self,
        backend: &str,
        account_id: &str,
    ) -> Option<ProviderUsageSnapshot> {
        self.provider_usage_snapshots
            .get(backend, Some(account_id))
            .or_else(|| {
                self.provider_metadata()
                    .ok()
                    .flatten()?
                    .store
                    .accounts
                    .into_iter()
                    .find(|account| account.id == account_id)?
                    .health
                    .map(|health| health_snapshot(backend, health))
            })
    }
}

fn health_snapshot(
    backend: &str,
    health: crate::credentials::ProviderAccountHealth,
) -> ProviderUsageSnapshot {
    ProviderUsageSnapshot {
        backend: backend.to_string(),
        source: "account_health".to_string(),
        captured_at: health.captured_at,
        windows: health.windows,
        credits: None,
        reset_credits: None,
        error: None,
        error_kind: None,
        unsupported_reason: None,
        raw: None,
        model_breakdown: None,
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use crate::credentials::{ApiProvider, ProviderAuth};
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, SearchIndex};
    use cairn_models::subscription::testing::TempHomes;
    use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
    use std::path::Path;
    use std::sync::Arc;

    pub async fn orchestrator_at(root: &Path, homes: &TempHomes) -> Orchestrator {
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let db = LocalDb::open_migrated_for_test(root.join("orch.db"))
            .await
            .unwrap();
        let search = Arc::new(
            SearchIndex::open_or_create(root.join(format!("search-{}", uuid::Uuid::new_v4())))
                .unwrap(),
        );
        OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(db), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .subscriptions(Arc::new(homes.clone()))
        .build()
    }

    pub fn measured(remaining: f64) -> ProviderUsageSnapshot {
        ProviderUsageSnapshot {
            backend: "claude".to_string(),
            source: "claude_usage_oauth".to_string(),
            captured_at: chrono::Utc::now().timestamp(),
            windows: vec![ProviderUsageWindow {
                id: "session".to_string(),
                label: "session".to_string(),
                scope: ProviderUsageScope::Session,
                scope_target: None,
                used_percent: 100.0 - remaining,
                remaining_percent: remaining,
                resets_at: Some(chrono::Utc::now().timestamp() + 3_600),
                reset_at_text: None,
                window_duration_mins: None,
            }],
            credits: None,
            reset_credits: None,
            error: None,
            error_kind: None,
            unsupported_reason: None,
            raw: None,
            model_breakdown: None,
        }
    }

    pub fn managed_claude(orch: &Orchestrator) -> String {
        orch.add_account(
            ApiProvider::Anthropic,
            "Max".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap()
        .id
    }

    pub fn health_windows(orch: &Orchestrator, id: &str) -> Vec<ProviderUsageWindow> {
        orch.provider_metadata()
            .unwrap()
            .unwrap()
            .store
            .accounts
            .into_iter()
            .find(|account| account.id == id)
            .and_then(|account| account.health)
            .map(|health| health.windows)
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;

    use cairn_models::subscription::testing::TempHomes;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_fresh_measurement_is_not_re_probed() {
        let root = tempfile::tempdir().unwrap().keep();
        let homes = TempHomes::new(root.join("homes"));
        let orch = orchestrator_at(&root, &homes).await;
        let id = managed_claude(&orch);
        homes.script_usage(measured(42.0), None);
        orch.refresh_provider_usage(
            "claude",
            UsageRefreshTarget::Account(Some(&id)),
            CredentialAccess::NoPrompt,
        )
        .await;
        assert_eq!(homes.probe_count(), 1);

        let again = orch
            .refresh_provider_usage(
                "claude",
                UsageRefreshTarget::Pool { project_id: None },
                CredentialAccess::NoPrompt,
            )
            .await;
        assert_eq!(homes.probe_count(), 1, "the floor held");
        assert!(matches!(
            again[0].measurement,
            UsageMeasurement::Fresh { age_secs } if (0..USAGE_FRESHNESS_FLOOR_SECS).contains(&age_secs)
        ));
        assert_eq!(again[0].snapshot.windows.len(), 1);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_write_that_measured_nothing_does_not_pass_for_a_fresh_reading() {
        let root = tempfile::tempdir().unwrap().keep();
        let homes = TempHomes::new(root.join("homes"));
        let orch = orchestrator_at(&root, &homes).await;
        let id = managed_claude(&orch);
        let now = chrono::Utc::now().timestamp();
        orch.edit_provider_metadata(|metadata| {
            metadata.accounts[0].health = Some(crate::credentials::ProviderAccountHealth {
                windows: measured(42.0).windows,
                captured_at: now,
                windows_captured_at: Some(now - 3_600),
                ..Default::default()
            });
            Ok(((), true))
        })
        .unwrap();
        homes.script_usage(measured(42.0), None);

        orch.refresh_provider_usage(
            "claude",
            UsageRefreshTarget::Account(Some(&id)),
            CredentialAccess::NoPrompt,
        )
        .await;
        assert_eq!(homes.probe_count(), 1);
        let health = orch.provider_metadata().unwrap().unwrap().accounts[0]
            .health
            .clone()
            .unwrap();
        assert!(health.windows_captured_at.unwrap() >= now);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_held_reservation_reports_already_measuring() {
        let root = tempfile::tempdir().unwrap().keep();
        let homes = TempHomes::new(root.join("homes"));
        let orch = orchestrator_at(&root, &homes).await;
        let id = managed_claude(&orch);
        homes.script_usage(measured(42.0), None);
        let _held = ProviderUsageCaptureReservation::acquire(
            orch.provider_usage_captures.clone(),
            RoutedProvider::Claude,
            &id,
        )
        .expect("free");

        let refreshed = orch
            .refresh_provider_usage(
                "claude",
                UsageRefreshTarget::Account(Some(&id)),
                CredentialAccess::NoPrompt,
            )
            .await;
        assert_eq!(refreshed[0].measurement, UsageMeasurement::AlreadyMeasuring);
        assert_eq!(homes.probe_count(), 0);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_crossed_credential_generation_is_discarded() {
        let root = tempfile::tempdir().unwrap().keep();
        let homes = TempHomes::new(root.join("homes"));
        let orch = orchestrator_at(&root, &homes).await;
        let id = managed_claude(&orch);
        homes.script_usage(measured(42.0), Some("generation-before".to_string()));
        homes.set_generation(Some("generation-after".to_string()));

        let refreshed = orch
            .refresh_provider_usage(
                "claude",
                UsageRefreshTarget::Account(Some(&id)),
                CredentialAccess::NoPrompt,
            )
            .await;
        assert_eq!(refreshed[0].measurement, UsageMeasurement::Discarded);
        assert!(health_windows(&orch, &id).is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn only_a_requested_check_may_prompt_for_the_login() {
        let root = tempfile::tempdir().unwrap().keep();
        let homes = TempHomes::new(root.join("homes"));
        let orch = orchestrator_at(&root, &homes).await;
        let id = managed_claude(&orch);

        orch.capture_claude_usage_after_launch(id.clone());
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while homes.probe_count() == 0 {
            assert!(std::time::Instant::now() < deadline, "no capture ran");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        for access in [CredentialAccess::PromptAllowed, CredentialAccess::NoPrompt] {
            loop {
                let refreshed = orch
                    .refresh_provider_usage(
                        "claude",
                        UsageRefreshTarget::Account(Some(&id)),
                        access,
                    )
                    .await;
                if refreshed[0].measurement != UsageMeasurement::AlreadyMeasuring {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        assert_eq!(
            homes.probed_with(),
            [
                CredentialAccess::NoPrompt,
                CredentialAccess::PromptAllowed,
                CredentialAccess::NoPrompt,
            ]
        );
    }
}
