use super::super::{usage_refresh, Orchestrator, ProviderUsageCaptures};
use crate::credentials::{AccountInfo, CredentialAccess, ProviderAuth, RoutedProvider};

pub(in crate::orchestrator) struct ProviderUsageCaptureReservation {
    captures: ProviderUsageCaptures,
    key: (String, String),
}

impl ProviderUsageCaptureReservation {
    pub(in crate::orchestrator) fn acquire(
        captures: ProviderUsageCaptures,
        provider: RoutedProvider,
        account_id: &str,
    ) -> Option<Self> {
        Self::acquire_backend(captures, provider.backend(), account_id)
    }

    pub(in crate::orchestrator) fn acquire_backend(
        captures: ProviderUsageCaptures,
        backend: &str,
        account_id: &str,
    ) -> Option<Self> {
        let key = (backend.to_string(), account_id.to_string());
        let inserted = captures.lock().ok()?.insert(key.clone());
        inserted.then_some(Self { captures, key })
    }
}

impl Drop for ProviderUsageCaptureReservation {
    fn drop(&mut self) {
        if let Ok(mut captures) = self.captures.lock() {
            captures.remove(&self.key);
        }
    }
}

fn exhausted_until(snapshot: &cairn_models::types::usage::ProviderUsageSnapshot) -> Option<i64> {
    snapshot
        .windows
        .iter()
        .filter(|window| window.remaining_percent <= 0.0)
        .filter_map(|window| window.resets_at)
        .max()
}

fn observed_at(snapshot: &cairn_models::types::usage::ProviderUsageSnapshot) -> i64 {
    let now = chrono::Utc::now().timestamp();
    if snapshot.captured_at > 0 {
        snapshot.captured_at.min(now)
    } else {
        now
    }
}

impl Orchestrator {
    #[doc(hidden)]
    pub fn apply_captured_account_usage_if_current(
        &self,
        provider: RoutedProvider,
        account_id: &str,
        captured_generation: Option<String>,
        snapshot: cairn_models::types::usage::ProviderUsageSnapshot,
    ) -> Result<bool, String> {
        if provider == RoutedProvider::Claude {
            let current_generation = self
                .subscriptions
                .credential_generation(self, provider, account_id);
            if current_generation != captured_generation {
                log::debug!(
                    "Discarding Claude usage captured across a credential rewrite for account {account_id}"
                );
                return Ok(false);
            }
        }
        self.apply_captured_account_usage(account_id, snapshot)
            .map(|()| true)
    }

    pub fn record_account_health(
        &self,
        id: &str,
        windows: Vec<cairn_models::types::usage::ProviderUsageWindow>,
        block: Option<crate::credentials::AccountBlock>,
    ) -> Result<String, String> {
        let measured_at = chrono::Utc::now().timestamp();
        let label = self.edit_provider_metadata(|metadata| {
            Self::write_account_health(metadata, id, windows, measured_at, block)
        })?;
        self.emit_config_changed();
        Ok(label)
    }

    #[doc(hidden)]
    pub fn record_codex_account_usage(
        &self,
        id: &str,
        snapshot: cairn_models::types::usage::ProviderUsageSnapshot,
    ) -> Result<(), String> {
        let changed = self.edit_provider_metadata(|metadata| {
            if self.supersedes_codex_usage(id, &snapshot) {
                return Ok((false, false));
            }
            let block = exhausted_until(&snapshot).map(crate::credentials::AccountBlock::Declared);
            let (_, changed) = Self::write_account_health(
                metadata,
                id,
                snapshot.windows.clone(),
                observed_at(&snapshot),
                block,
            )?;
            Ok((changed, changed))
        })?;
        if !changed {
            return Ok(());
        }
        self.store_provider_account_usage_snapshot(Some(id.to_string()), snapshot);
        self.emit_config_changed();
        crate::execution::pacing::reading_arrived(self, id);
        Ok(())
    }

    // WHY: one account is reported by several servers, sessions and probes, each of which can wait
    // on the store's lock or lease, so write order is not observation order. Callers hold that lock.
    fn supersedes_codex_usage(
        &self,
        id: &str,
        snapshot: &cairn_models::types::usage::ProviderUsageSnapshot,
    ) -> bool {
        let backend = RoutedProvider::Codex.backend();
        if snapshot.backend != backend {
            return false;
        }
        let order = |usage: &cairn_models::types::usage::ProviderUsageSnapshot| {
            (usage.captured_at, exhausted_until(usage).is_some())
        };
        self.provider_usage_snapshots
            .get(backend, Some(id))
            .is_some_and(|recorded| {
                !recorded.windows.is_empty() && order(&recorded) > order(snapshot)
            })
    }

    fn write_account_health(
        store: &mut crate::credentials::ProviderMetadata,
        id: &str,
        windows: Vec<cairn_models::types::usage::ProviderUsageWindow>,
        measured_at: i64,
        block: Option<crate::credentials::AccountBlock>,
    ) -> Result<(String, bool), String> {
        let account = store
            .accounts
            .iter_mut()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        let label = account
            .email
            .clone()
            .unwrap_or_else(|| account.label.clone());
        if account.health.as_ref().is_some_and(|health| {
            health.windows_captured_at.is_some_and(|observed| {
                observed > measured_at
                    || (observed == measured_at
                        && health.blocked_until_declared
                        && !block.is_some_and(crate::credentials::AccountBlock::is_declared))
            })
        }) {
            return Ok((label, false));
        }
        let now = chrono::Utc::now().timestamp();
        let windows_captured_at = (!windows.is_empty()).then_some(measured_at);
        account.health = Some(crate::credentials::ProviderAccountHealth {
            windows,
            blocked_until: block.map(crate::credentials::AccountBlock::until),
            blocked_until_declared: block
                .is_some_and(crate::credentials::AccountBlock::is_declared),
            held: account
                .health
                .as_ref()
                .and_then(|health| health.held.clone()),
            captured_at: now,
            windows_captured_at,
        });
        Ok((label, true))
    }

    #[doc(hidden)]
    pub fn record_agy_quota_block(&self, id: &str, reset: i64, now: i64) -> Result<(), String> {
        self.edit_provider_metadata(|metadata| {
            let account = metadata
                .accounts
                .iter_mut()
                .find(|account| {
                    account.id == id && matches!(account.auth, ProviderAuth::AgyProfile { .. })
                })
                .ok_or("Antigravity profile is unavailable")?;
            let initial = crate::credentials::ProviderAccountHealth {
                captured_at: now,
                ..Default::default()
            };
            let health = account.health.get_or_insert(initial);
            if health.blocked_until_declared && health.blocked_until.is_some_and(|at| at >= reset) {
                return Ok(((), false));
            }
            health.blocked_until = Some(reset);
            health.blocked_until_declared = true;
            Ok(((), true))
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub fn record_account_hold(
        &self,
        id: &str,
        kind: crate::credentials::AccountHoldKind,
        detail: String,
    ) -> Result<String, String> {
        let label = self.edit_provider_metadata(|metadata| {
            let label =
                metadata
                    .store
                    .hold_account(id, kind, detail, chrono::Utc::now().timestamp())?;
            Ok((label, true))
        })?;
        self.emit_config_changed();
        Ok(label)
    }

    pub fn clear_account_hold(&self, id: &str) -> Result<AccountInfo, String> {
        self.lift_account_hold(id, |_| true).map(|(info, _)| info)
    }

    #[doc(hidden)]
    pub fn admit_terms_reprobe(&self, id: &str) -> Result<bool, String> {
        self.lift_account_hold(id, |hold| {
            hold.kind == crate::credentials::AccountHoldKind::TermsAcceptance
        })
        .map(|(_, lifted)| lifted)
    }

    fn lift_account_hold(
        &self,
        id: &str,
        lifts: impl Fn(&crate::credentials::AccountHold) -> bool,
    ) -> Result<(AccountInfo, bool), String> {
        let (info, lifted) = self.edit_provider_metadata(|metadata| {
            let index = metadata
                .accounts
                .iter()
                .position(|account| account.id == id)
                .ok_or_else(|| format!("Account not found: {id}"))?;
            let account = &mut metadata.accounts[index];
            let agy = matches!(account.auth, ProviderAuth::AgyProfile { .. });
            let lifted = account.health.as_mut().and_then(|health| {
                health.held.take_if(|hold| {
                    !(agy && hold.kind == crate::credentials::AccountHoldKind::SignInExpired)
                        && lifts(hold)
                })
            });
            if lifted
                .as_ref()
                .is_some_and(|hold| hold.kind == crate::credentials::AccountHoldKind::SignInExpired)
            {
                if let Some(sign_in) = metadata.subscriptions.get_mut(id) {
                    sign_in.expired_slot = None;
                }
            }
            let lifted = lifted.is_some();
            Ok((
                (metadata.account_info(&metadata.accounts[index]), lifted),
                lifted,
            ))
        })?;
        if lifted {
            self.emit_config_changed();
        }
        Ok((info, lifted))
    }

    pub fn capture_account_usage(&self, provider: RoutedProvider, account_id: String) {
        let Some(capture_reservation) = ProviderUsageCaptureReservation::acquire(
            self.provider_usage_captures.clone(),
            provider,
            &account_id,
        ) else {
            log::debug!(
                "Skipping duplicate {} usage capture for {account_id}",
                provider.backend()
            );
            return;
        };
        let orch = self.clone();
        let spawned = std::thread::Builder::new()
            .name("provider-usage-capture".to_string())
            .spawn(move || {
                let _capture_reservation = capture_reservation;
                let (snapshot, credential_generation) = orch.subscriptions.probe_usage(
                    &orch,
                    provider,
                    Some(&account_id),
                    CredentialAccess::NoPrompt,
                );
                if let Err(error) = orch.apply_captured_account_usage_if_current(
                    provider,
                    &account_id,
                    credential_generation,
                    snapshot,
                ) {
                    log::warn!(
                        "Failed to record {} usage for {account_id}: {error}",
                        provider.backend()
                    );
                }
            });
        if let Err(error) = spawned {
            log::warn!("Failed to start provider usage capture: {error}");
        }
    }

    pub(crate) fn capture_claude_usage_after_launch(&self, account_id: String) {
        const REPROBE_INTERVAL_SECS: i64 = 5 * 60;

        let now = chrono::Utc::now().timestamp();
        let snapshot = self
            .provider_usage_snapshots
            .read()
            .ok()
            .and_then(|snapshots| {
                snapshots
                    .get(&("claude".to_string(), Some(account_id.clone())))
                    .cloned()
            });
        let should_probe = match snapshot {
            None => true,
            Some(snapshot)
                if snapshot.error_kind
                    == Some(
                        cairn_models::types::usage::ProviderUsageErrorKind::UsageProbeAuthentication,
                    ) =>
            {
                true
            }
            Some(snapshot) if snapshot.source == "credential_generation" => true,
            Some(snapshot) => now >= snapshot.captured_at.saturating_add(REPROBE_INTERVAL_SECS),
        };
        if should_probe {
            self.capture_account_usage(RoutedProvider::Claude, account_id);
        }
    }

    pub(crate) fn capture_agy_usage_after_launch(&self, account_id: Option<&str>) {
        const REPROBE_INTERVAL_SECS: i64 = 5 * 60;
        let backend = crate::backends::agy::AGY_BACKEND_KEY;
        if let Some(id) = account_id {
            let now = chrono::Utc::now().timestamp();
            if self
                .provider_usage_snapshots
                .get(backend, Some(id))
                .is_some_and(|snapshot| {
                    snapshot.error.is_none()
                        && snapshot.captured_at > 0
                        && now.saturating_sub(snapshot.captured_at) < REPROBE_INTERVAL_SECS
                })
            {
                return;
            }
            let id = id.to_string();
            let orch = self.clone();
            self.spawn_detached(async move {
                orch.refresh_provider_usage(
                    backend,
                    usage_refresh::UsageRefreshTarget::Account(Some(&id)),
                    CredentialAccess::NoPrompt,
                )
                .await;
            });
            return;
        }
        let now = chrono::Utc::now().timestamp();
        let snapshot = self
            .provider_usage_snapshots
            .read()
            .ok()
            .and_then(|snapshots| snapshots.get(&(backend.to_string(), None)).cloned());
        let should_probe = match snapshot {
            None => true,
            Some(snapshot)
                if snapshot.error_kind
                    == Some(
                        cairn_models::types::usage::ProviderUsageErrorKind::UsageProbeAuthentication,
                    ) =>
            {
                true
            }
            Some(snapshot) if !snapshot.windows.is_empty() => {
                now >= snapshot.captured_at.saturating_add(REPROBE_INTERVAL_SECS)
            }
            Some(snapshot) => now >= snapshot.captured_at.saturating_add(REPROBE_INTERVAL_SECS),
        };
        if !should_probe {
            return;
        }
        let Some(reservation) = ProviderUsageCaptureReservation::acquire_backend(
            self.provider_usage_captures.clone(),
            backend,
            backend,
        ) else {
            return;
        };
        let orch = self.clone();
        // WHY: turn completion calls this from the ACP reader's std thread, which has
        // not entered Tokio.
        self.spawn_detached(async move {
            let _reservation = reservation;
            let snapshot = match tokio::time::timeout(
                usage_refresh::USAGE_REFRESH_TIMEOUT,
                crate::backends::agy::collect_agy_usage_snapshot(&orch),
            )
            .await
            {
                Ok(snapshot) => snapshot,
                Err(_) => return,
            };
            orch.store_provider_account_usage_snapshot(None, snapshot);
        });
    }

    #[doc(hidden)]
    pub fn apply_captured_account_usage(
        &self,
        account_id: &str,
        snapshot: cairn_models::types::usage::ProviderUsageSnapshot,
    ) -> Result<(), String> {
        // WHY: removal takes this same lock and then clears the snapshot, so a probe
        // that started before deletion cannot publish an orphaned generation after it.
        let accepted =
            self.edit_provider_metadata(|metadata| {
                let account = metadata
                    .accounts
                    .iter()
                    .find(|account| account.id == account_id)
                    .ok_or_else(|| format!("Account not found: {account_id}"))?;
                if !snapshot.windows.is_empty()
                    && self.supersedes_codex_usage(account_id, &snapshot)
                {
                    return Ok((false, false));
                }
                let agy = matches!(account.auth, ProviderAuth::AgyProfile { .. });
                if agy && snapshot.error_kind == Some(
                cairn_models::types::usage::ProviderUsageErrorKind::UsageProbeAuthentication,
            ) {
                if account.health.as_ref().and_then(|health| health.held.as_ref()).is_some() {
                    return Ok((true, false));
                }
                metadata.store.hold_account(
                    account_id,
                    crate::credentials::AccountHoldKind::SignInExpired,
                    "Reconnect this Antigravity account to use it again".into(),
                    chrono::Utc::now().timestamp(),
                )?;
                return Ok((true, true));
            }
                if snapshot.windows.is_empty() {
                    return Ok((true, false));
                }
                let now = chrono::Utc::now().timestamp();
                let declared = account.health.as_ref().and_then(|health| {
                    (agy && health.blocked_until_declared)
                        .then_some(health.blocked_until)
                        .flatten()
                        .filter(|at| *at > now)
                });
                let (_, wrote) = Self::write_account_health(
                    metadata,
                    account_id,
                    snapshot.windows.clone(),
                    observed_at(&snapshot),
                    declared.map(crate::credentials::AccountBlock::Declared),
                )?;
                Ok((wrote, wrote))
            })?;
        if !accepted {
            return Ok(());
        }
        let measured = !snapshot.windows.is_empty();
        self.store_provider_account_usage_snapshot(Some(account_id.to_string()), snapshot);
        self.emit_config_changed();
        if measured {
            crate::execution::pacing::reading_arrived(self, account_id);
        }
        Ok(())
    }
}
