use crate::credentials::{
    AccountInfo, AccountOverrides, ApiProvider, CredentialStore, CredentialStoreHandle,
    ProviderAuth, RoutedProvider,
};
use cairn_core_base::identity::{CredentialStoreExt, GitIdentity, UserIdentity};

use super::Orchestrator;

pub(super) struct ProviderUsageCaptureReservation {
    captures: super::ProviderUsageCaptures,
    key: (String, String),
}

impl ProviderUsageCaptureReservation {
    pub(super) fn acquire(
        captures: super::ProviderUsageCaptures,
        provider: RoutedProvider,
        account_id: &str,
    ) -> Option<Self> {
        Self::acquire_backend(captures, provider.backend(), account_id)
    }

    pub(super) fn acquire_backend(
        captures: super::ProviderUsageCaptures,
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
    pub(crate) fn routed_account_unavailable_reason(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        override_id: Option<&str>,
        requested_model: Option<&str>,
    ) -> Option<String> {
        let store = self.get_credential_store()?;
        let diagnostics = store.routed_account_diagnostics(
            provider,
            project_id,
            override_id,
            None,
            requested_model,
            chrono::Utc::now().timestamp(),
        );
        if override_id.is_some_and(|id| !diagnostics.iter().any(|item| item.account_id == id)) {
            return Some(format!(
                "the explicitly selected account is not a {} account",
                provider.backend()
            ));
        }
        let rejected: Vec<_> = diagnostics
            .iter()
            .filter_map(|item| {
                item.rejection
                    .as_deref()
                    .map(|reason| format!("{}: {reason}", item.account_id))
            })
            .collect();
        match rejected.as_slice() {
            [] => None,
            [reason] => Some(reason.clone()),
            reasons => Some(format!(
                "configured accounts were rejected: {}",
                reasons.join("; ")
            )),
        }
    }

    pub fn get_identity(&self) -> Option<UserIdentity> {
        self.credential_store
            .lock()
            .ok()
            .and_then(|guard| guard.as_ref().map(|store| store.resolve(None, None)))
    }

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

    pub fn resolve_provider_account(
        &self,
        backend: &str,
        account_id: &str,
    ) -> Option<UserIdentity> {
        self.get_credential_store()?
            .resolve_with_provider_account(backend, account_id)
    }

    pub fn credential_store_handle(&self) -> &CredentialStoreHandle {
        &self.credential_store
    }

    pub fn subscriptions(&self) -> &dyn cairn_models::subscription::Subscriptions {
        self.subscriptions.as_ref()
    }

    pub fn models_runtime(&self) -> &super::models::ModelRuntime {
        &self.models_runtime
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_models_runtime_for_test(&mut self, runtime: super::models::ModelRuntime) {
        self.models_runtime = runtime;
    }

    pub fn get_credential_store(&self) -> Option<CredentialStore> {
        self.credential_store.get()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn save_credential_store(&self, store: CredentialStore) -> Result<(), String> {
        self.credential_store.save(store)
    }

    pub(crate) fn resolve_identity_for_project(
        &self,
        project_id: Option<&str>,
        overrides: Option<&AccountOverrides>,
    ) -> Option<UserIdentity> {
        self.credential_store.lock().ok().and_then(|guard| {
            guard
                .as_ref()
                .map(|store| store.resolve(project_id, overrides))
        })
    }

    pub(crate) fn routed_availability(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        explicit_account: Option<&str>,
        requested_model: Option<&str>,
        now: i64,
    ) -> crate::credentials::RoutedAvailability {
        self.get_credential_store()
            .map(|store| {
                store.routed_availability(
                    provider,
                    project_id,
                    explicit_account,
                    requested_model,
                    now,
                )
            })
            .unwrap_or(crate::credentials::RoutedAvailability::NoCandidates)
    }

    #[doc(hidden)]
    pub fn select_routed_identity(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        override_id: Option<&str>,
        excluded_account_id: Option<&str>,
        requested_model: Option<&str>,
    ) -> Option<(String, UserIdentity)> {
        self.select_routed_identity_among(
            provider,
            project_id,
            override_id,
            excluded_account_id,
            requested_model,
            None,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn select_routed_identity_among(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        override_id: Option<&str>,
        excluded_account_id: Option<&str>,
        requested_model: Option<&str>,
        job_id: Option<&str>,
        diagnose: bool,
    ) -> Option<(String, UserIdentity)> {
        let mut store = self.get_credential_store()?;
        if provider == RoutedProvider::Agy {
            store
                .accounts
                .retain(|account| !self.agy_profile_removal_pending(&account.id));
        }
        let now = chrono::Utc::now().timestamp();
        let account = self.costed_routed_account(
            &store,
            provider,
            project_id,
            override_id,
            excluded_account_id,
            requested_model,
            job_id,
            now,
        );
        if account.is_none() && diagnose {
            let diagnostics = store.routed_account_diagnostics(
                provider,
                project_id,
                override_id,
                excluded_account_id,
                requested_model,
                now,
            );
            let usage_snapshots: Vec<_> = self
                .provider_usage_snapshots
                .read()
                .map(|snapshots| {
                    diagnostics
                        .iter()
                        .filter_map(|item| {
                            snapshots
                                .get(&(
                                    provider.backend().to_string(),
                                    Some(item.account_id.clone()),
                                ))
                                .map(|snapshot| (item.account_id.clone(), snapshot.clone()))
                        })
                        .collect()
                })
                .unwrap_or_default();
            log::warn!(
                "No routed {} account selected: {}",
                provider.backend(),
                serde_json::to_string(&serde_json::json!({
                    "identityStore": diagnostics,
                    "providerUsageSnapshots": usage_snapshots,
                }))
                .unwrap_or_else(|_| "diagnostics unavailable".into())
            );
        }
        let account_id = account?;
        let identity = store.resolve_with_routed_account(provider, project_id, &account_id);
        Some((account_id, identity))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn costed_routed_account(
        &self,
        store: &CredentialStore,
        provider: RoutedProvider,
        project_id: Option<&str>,
        override_id: Option<&str>,
        excluded: Option<&str>,
        requested_model: Option<&str>,
        job_id: Option<&str>,
        now: i64,
    ) -> Option<String> {
        use cairn_models::interface::{ModelScope, Models};
        use cairn_models::supply::{rank_band, rank_band_excluding, BandCandidate, SupplyInputs};

        let eligible = store.eligible_routed_accounts(
            provider,
            project_id,
            override_id,
            excluded,
            requested_model,
            now,
        );
        match eligible.as_slice() {
            [] => return None,
            [one] => return Some(one.id.clone()),
            _ => {}
        }
        let record = job_id.and_then(|id| self.job_selection(id).ok().flatten());
        let role = record
            .as_ref()
            .and_then(|r| r.task.as_ref())
            .and_then(|t| t.role.as_deref());
        let catalog = self
            .catalog(&ModelScope {
                project_id: project_id.map(str::to_owned),
            })
            .ok();
        let Some(catalog) = catalog.as_ref() else {
            return eligible.first().map(|account| account.id.clone());
        };
        let (order, candidate_provider) = catalog
            .providers
            .iter()
            .enumerate()
            .find(|(_, candidate)| candidate.descriptor.key == provider.backend())?;
        let recorded_model = record
            .as_ref()
            .filter(|r| r.chosen.backend == provider.backend())
            .map(|r| r.chosen.model.as_str());
        let Some(model) = requested_model.or(recorded_model) else {
            return eligible.first().map(|account| account.id.clone());
        };
        let target = BandCandidate {
            provider: candidate_provider,
            model,
            provider_order: order,
        };
        let mut band = vec![target];
        if let Some(record) = &record {
            band.extend(
                record
                    .candidates
                    .iter()
                    .filter(|candidate| {
                        candidate.ranked_cost().is_some() && candidate.band == record.band
                    })
                    .filter_map(|candidate| {
                        let (backend, key) = candidate.model.split_once('/')?;
                        if backend == provider.backend() && key == model {
                            return None;
                        }
                        let (provider_order, provider) = catalog
                            .providers
                            .iter()
                            .enumerate()
                            .find(|(_, p)| p.installed && p.descriptor.key == backend)?;
                        provider
                            .admit(key, cairn_models::types::catalog::VerbKind::Session)
                            .ok()?;
                        Some(BandCandidate {
                            provider,
                            model: key,
                            provider_order,
                        })
                    }),
            );
        }
        self.with_supply(project_id, role, job_id, now, |inputs| {
            let inputs = SupplyInputs {
                store: Some(store),
                ..inputs
            };
            let ranked = match excluded {
                Some(id) => rank_band_excluding(&band, &inputs, id),
                None => rank_band(&band, &inputs),
            };
            ranked
                .into_iter()
                .find(|ranked| ranked.index == 0)
                .and_then(|ranked| ranked.supply.ok())
                .and_then(|supply| supply.account)
                .map(|account| account.id)
                .filter(|id| eligible.iter().any(|account| &account.id == id))
        })
    }

    #[doc(hidden)]
    pub fn resolve_available_routed_account(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        account_id: &str,
        requested_model: Option<&str>,
    ) -> Option<UserIdentity> {
        if provider == RoutedProvider::Agy && self.agy_profile_removal_pending(account_id) {
            return None;
        }
        let store = self.get_credential_store()?;
        store
            .routed_account_is_available(
                provider,
                project_id,
                account_id,
                requested_model,
                chrono::Utc::now().timestamp(),
            )
            .then(|| store.resolve_with_routed_account(provider, project_id, account_id))
    }

    pub fn resolve_git_identity_for_project(
        &self,
        project_id: Option<&str>,
    ) -> Option<(String, String)> {
        let overrides = project_id.and_then(|pid| {
            self.get_credential_store()
                .and_then(|store| store.project_overrides.get(pid).cloned())
        });
        self.resolve_identity_for_project(project_id, overrides.as_ref())
            .and_then(|identity| {
                if identity.name.trim().is_empty() || identity.email.trim().is_empty() {
                    None
                } else {
                    Some((identity.name, identity.email))
                }
            })
    }

    pub fn list_accounts(&self, project_id: Option<&str>) -> Vec<AccountInfo> {
        let store = match self.get_credential_store() {
            Some(s) => s,
            None => return vec![],
        };

        store
            .accounts
            .iter()
            .filter(|account| {
                account.project_id.is_none() || account.project_id.as_deref() == project_id
            })
            .map(AccountInfo::from)
            .collect()
    }

    pub fn is_managed_claude_account(&self, id: &str, project_id: Option<&str>) -> bool {
        self.get_credential_store().is_some_and(|store| {
            store
                .accounts_for_provider(ApiProvider::Anthropic, project_id)
                .into_iter()
                .any(|account| {
                    account.id == id && matches!(account.auth, ProviderAuth::ClaudeProfile { .. })
                })
        })
    }

    #[doc(hidden)]
    pub fn edit_account_store<T>(
        &self,
        edit: impl FnOnce(&mut CredentialStore) -> Result<T, String>,
    ) -> Result<T, String> {
        self.edit_identity_store(edit)
    }

    pub(crate) fn edit_accounts_after<T>(
        &self,
        prepare: impl FnOnce() -> Result<(), String>,
        edit: impl FnOnce(&mut CredentialStore) -> Result<T, String>,
    ) -> Result<T, String> {
        self.edit_identity_store_after(prepare, edit)
    }

    fn edit_identity_store<T, E: From<String>>(
        &self,
        edit: impl FnOnce(&mut CredentialStore) -> Result<T, E>,
    ) -> Result<T, E> {
        self.edit_identity_store_after(|| Ok(()), edit)
    }

    fn edit_identity_store_after<T, E: From<String>>(
        &self,
        prepare: impl FnOnce() -> Result<(), E>,
        edit: impl FnOnce(&mut CredentialStore) -> Result<T, E>,
    ) -> Result<T, E> {
        // WHY: Managed profile release updates the credential store itself, so it must
        // run before the store lock while competing account edits stay excluded.
        let _edit = self
            .account_edits
            .lock()
            .map_err(|_| "Account edit lock poisoned".to_string())?;
        prepare()?;
        self.credential_store.update_or(
            || {
                Some(
                    cairn_core_base::identity::local::credential_store_from_git_config(
                        &self.config_dir,
                    ),
                )
            },
            edit,
        )
    }

    pub fn add_account(
        &self,
        api_provider: ApiProvider,
        label: String,
        auth: ProviderAuth,
        project_id: Option<String>,
    ) -> Result<AccountInfo, String> {
        if api_provider == ApiProvider::Agy || matches!(auth, ProviderAuth::AgyProfile { .. }) {
            return Err("Use Antigravity sign-in to register a local profile".into());
        }
        let info = self.edit_account_store(|store| {
            Ok(store.add_account(
                api_provider,
                label,
                auth,
                project_id,
                chrono::Utc::now().timestamp(),
            ))
        })?;
        self.reconcile_subscription_periods();

        self.emit_config_changed();
        self.spawn_model_catalog_refresh();
        Ok(info)
    }

    // WHY: Codex refresh tokens are single-use, so a second credential for one ChatGPT
    // account would hold a token the provider has already retired; logins are keyed by
    // the ChatGPT account id, which survives every token refresh.
    pub fn upsert_codex_oauth_account(
        &self,
        label: String,
        auth_json: String,
        project_id: Option<String>,
        target: &cairn_models::subscription::SignInTarget,
    ) -> Result<AccountInfo, cairn_models::subscription::SignInRecordError> {
        let info = self.edit_identity_store(|store| {
            cairn_models::subscription::store_codex_sign_in(
                store,
                label,
                auth_json,
                project_id,
                target,
                chrono::Utc::now().timestamp(),
            )
        })?;
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        self.spawn_model_catalog_refresh();
        Ok(info)
    }

    pub fn update_account_metadata(
        &self,
        id: &str,
        email: Option<String>,
        plan: Option<String>,
    ) -> Result<AccountInfo, String> {
        // WHY: detached probes for different accounts can finish together, and a clone
        // taken before mutation lets the later save erase the earlier account's health
        // update.
        let mut guard = self
            .credential_store
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let store = guard.as_mut().ok_or("No identity store")?;
        let info = store.set_account_metadata(id, email, plan)?;
        self.credential_store.persist_locked(store)?;
        drop(guard);
        self.clear_provider_account_usage_snapshot("claude", id);
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        self.spawn_model_catalog_refresh();
        Ok(info)
    }

    pub fn record_account_health(
        &self,
        id: &str,
        windows: Vec<cairn_models::types::usage::ProviderUsageWindow>,
        block: Option<crate::credentials::AccountBlock>,
    ) -> Result<String, String> {
        let mut guard = self
            .credential_store
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let store = guard.as_mut().ok_or("No identity store")?;
        let measured_at = chrono::Utc::now().timestamp();
        let label = self.write_account_health(store, id, windows, measured_at, block)?;
        drop(guard);
        self.emit_config_changed();
        Ok(label)
    }

    #[doc(hidden)]
    pub fn record_codex_account_usage(
        &self,
        id: &str,
        snapshot: cairn_models::types::usage::ProviderUsageSnapshot,
    ) -> Result<(), String> {
        let mut guard = self
            .credential_store
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let store = guard.as_mut().ok_or("No identity store")?;
        if !store.accounts.iter().any(|account| account.id == id) {
            return Err(format!("Account not found: {id}"));
        }
        if self.supersedes_codex_usage(id, &snapshot) {
            return Ok(());
        }
        let block = exhausted_until(&snapshot).map(crate::credentials::AccountBlock::Declared);
        let recorded = self.write_account_health(
            store,
            id,
            snapshot.windows.clone(),
            observed_at(&snapshot),
            block,
        );
        self.store_provider_account_usage_snapshot(Some(id.to_string()), snapshot);
        drop(guard);
        self.emit_config_changed();
        recorded?;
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
        &self,
        store: &mut CredentialStore,
        id: &str,
        windows: Vec<cairn_models::types::usage::ProviderUsageWindow>,
        measured_at: i64,
        block: Option<crate::credentials::AccountBlock>,
    ) -> Result<String, String> {
        let account = store
            .accounts
            .iter_mut()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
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
        let label = account
            .email
            .clone()
            .unwrap_or_else(|| account.label.clone());
        self.credential_store.persist_locked(store)?;
        Ok(label)
    }

    #[doc(hidden)]
    pub fn record_agy_quota_block(&self, id: &str, reset: i64, now: i64) -> Result<(), String> {
        let mut guard = self
            .credential_store
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let store = guard.as_mut().ok_or("No identity store")?;
        let account = store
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
            return Ok(());
        }
        health.blocked_until = Some(reset);
        health.blocked_until_declared = true;
        self.credential_store.persist_locked(store)?;
        drop(guard);
        self.emit_config_changed();
        Ok(())
    }

    pub fn record_account_hold(
        &self,
        id: &str,
        kind: crate::credentials::AccountHoldKind,
        detail: String,
    ) -> Result<String, String> {
        let mut guard = self
            .credential_store
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let store = guard.as_mut().ok_or("No identity store")?;
        let label = store.hold_account(id, kind, detail, chrono::Utc::now().timestamp())?;
        self.credential_store.persist_locked(store)?;
        drop(guard);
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
        let mut guard = self
            .credential_store
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let store = guard.as_mut().ok_or("No identity store")?;
        let account = store
            .accounts
            .iter_mut()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        let lifted = account
            .health
            .as_mut()
            .and_then(|health| {
                health.held.take_if(|hold| {
                    !(matches!(account.auth, ProviderAuth::AgyProfile { .. })
                        && hold.kind == crate::credentials::AccountHoldKind::SignInExpired)
                        && lifts(hold)
                })
            })
            .is_some();
        let info = AccountInfo::from(&*account);
        if lifted {
            self.credential_store.persist_locked(store)?;
        }
        drop(guard);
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
                let (snapshot, credential_generation) =
                    orch.subscriptions
                        .probe_usage(&orch, provider, Some(&account_id));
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
                    super::usage_refresh::UsageRefreshTarget::Account(Some(&id)),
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
                super::usage_refresh::USAGE_REFRESH_TIMEOUT,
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
        let mut guard = self
            .credential_store
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let store = guard.as_mut().ok_or("No identity store")?;
        let account = store
            .accounts
            .iter_mut()
            .find(|account| account.id == account_id)
            .ok_or_else(|| format!("Account not found: {account_id}"))?;
        if !snapshot.windows.is_empty() && self.supersedes_codex_usage(account_id, &snapshot) {
            return Ok(());
        }
        if matches!(account.auth, ProviderAuth::AgyProfile { .. })
            && snapshot.error_kind
                == Some(
                    cairn_models::types::usage::ProviderUsageErrorKind::UsageProbeAuthentication,
                )
        {
            if account
                .health
                .as_ref()
                .and_then(|health| health.held.as_ref())
                .is_none()
            {
                store.hold_account(
                    account_id,
                    crate::credentials::AccountHoldKind::SignInExpired,
                    "Reconnect this Antigravity account to use it again".into(),
                    chrono::Utc::now().timestamp(),
                )?;
                self.credential_store.persist_locked(store)?;
            }
        } else if !snapshot.windows.is_empty() {
            let now = chrono::Utc::now().timestamp();
            let declared_block = if matches!(account.auth, ProviderAuth::AgyProfile { .. }) {
                account
                    .health
                    .as_ref()
                    .filter(|health| health.blocked_until_declared)
                    .and_then(|health| health.blocked_until)
                    .filter(|at| *at > now)
            } else {
                None
            };
            account.health = Some(crate::credentials::ProviderAccountHealth {
                windows: snapshot.windows.clone(),
                blocked_until: declared_block,
                blocked_until_declared: declared_block.is_some(),
                held: account
                    .health
                    .as_ref()
                    .and_then(|health| health.held.clone()),
                captured_at: now,
                windows_captured_at: Some(observed_at(&snapshot)),
            });
            self.credential_store.persist_locked(store)?;
        }
        let measured = !snapshot.windows.is_empty();
        self.store_provider_account_usage_snapshot(Some(account_id.to_string()), snapshot);
        drop(guard);
        self.emit_config_changed();
        if measured {
            crate::execution::pacing::reading_arrived(self, account_id);
        }
        Ok(())
    }

    pub fn update_account(&self, id: &str, label: Option<String>) -> Result<AccountInfo, String> {
        let info = self.edit_account_store(|store| Self::set_account_label(store, id, label))?;
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        Ok(info)
    }

    pub(crate) fn set_account_label(
        store: &mut CredentialStore,
        id: &str,
        label: Option<String>,
    ) -> Result<AccountInfo, String> {
        let account = store
            .accounts
            .iter_mut()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        if let Some(label) = label {
            account.label = label;
        }
        Ok(AccountInfo::from(&*account))
    }

    pub fn set_account_plan(&self, id: &str, plan: Option<String>) -> Result<AccountInfo, String> {
        let mut guard = self
            .credential_store
            .lock()
            .map_err(|_| "Identity store lock poisoned".to_string())?;
        let store = guard.as_mut().ok_or("No identity store")?;
        let info = store.set_plan_choice(id, plan)?;
        self.credential_store.persist_locked(store)?;
        drop(guard);
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        Ok(info)
    }

    pub fn remove_account(&self, id: &str) -> Result<(), String> {
        self.edit_accounts_after(
            || self.release_account_profile(id),
            |store| store.remove_account(id).map(drop),
        )?;
        self.account_changes_committed(&[id.to_owned()]);
        Ok(())
    }

    pub(crate) fn release_account_profile(&self, id: &str) -> Result<(), String> {
        let account = self
            .get_credential_store()
            .ok_or("No identity store")?
            .accounts
            .into_iter()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        if matches!(account.auth, ProviderAuth::AgyProfile { .. }) {
            return Err("Use isolated home cleanup to remove an Antigravity profile".into());
        }
        if matches!(account.auth, ProviderAuth::ClaudeProfile { .. }) {
            self.subscriptions.release_claude_home(self, id)?;
        }
        Ok(())
    }

    pub(crate) fn account_changes_committed(&self, removed: &[String]) {
        for id in removed {
            self.provider_usage_snapshots.remove("claude", Some(id));
            self.provider_usage_snapshots.remove("codex", Some(id));
        }
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        self.spawn_model_catalog_refresh();
    }

    pub fn reorder_accounts(
        &self,
        api_provider: ApiProvider,
        ordered_ids: &[String],
    ) -> Result<(), String> {
        self.edit_account_store(|store| {
            Self::set_account_order(store, api_provider, ordered_ids);
            Ok(())
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub(crate) fn set_account_order(
        store: &mut CredentialStore,
        api_provider: ApiProvider,
        ordered_ids: &[String],
    ) {
        for (idx, id) in ordered_ids.iter().enumerate() {
            if let Some(account) = store
                .accounts
                .iter_mut()
                .find(|account| account.id == *id && account.api_provider == api_provider)
            {
                account.sort_order = idx as i32;
            }
        }
    }

    pub fn list_retired_logins(&self) -> Vec<crate::credentials::RetiredLogin> {
        self.get_credential_store()
            .map(|store| store.retired_logins)
            .unwrap_or_default()
    }

    pub fn dismiss_retired_logins(&self) -> Result<(), String> {
        self.edit_account_store(|store| {
            store.retired_logins.clear();
            Ok(())
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub fn list_git_identities(&self) -> Vec<GitIdentity> {
        self.get_credential_store()
            .map(|s| s.git_identities)
            .unwrap_or_default()
    }

    pub fn add_git_identity(
        &self,
        label: String,
        name: String,
        email: String,
    ) -> Result<GitIdentity, String> {
        let result = self.edit_account_store(|store| {
            let max_sort = store
                .git_identities
                .iter()
                .map(|g| g.sort_order)
                .max()
                .unwrap_or(-1);

            let identity = GitIdentity {
                id: format!("gi_{}", uuid::Uuid::new_v4()),
                label,
                name,
                email,
                sort_order: max_sort + 1,
            };

            let result = identity.clone();
            store.git_identities.push(identity);
            Ok(result)
        })?;
        self.emit_config_changed();
        Ok(result)
    }

    pub fn update_git_identity(
        &self,
        id: &str,
        label: Option<String>,
        name: Option<String>,
        email: Option<String>,
    ) -> Result<GitIdentity, String> {
        let result = self.edit_account_store(|store| {
            let gi = store
                .git_identities
                .iter_mut()
                .find(|g| g.id == id)
                .ok_or_else(|| format!("Git identity not found: {}", id))?;

            if let Some(l) = label {
                gi.label = l;
            }
            if let Some(n) = name {
                gi.name = n;
            }
            if let Some(e) = email {
                gi.email = e;
            }

            let result = gi.clone();
            Ok(result)
        })?;
        self.emit_config_changed();
        Ok(result)
    }

    pub fn remove_git_identity(&self, id: &str) -> Result<(), String> {
        self.edit_account_store(|store| {
            let initial_len = store.git_identities.len();
            store.git_identities.retain(|g| g.id != id);

            if store.git_identities.len() == initial_len {
                return Err(format!("Git identity not found: {}", id));
            }
            Ok(())
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub fn reorder_git_identities(&self, ordered_ids: &[String]) -> Result<(), String> {
        self.edit_account_store(|store| {
            for (idx, id) in ordered_ids.iter().enumerate() {
                if let Some(gi) = store.git_identities.iter_mut().find(|g| g.id == *id) {
                    gi.sort_order = idx as i32;
                }
            }
            Ok(())
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub fn get_project_overrides(&self, project_id: &str) -> Option<AccountOverrides> {
        self.get_credential_store()
            .and_then(|store| store.project_overrides.get(project_id).cloned())
    }

    pub fn set_project_overrides(
        &self,
        project_id: &str,
        overrides: Option<AccountOverrides>,
    ) -> Result<(), String> {
        self.edit_account_store(|store| {
            match overrides {
                Some(overrides) => {
                    store
                        .project_overrides
                        .insert(project_id.to_string(), overrides);
                }
                None => {
                    store.project_overrides.remove(project_id);
                }
            }
            Ok(())
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub(super) fn emit_config_changed(&self) {
        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "identity"}),
        );
        let orch = self.clone();
        self.spawn_detached(async move {
            if let Err(error) =
                crate::operator_requests::settings_change::close_stale_account_drafts(&orch).await
            {
                tracing::warn!(%error, "Could not close stale Accounts drafts");
            }
        });
    }
}

impl cairn_models::subscription::ModelHost for Orchestrator {
    fn store(&self) -> &CredentialStoreHandle {
        &self.credential_store
    }

    fn process_spawner(&self) -> &dyn cairn_platform::services::process::ProcessSpawner {
        self.services.process.as_ref()
    }

    fn claude_path(&self) -> Result<String, String> {
        self.models_runtime()
            .host
            .resolve_cli(cairn_models::interface::session::Cli::Claude)
            .map_err(String::from)
    }

    fn codex_path(&self) -> Result<String, String> {
        self.models_runtime()
            .host
            .resolve_cli(cairn_models::interface::session::Cli::Codex)
            .map_err(String::from)
    }

    fn credentials_published(&self) {
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        self.claude_credentials_published();
    }

    fn register_secret(&self, provider: &str, key: &str, value: &str) {
        crate::security::broker::backend::register_injected(provider, key, value);
    }

    fn is_managed_claude_account(&self, id: &str, project_id: Option<&str>) -> bool {
        Orchestrator::is_managed_claude_account(self, id, project_id)
    }

    fn add_claude_profile_account(
        &self,
        project_id: Option<String>,
    ) -> Result<AccountInfo, String> {
        self.add_account(
            ApiProvider::Anthropic,
            "Claude".to_string(),
            ProviderAuth::ClaudeProfile { oauth: None },
            project_id,
        )
    }

    fn remove_account(&self, id: &str) {
        if let Err(error) = Orchestrator::remove_account(self, id) {
            log::debug!("Discarding sign-in account {id}: {error}");
        }
    }

    fn record_claude_sign_in(
        &self,
        id: &str,
        email: Option<String>,
        plan: Option<String>,
    ) -> Result<AccountInfo, String> {
        let connected = self.update_account_metadata(id, email, plan)?;
        self.capture_account_usage(RoutedProvider::Claude, id.to_string());
        Ok(connected)
    }

    fn record_codex_sign_in(
        &self,
        auth_json: String,
        project_id: Option<String>,
        target: &cairn_models::subscription::SignInTarget,
    ) -> Result<AccountInfo, cairn_models::subscription::SignInRecordError> {
        let account = self.upsert_codex_oauth_account(
            "Codex OAuth".to_string(),
            auth_json,
            project_id,
            target,
        )?;
        self.capture_account_usage(RoutedProvider::Codex, account.id.clone());
        Ok(account)
    }

    fn sign_in_settled(
        &self,
        sign_in_ref: &str,
        provider: RoutedProvider,
        outcome: cairn_models::subscription::SignInOutcome,
    ) {
        self.record_sign_in_settled(sign_in_ref, provider, outcome);
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn fixture_codex_credentials() -> String {
    codex_auth_json("fixture", "codex@example.invalid", "test-renewal")
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn codex_auth_json(chatgpt_account_id: &str, email: &str, refresh_token: &str) -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;

    let jwt = |payload: serde_json::Value| {
        format!(
            "header.{}.signature",
            URL_SAFE_NO_PAD.encode(payload.to_string())
        )
    };
    let id_token = jwt(serde_json::json!({
        "email": email,
        "https://api.openai.com/auth": { "chatgpt_plan_type": "pro" },
    }));
    let access_token = jwt(serde_json::json!({
        "https://api.openai.com/auth": { "chatgpt_account_id": chatgpt_account_id },
    }));
    serde_json::json!({
        "auth_mode": "chatgpt",
        "tokens": {
            "id_token": id_token,
            "access_token": access_token,
            "refresh_token": refresh_token,
        },
    })
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn costed_routing_judges_quota_blocks_at_the_callers_time() {
        let orch = crate::orchestrator::models::testing::seeded_orchestrator().await;
        let mut store =
            cairn_core_base::identity::local::credential_store_from_git_config(&orch.config_dir);
        let reset = chrono::Utc::now().timestamp() + 7 * 86400;
        for label in ["First", "Second"] {
            store.add_account(
                ApiProvider::Anthropic,
                label.into(),
                ProviderAuth::ClaudeProfile { oauth: None },
                None,
                0,
            );
        }
        for account in &mut store.accounts {
            account.health = Some(crate::credentials::ProviderAccountHealth {
                blocked_until: Some(reset),
                blocked_until_declared: true,
                ..Default::default()
            });
        }
        let routed = |now| {
            orch.costed_routed_account(
                &store,
                RoutedProvider::Claude,
                None,
                None,
                None,
                Some("opus"),
                None,
                now,
            )
        };

        assert_eq!(routed(reset - 1), None);
        assert!(
            routed(reset).is_some(),
            "eligibility and ranking both see the block lifted"
        );
    }
}
