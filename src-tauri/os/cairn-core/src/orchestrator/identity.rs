use crate::credentials::{
    AccountInfo, AccountOverrides, ApiProvider, CredentialStore, CredentialStoreHandle,
    ProviderAccount, ProviderAuth, ProviderMetadata, RoutedProvider, SecretRef,
};
use cairn_core_base::identity::{CredentialStoreExt, GitIdentity, RuntimeIdentity};

use super::Orchestrator;

mod account_usage;

pub(super) use account_usage::ProviderUsageCaptureReservation;

pub(crate) type AccountSlot = (cairn_secret_store::Locator, cairn_secret_store::Expected);

pub(crate) struct SealedAccount {
    pub account: ProviderAccount<SecretRef>,
    slot: Option<AccountSlot>,
    replaced: bool,
}

impl SealedAccount {
    pub(crate) fn replaced_existing_slot(&self) -> bool {
        self.replaced
    }
}

#[derive(Debug)]
pub(crate) enum PublishFailure {
    Unpublished(String),
    Unconfirmed(String),
}

impl From<PublishFailure> for String {
    fn from(failure: PublishFailure) -> Self {
        match failure {
            PublishFailure::Unpublished(error) => error,
            PublishFailure::Unconfirmed(error) => format!(
                "Provider accounts may have changed, but the change could not be confirmed ({error}). Check Accounts before trying again."
            ),
        }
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
        let store = match self.provider_metadata() {
            Ok(store) => store?,
            Err(error) => return Some(error),
        };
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

    pub fn get_identity(&self) -> Option<RuntimeIdentity> {
        self.resolve_identity_for_project(None, None)
    }

    pub fn resolve_provider_account(
        &self,
        backend: &str,
        account_id: &str,
    ) -> Option<RuntimeIdentity> {
        self.provider_metadata()
            .ok()
            .flatten()?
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

    pub fn provider_metadata(
        &self,
    ) -> Result<Option<crate::credentials::ProviderMetadata>, String> {
        self.credential_store.metadata()
    }

    pub fn edit_provider_metadata<T>(
        &self,
        mutate: impl FnOnce(&mut crate::credentials::ProviderMetadata) -> Result<(T, bool), String>,
    ) -> Result<T, String> {
        self.credential_store.update_metadata(
            || {
                Ok(
                    cairn_core_base::identity::local::provider_metadata_from_git_config(
                        &self.config_dir,
                    ),
                )
            },
            mutate,
        )
    }

    pub(crate) fn provider_secret_backend(
        &self,
    ) -> Option<std::sync::Arc<dyn crate::credentials::AccountSecrets>> {
        self.provider_secrets
            .clone()
            .or_else(crate::credentials::account_secrets)
    }

    pub(crate) fn resolve_provider_api_key_with_access(
        &self,
        provider: ApiProvider,
        reference: &crate::credentials::SecretRef,
        purpose: &str,
        access: crate::credentials::CredentialAccess,
    ) -> Result<cairn_common::security::BrokeredSecret, crate::credentials::LoginError> {
        use crate::credentials::LoginError;
        let metadata = self
            .provider_metadata()
            .map_err(LoginError::Unavailable)?
            .ok_or("No provider accounts")?;
        let mut matches = metadata.accounts.iter().filter(|account| {
            account.api_provider == provider
                && matches!(&account.auth, ProviderAuth::ApiKey { value } if value == reference)
        });
        let account = matches
            .next()
            .ok_or("The selected provider account no longer owns its API key")?;
        if matches.next().is_some() {
            return Err("The selected API key belongs to more than one provider account".into());
        }
        let broker = self.provider_secret_backend().ok_or_else(|| {
            LoginError::Unavailable("The provider credential store is unavailable".into())
        })?;
        broker
            .resolve_with_access(
                reference,
                crate::credentials::API_KEY_FIELD,
                provider.as_str(),
                &account.id,
                purpose,
                access,
            )?
            .ok_or_else(|| {
                LoginError::Unavailable("The selected provider API key is unavailable".into())
            })
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn seed_provider_accounts(
        &self,
        accounts: Vec<ProviderAccount<String>>,
    ) -> Result<(), String> {
        let sealed = accounts
            .into_iter()
            .map(|account| {
                self.seal_provider_account(account, None)
                    .map(|sealed| sealed.account)
            })
            .collect::<Result<Vec<_>, _>>()?;
        self.edit_provider_metadata(|metadata| {
            metadata.accounts.extend(sealed);
            Ok(((), true))
        })
    }

    pub(crate) fn resolve_identity_for_project(
        &self,
        project_id: Option<&str>,
        overrides: Option<&AccountOverrides>,
    ) -> Option<RuntimeIdentity> {
        self.provider_metadata()
            .ok()
            .flatten()
            .map(|metadata| metadata.resolve(project_id, overrides))
    }

    pub(crate) fn routed_availability(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        explicit_account: Option<&str>,
        requested_model: Option<&str>,
        now: i64,
    ) -> crate::credentials::RoutedAvailability {
        use crate::credentials::RoutedAvailability;
        match self.provider_metadata() {
            Ok(Some(store)) => store.routed_availability(
                provider,
                project_id,
                explicit_account,
                requested_model,
                now,
            ),
            Ok(None) => RoutedAvailability::NoCandidates,
            Err(_) => RoutedAvailability::Unreadable,
        }
    }

    #[doc(hidden)]
    pub fn select_routed_identity(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        override_id: Option<&str>,
        excluded_account_id: Option<&str>,
        requested_model: Option<&str>,
    ) -> Option<(String, RuntimeIdentity)> {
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
    ) -> Option<(String, RuntimeIdentity)> {
        let mut store = self.provider_metadata().ok().flatten()?;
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
        store: &crate::credentials::ProviderMetadata,
        provider: RoutedProvider,
        project_id: Option<&str>,
        override_id: Option<&str>,
        excluded: Option<&str>,
        requested_model: Option<&str>,
        job_id: Option<&str>,
        now: i64,
    ) -> Option<String> {
        use cairn_models::interface::{ModelScope, Models};
        use cairn_models::supply::{rank_band, rank_band_excluding, BandCandidate};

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
        self.with_supply_metadata(Some(store), project_id, role, job_id, now, |inputs| {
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
    ) -> Option<RuntimeIdentity> {
        if provider == RoutedProvider::Agy && self.agy_profile_removal_pending(account_id) {
            return None;
        }
        let store = self.provider_metadata().ok().flatten()?;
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
            self.provider_metadata()
                .ok()
                .flatten()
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

    pub fn list_accounts(&self, project_id: Option<&str>) -> Result<Vec<AccountInfo>, String> {
        let Some(metadata) = self.provider_metadata()? else {
            return Ok(Vec::new());
        };
        Ok(metadata
            .accounts
            .iter()
            .filter(|account| {
                account.project_id.is_none() || account.project_id.as_deref() == project_id
            })
            .map(|account| metadata.account_info(account))
            .collect())
    }

    pub fn is_managed_claude_account(&self, id: &str, project_id: Option<&str>) -> bool {
        self.provider_metadata()
            .ok()
            .flatten()
            .is_some_and(|store| {
                store
                    .accounts_for_provider(ApiProvider::Anthropic, project_id)
                    .into_iter()
                    .any(|account| {
                        account.id == id
                            && matches!(account.auth, ProviderAuth::ClaudeProfile { .. })
                    })
            })
    }

    // WHY: releasing a Claude home edits provider metadata and reconciles subscriptions, so
    // `edit_provider_metadata` must never take this lock. It comes before every account lease.
    pub(crate) fn account_edit_guard(&self) -> Result<std::sync::MutexGuard<'_, ()>, String> {
        self.account_edits
            .lock()
            .map_err(|_| "Account edit lock poisoned".to_string())
    }

    pub(crate) fn with_account_leases<T, E: From<String>>(
        &self,
        accounts: &[(ApiProvider, String)],
        run: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        let mut accounts = accounts.to_vec();
        accounts
            .sort_by_key(|(provider, id)| crate::credentials::account_lease_scope(*provider, id));
        let mut run = Some(run);
        let mut outcome = None;
        let held = self.nest_account_leases(&accounts, &mut || {
            let run = run.take().ok_or("The account edit already ran")?;
            let result = run();
            let settled = match &result {
                Ok(_) => Ok(()),
                Err(_) => Err("The account edit did not finish".to_string()),
            };
            outcome = Some(result);
            settled
        });
        match (outcome, held) {
            (Some(result), _) => result,
            (None, Err(error)) => Err(error.into()),
            (None, Ok(())) => Err("The account edit did not run".to_string().into()),
        }
    }

    fn nest_account_leases(
        &self,
        accounts: &[(ApiProvider, String)],
        run: &mut dyn FnMut() -> Result<(), String>,
    ) -> Result<(), String> {
        match accounts.split_first() {
            None => run(),
            Some(((provider, id), rest)) => {
                self.subscriptions
                    .replace_login(self, *provider, id, &mut || {
                        self.nest_account_leases(rest, run)
                    })
            }
        }
    }

    pub(crate) fn seal_provider_account(
        &self,
        account: ProviderAccount<String>,
        previous: Option<&ProviderAccount<SecretRef>>,
    ) -> Result<SealedAccount, String> {
        let (locator, label) =
            crate::credentials::provider_slot(&account).map_err(|error| error.to_string())?;
        let provider = account.api_provider;
        let mut values = cairn_secret_store::SlotValue::empty();
        let account = account.try_map_secrets(|field, value| {
            values = std::mem::replace(&mut values, cairn_secret_store::SlotValue::empty())
                .with(field, zeroize::Zeroizing::new(value));
            Ok::<_, String>(())
        })?;
        let mut slot = None;
        let mut replaced = false;
        if values.field_names().next().is_some() {
            let broker = self
                .provider_secret_backend()
                .ok_or_else(|| "The provider credential store is unavailable".to_string())?;
            let provenance = crate::security::broker::store::from_this_machine(
                cairn_secret_store::Via::Settings,
            )?;
            let held = previous
                .map(|previous| self.account_slot(previous))
                .transpose()?
                .flatten();
            let written = match &held {
                Some((_, version)) => broker
                    .put_if(
                        provider.as_str(),
                        locator.clone(),
                        label,
                        values,
                        provenance,
                        version,
                    )
                    .map_err(|error| error.to_string())?
                    .ok_or("The provider account credential changed; try again")?,
                None => broker
                    .put(
                        provider.as_str(),
                        locator.clone(),
                        label,
                        values,
                        provenance,
                    )
                    .map_err(|error| error.to_string())?,
            };
            replaced = held.is_some();
            slot = Some((locator, cairn_secret_store::Expected::from(&written)));
        }
        let account = account.try_map_secrets(|_, ()| {
            slot.as_ref()
                .map(|(_, version)| version.slot_ref.clone())
                .ok_or_else(|| "The provider credential slot was not written".to_string())
        })?;
        Ok(SealedAccount {
            account,
            slot,
            replaced,
        })
    }

    // WHY: a replaced slot is still the one its account row names, so discarding it would
    // sign that account out; only a slot this seal created can be taken back.
    pub(crate) fn discard_sealed_slot(
        &self,
        slot: Option<&AccountSlot>,
        replaced: bool,
    ) -> Result<(), String> {
        match slot.filter(|_| !replaced) {
            Some(slot) => self.remove_account_slot(slot),
            None => Ok(()),
        }
    }

    pub(crate) fn discard_sealed_account(&self, sealed: &SealedAccount) -> Result<(), String> {
        self.discard_sealed_slot(sealed.slot.as_ref(), sealed.replaced)
    }

    pub(crate) fn account_slot(
        &self,
        account: &ProviderAccount<SecretRef>,
    ) -> Result<Option<AccountSlot>, String> {
        let (locator, _) =
            crate::credentials::provider_slot(account).map_err(|error| error.to_string())?;
        let mut slot_ref = None;
        account.auth.clone().try_map_secrets(|_, reference| {
            if slot_ref.as_ref().is_some_and(|known| known != &reference) {
                return Err("This provider account has inconsistent slot references".to_string());
            }
            slot_ref = Some(reference);
            Ok(())
        })?;
        let Some(slot_ref) = slot_ref else {
            return Ok(None);
        };
        let broker = self
            .provider_secret_backend()
            .ok_or("The provider credential store is unavailable")?;
        let Some(current) = broker.lookup(&locator).map_err(|error| error.to_string())? else {
            return Ok(None);
        };
        if current.slot_ref != slot_ref {
            return Err("The provider account credential changed; try again".into());
        }
        Ok(Some((
            locator,
            cairn_secret_store::Expected::from(&current),
        )))
    }

    pub(crate) fn remove_account_slot(
        &self,
        (locator, version): &AccountSlot,
    ) -> Result<(), String> {
        let removed = self
            .provider_secret_backend()
            .ok_or_else(|| "The provider credential store is unavailable".to_string())?
            .remove_if(locator, version)
            .map_err(|error| error.to_string())?;
        if !removed {
            return Err("The provider account credential changed; try again".into());
        }
        Ok(())
    }

    // WHY: metadata is renamed into place before its directory is synced, so a failed write can
    // still be visible. Only writing it again under the lease shows that it is durable.
    pub(crate) fn publish_account_rows<T>(
        &self,
        edit: impl FnOnce(&mut ProviderMetadata) -> Result<T, String>,
        landed: impl FnOnce(&ProviderMetadata) -> bool,
    ) -> Result<T, PublishFailure> {
        let mut edited = None;
        let written = self.edit_provider_metadata(|metadata| {
            edited = Some(edit(metadata)?);
            Ok(((), true))
        });
        match (written, edited) {
            (Ok(()), Some(value)) => Ok(value),
            (Ok(()), None) => Err(PublishFailure::Unpublished(
                "The account edit did not run".into(),
            )),
            (Err(error), None) => Err(PublishFailure::Unpublished(error)),
            (Err(error), Some(value)) => {
                match self.edit_provider_metadata(|metadata| {
                    let landed = landed(metadata);
                    Ok((landed, landed))
                }) {
                    Ok(true) => Ok(value),
                    Ok(false) => Err(PublishFailure::Unpublished(error)),
                    Err(_) => Err(PublishFailure::Unconfirmed(error)),
                }
            }
        }
    }

    pub(crate) fn new_account(
        api_provider: ApiProvider,
        label: String,
        auth: ProviderAuth,
        project_id: Option<String>,
    ) -> ProviderAccount<String> {
        ProviderAccount {
            id: format!("acc_{}", uuid::Uuid::new_v4()),
            label,
            api_provider,
            source: crate::credentials::AccountSource::Configured,
            auth,
            sort_order: 0,
            project_id,
            created_at: chrono::Utc::now().timestamp(),
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        }
    }

    pub(crate) fn append_account(
        metadata: &mut ProviderMetadata,
        mut account: ProviderAccount<SecretRef>,
    ) -> AccountInfo {
        account.sort_order = metadata
            .accounts
            .iter()
            .filter(|other| {
                other.api_provider == account.api_provider && other.project_id == account.project_id
            })
            .map(|other| other.sort_order)
            .max()
            .unwrap_or(-1)
            .saturating_add(1);
        let info = metadata.account_info(&account);
        metadata.accounts.push(account);
        info
    }

    pub(crate) fn unlink_account(metadata: &mut ProviderMetadata, id: &str) -> Result<(), String> {
        metadata.store.remove_account(id)?;
        metadata.subscriptions.remove(id);
        Ok(())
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
        let account = Self::new_account(api_provider, label, auth, project_id);
        let id = account.id.clone();
        let info = {
            let _edit = self.account_edit_guard()?;
            self.provider_metadata()?;
            self.with_account_leases(&[(api_provider, id.clone())], || {
                let sealed = self.seal_provider_account(account, None)?;
                self.publish_account_rows(
                    |metadata| Ok(Self::append_account(metadata, sealed.account.clone())),
                    |metadata| metadata.accounts.iter().any(|account| account.id == id),
                )
                .map_err(|failure| {
                    if matches!(failure, PublishFailure::Unpublished(_)) {
                        if let Err(error) = self.discard_sealed_account(&sealed) {
                            log::warn!(
                                "Could not discard the unused key for account {id}: {error}"
                            );
                        }
                    }
                    String::from(failure)
                })
            })?
        };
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
        use crate::credentials::AccountSource;
        use cairn_models::subscription::{SignInFailureKind, SignInRecordError, SignInTarget};

        let identity = cairn_models::codex::tokens::codex_account_identity(&auth_json)?;
        let destination = |metadata: Option<&ProviderMetadata>| {
            let project = match target {
                SignInTarget::Account(id) => metadata
                    .and_then(|metadata| metadata.accounts.iter().find(|account| account.id == *id))
                    .map(|account| account.project_id.clone())
                    .ok_or_else(|| {
                        SignInRecordError::other(format!(
                            "Account `{id}` no longer exists, so nothing was stored."
                        ))
                    })?,
                SignInTarget::New | SignInTarget::NewOrMatching => project_id.clone(),
            };
            let held = metadata.and_then(|metadata| {
                metadata.accounts.iter().find_map(|account| {
                    (account.api_provider == ApiProvider::OpenAI
                        && account.source == AccountSource::Configured
                        && account.project_id == project
                        && matches!(account.auth, ProviderAuth::OAuthToken { .. })
                        && metadata
                            .subscriptions
                            .get(&account.id)
                            .and_then(|sign_in| sign_in.chatgpt_account_id.as_deref())
                            == Some(identity.chatgpt_account_id.as_str()))
                    .then(|| account.id.clone())
                })
            });
            target
                .admits(held.as_deref())
                .map_err(|message| SignInRecordError {
                    kind: SignInFailureKind::WrongAccount,
                    message,
                })?;
            Ok::<_, SignInRecordError>((project, held))
        };
        let info = {
            let _edit = self.account_edit_guard()?;
            let _sign_in_lease = crate::credentials::lease::acquire_credential_lease(
                &self.config_dir,
                crate::credentials::CODEX_SIGN_IN_LEASE,
                crate::credentials::lease::DEFAULT_LEASE_WAIT,
            )
            .map_err(|error| error.to_string())?;
            // WHY: the browser part can end long after the pause looked for open sign-ins. A pause writes its
            // record before it takes this lease, so a save is either finished by then or refused here.
            if let Some(refusal) =
                cairn_common::installation_move::ordinary_start_refusal(&self.config_dir)
            {
                return Err(refusal.into());
            }
            let (project, held) = destination(self.provider_metadata()?.as_ref())?;
            let fresh = Self::new_account(
                ApiProvider::OpenAI,
                label.clone(),
                ProviderAuth::OAuthToken { value: auth_json },
                project.clone(),
            );
            let id = held.clone().unwrap_or_else(|| fresh.id.clone());
            let mut slot = None;
            self.with_account_leases(&[(ApiProvider::OpenAI, id.clone())], || {
                self.publish_account_rows(
                    |metadata| {
                        if destination(Some(metadata)).map_err(|error| error.message)?
                            != (project, held)
                        {
                            return Err(
                                "The destination account changed during sign-in. Try again.".into(),
                            );
                        }
                        let now = chrono::Utc::now().timestamp();
                        let index = metadata
                            .accounts
                            .iter()
                            .position(|account| account.id == id);
                        let previous = index.map(|index| metadata.accounts[index].clone());
                        let mut account = match &previous {
                            Some(previous) => ProviderAccount {
                                id: previous.id.clone(),
                                sort_order: previous.sort_order,
                                created_at: previous.created_at,
                                plan_choice: previous.plan_choice.clone(),
                                health: previous.health.clone(),
                                ..fresh
                            },
                            None => fresh,
                        };
                        account.label = identity.email.clone().unwrap_or(label);
                        account.last_used_at = Some(now);
                        account.email = identity.email.clone();
                        account.plan = identity.plan.clone();
                        if let Some(health) = account.health.as_mut() {
                            health.held.take_if(|hold| {
                                hold.kind == crate::credentials::AccountHoldKind::SignInExpired
                            });
                        }
                        let sealed = self.seal_provider_account(account, previous.as_ref())?;
                        slot = sealed.slot.map(|slot| (slot, sealed.replaced));
                        let account = sealed.account;
                        let sign_in = metadata.subscriptions.entry(id.clone()).or_default();
                        sign_in.chatgpt_account_id = Some(identity.chatgpt_account_id.clone());
                        sign_in.expired_slot = None;
                        Ok(match index {
                            Some(index) => {
                                let info = metadata.account_info(&account);
                                metadata.accounts[index] = account;
                                info
                            }
                            None => Self::append_account(metadata, account),
                        })
                    },
                    |metadata| {
                        metadata.accounts.iter().any(|account| account.id == id)
                            && metadata
                                .subscriptions
                                .get(&id)
                                .and_then(|sign_in| sign_in.chatgpt_account_id.as_deref())
                                == Some(identity.chatgpt_account_id.as_str())
                    },
                )
                .map_err(|failure| {
                    if let (PublishFailure::Unpublished(_), Some((slot, replaced))) =
                        (&failure, &slot)
                    {
                        if let Err(error) = self.discard_sealed_slot(Some(slot), *replaced) {
                            log::warn!("Could not discard the unused sign-in for {id}: {error}");
                        }
                    }
                    SignInRecordError::from(String::from(failure))
                })
            })?
        };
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
        let edit = self.account_edit_guard()?;
        let info = self.edit_provider_metadata(|metadata| {
            let index = metadata
                .accounts
                .iter()
                .position(|account| account.id == id)
                .ok_or_else(|| format!("Account not found: {id}"))?;
            let account = &mut metadata.accounts[index];
            account.plan = plan;
            if let Some(email) = &email {
                account.label.clone_from(email);
            }
            account.email = email;
            account.health = None;
            Ok((metadata.account_info(&metadata.accounts[index]), true))
        })?;
        drop(edit);
        self.clear_provider_account_usage_snapshot("claude", id);
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        self.spawn_model_catalog_refresh();
        Ok(info)
    }

    pub fn update_account(&self, id: &str, label: Option<String>) -> Result<AccountInfo, String> {
        let edit = self.account_edit_guard()?;
        let info = self.edit_provider_metadata(|metadata| {
            let changed = match label {
                Some(label) => Self::set_account_label(metadata, id, label)?,
                None => false,
            };
            let account = metadata
                .accounts
                .iter()
                .find(|account| account.id == id)
                .ok_or_else(|| format!("Account not found: {id}"))?;
            Ok((metadata.account_info(account), changed))
        })?;
        drop(edit);
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        Ok(info)
    }

    pub(crate) fn set_account_label<S>(
        store: &mut CredentialStore<S>,
        id: &str,
        label: String,
    ) -> Result<bool, String> {
        let account = store
            .accounts
            .iter_mut()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        let changed = account.label != label;
        account.label = label;
        Ok(changed)
    }

    pub fn set_account_plan(&self, id: &str, plan: Option<String>) -> Result<AccountInfo, String> {
        let info = self.edit_provider_metadata(|metadata| {
            let info = metadata.set_plan_choice(id, plan)?;
            Ok((info, true))
        })?;
        self.reconcile_subscription_periods();
        self.emit_config_changed();
        Ok(info)
    }

    pub fn remove_account(&self, id: &str) -> Result<(), String> {
        let edit = self.account_edit_guard()?;
        self.release_account_profile(id)?;
        let metadata = self.provider_metadata()?.ok_or("No provider accounts")?;
        let api_provider = metadata
            .accounts
            .iter()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?
            .api_provider;
        self.with_account_leases(&[(api_provider, id.to_owned())], || {
            self.publish_account_rows(
                |metadata| {
                    let account = metadata
                        .accounts
                        .iter()
                        .find(|account| account.id == id && account.api_provider == api_provider)
                        .ok_or_else(|| format!("Account not found: {id}"))?;
                    let slot = self.account_slot(account)?;
                    Self::unlink_account(metadata, id)?;
                    slot.map_or(Ok(()), |slot| self.remove_account_slot(&slot))
                },
                |metadata| !metadata.accounts.iter().any(|account| account.id == id),
            )
            .map_err(String::from)
        })?;
        drop(edit);
        self.account_changes_committed(&[id.to_owned()]);
        Ok(())
    }

    pub(crate) fn release_account_profile(&self, id: &str) -> Result<(), String> {
        let metadata = self.provider_metadata()?.ok_or("No provider accounts")?;
        let account = metadata
            .accounts
            .iter()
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
        let edit = self.account_edit_guard()?;
        self.edit_provider_metadata(|store| {
            Self::set_account_order(store, api_provider, ordered_ids);
            Ok(((), true))
        })?;
        drop(edit);
        self.emit_config_changed();
        Ok(())
    }

    pub(crate) fn set_account_order<S>(
        store: &mut CredentialStore<S>,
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
        self.provider_metadata()
            .ok()
            .flatten()
            .map(|metadata| metadata.store.retired_logins)
            .unwrap_or_default()
    }

    pub fn dismiss_retired_logins(&self) -> Result<(), String> {
        self.edit_provider_metadata(|store| {
            store.retired_logins.clear();
            Ok(((), true))
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub fn list_git_identities(&self) -> Vec<GitIdentity> {
        self.provider_metadata()
            .ok()
            .flatten()
            .map(|metadata| metadata.store.git_identities)
            .unwrap_or_default()
    }

    pub fn add_git_identity(
        &self,
        label: String,
        name: String,
        email: String,
    ) -> Result<GitIdentity, String> {
        let result = self.edit_provider_metadata(|store| {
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
            Ok((result, true))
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
        let result = self.edit_provider_metadata(|store| {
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
            Ok((result, true))
        })?;
        self.emit_config_changed();
        Ok(result)
    }

    pub fn remove_git_identity(&self, id: &str) -> Result<(), String> {
        self.edit_provider_metadata(|store| {
            let initial_len = store.git_identities.len();
            store.git_identities.retain(|g| g.id != id);

            if store.git_identities.len() == initial_len {
                return Err(format!("Git identity not found: {}", id));
            }
            Ok(((), true))
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub fn reorder_git_identities(&self, ordered_ids: &[String]) -> Result<(), String> {
        self.edit_provider_metadata(|store| {
            for (idx, id) in ordered_ids.iter().enumerate() {
                if let Some(gi) = store.git_identities.iter_mut().find(|g| g.id == *id) {
                    gi.sort_order = idx as i32;
                }
            }
            Ok(((), true))
        })?;
        self.emit_config_changed();
        Ok(())
    }

    pub fn get_project_overrides(&self, project_id: &str) -> Option<AccountOverrides> {
        self.provider_metadata()
            .ok()
            .flatten()
            .and_then(|store| store.project_overrides.get(project_id).cloned())
    }

    pub fn set_project_overrides(
        &self,
        project_id: &str,
        overrides: Option<AccountOverrides>,
    ) -> Result<(), String> {
        self.edit_provider_metadata(|store| {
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
            Ok(((), true))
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

    fn account_secrets(
        &self,
    ) -> Option<std::sync::Arc<dyn cairn_models::accounts::AccountSecrets>> {
        self.provider_secret_backend()
    }

    fn credential_provenance(
        &self,
        via: cairn_models::accounts::Via,
    ) -> Result<cairn_models::accounts::Provenance, String> {
        crate::security::broker::store::from_this_machine(via)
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

    fn sign_in_may_complete(
        &self,
        sign_in_ref: &str,
    ) -> Result<cairn_models::subscription::CompletionHold, String> {
        let orch = self.clone();
        let sign_in_ref = sign_in_ref.to_string();
        cairn_core_base::storage::run_db_blocking(move || async move {
            orch.sign_in_device_may_finish(&sign_in_ref).await
        })
        .map(cairn_models::subscription::CompletionHold::new)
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing;
