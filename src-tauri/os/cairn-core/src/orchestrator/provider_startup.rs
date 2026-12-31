use std::sync::{Mutex, PoisonError};

use tokio::sync::watch;

use super::Orchestrator;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum ProviderReadiness {
    #[default]
    Unavailable,
    Accounts,
    Logins,
}

#[derive(Default)]
pub(super) struct ProviderStartup {
    progress: Mutex<Progress>,
    readiness: watch::Sender<ProviderReadiness>,
}

#[derive(Default)]
struct Progress {
    settled: bool,
    reached: Option<ProviderReadiness>,
}

impl Orchestrator {
    pub fn provider_readiness(&self) -> watch::Receiver<ProviderReadiness> {
        self.provider_startup.readiness.subscribe()
    }

    #[doc(hidden)]
    pub fn reconcile_provider_settings(&self) {
        self.settle_provider_settings(&mut self.provider_progress());
    }

    #[doc(hidden)]
    pub fn advance_provider_startup(&self, logins_readable: bool) {
        let mut progress = self.provider_progress();
        let readiness = match (self.provider_metadata(), logins_readable) {
            (Err(_), _) => ProviderReadiness::Unavailable,
            (Ok(_), false) => ProviderReadiness::Accounts,
            (Ok(_), true) => ProviderReadiness::Logins,
        };
        self.settle_provider_settings(&mut progress);
        let gained = progress.reached.is_none_or(|reached| readiness > reached);
        progress.reached = Some(readiness);
        if gained {
            if readiness >= ProviderReadiness::Accounts {
                self.reconcile_subscription_periods();
            }
            if readiness == ProviderReadiness::Logins {
                self.recover_agy_profiles_once_readable();
                self.migrate_claude_homes();
            }
            self.discover_startup_models(readiness);
            self.emit_config_changed();
        }
        let mut improved = false;
        self.provider_startup.readiness.send_if_modified(|current| {
            let before = std::mem::replace(current, readiness);
            improved = readiness > before;
            before != readiness
        });
        if improved {
            self.supply_changed().notify_one();
        }
    }

    #[doc(hidden)]
    pub fn sign_ins_unavailable(&self, backend: &str, account_id: Option<&str>) -> Option<String> {
        use crate::credentials::{CredentialAccess, ProviderAuth};
        let metadata = match self.provider_metadata() {
            Ok(metadata) => metadata?,
            Err(reason) => return Some(reason),
        };
        let mut unavailable = None;
        for account in &metadata.accounts {
            if !account.serves_backend(backend) || account_id.is_some_and(|id| id != account.id) {
                continue;
            }
            if matches!(account.auth, ProviderAuth::AgyProfile { .. })
                && !account.signed_in_elsewhere()
            {
                match crate::backends::agy::sealed_login_unavailable(&account.id) {
                    None => return None,
                    reason => unavailable = reason,
                }
                continue;
            }
            let mut sealed = false;
            let _ = account.auth.clone().try_map_secrets(|_, _| {
                sealed = true;
                Ok::<_, std::convert::Infallible>(())
            });
            if !sealed {
                return None;
            }
            let Some(secrets) = self.provider_secret_backend() else {
                return Some("The provider credential store is unavailable".into());
            };
            // WHY: nobody asked for this check, so it must not raise a keychain prompt.
            let read = account.resolve_brokered_auth_with_access(
                &*secrets,
                "sign-in availability",
                CredentialAccess::NoPrompt,
            );
            match read {
                Ok(_) => return None,
                Err(reason) => unavailable = Some(reason.to_string()),
            }
        }
        unavailable
    }

    fn provider_progress(&self) -> std::sync::MutexGuard<'_, Progress> {
        self.provider_startup
            .progress
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    // WHY: until the installed providers are recorded, every shipped provider reads as installed,
    // and the model conversion never repeats what it saved.
    fn settle_provider_settings(&self, progress: &mut Progress) {
        if progress.settled || self.provider_metadata().is_err() {
            return;
        }
        if let Err(error) = self.migrate_enabled_providers() {
            log::warn!("could not record installed providers: {error}");
            return;
        }
        match self.migrate_models() {
            Ok(_) => progress.settled = true,
            Err(error) => log::warn!("could not convert model tiers to pools: {error}"),
        }
    }

    fn discover_startup_models(&self, readiness: ProviderReadiness) {
        if readiness == ProviderReadiness::Unavailable && !self.installed_providers_recorded() {
            self.spawn_provider_model_catalog_refresh(vec![
                crate::backends::inference::INFERENCE_BACKEND_KEY.to_string(),
            ]);
        } else {
            self.spawn_model_catalog_refresh();
        }
    }

    fn installed_providers_recorded(&self) -> bool {
        crate::config::settings::load_settings_file(&self.config_dir)
            .ok()
            .and_then(|file| serde_json::to_value(file).ok())
            .is_some_and(|file| file.get("enabledProviders").is_some())
    }

    fn recover_agy_profiles_once_readable(&self) {
        if self.agy_routing_recovered() {
            return;
        }
        let recover = self.clone();
        self.spawn_detached(async move { recover.recover_agy_startup().await });
    }

    pub(super) async fn recover_agy_startup(&self) {
        match self.recover_agy_profiles().await {
            Ok(()) => self.spawn_agy_usage_refresh(),
            Err(error) => log::warn!("Could not recover Antigravity profile operations: {error}"),
        }
    }
}
