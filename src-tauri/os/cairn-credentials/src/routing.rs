use std::borrow::Cow;

use cairn_secret_store::SecretRef;

use crate::{
    AccountHoldKind, CredentialStore, ProviderAccount, ProviderAccountHealth, ProviderAuth,
    ProviderMetadata, RejectionCause, RoutedAccountDiagnostic, RoutedAvailability, RoutedProvider,
    SignInExpiry,
};

trait RoutedSelection {
    type Secret;

    fn store(&self) -> &CredentialStore<Self::Secret>;

    fn sign_in_expiry(&self, account: &ProviderAccount<Self::Secret>) -> Option<SignInExpiry>;

    fn health<'a>(
        &self,
        account: &'a ProviderAccount<Self::Secret>,
    ) -> Option<Cow<'a, ProviderAccountHealth>>;

    fn lapsed_sign_in(
        &self,
        account: &ProviderAccount<Self::Secret>,
        now: i64,
    ) -> Option<SignInExpiry> {
        self.sign_in_expiry(account)
            .filter(|expiry| expiry.is_lapsed(now))
    }

    fn is_available(
        &self,
        account: &ProviderAccount<Self::Secret>,
        requested_model: Option<&str>,
        now: i64,
    ) -> bool {
        self.lapsed_sign_in(account, now).is_none()
            && !account.signed_in_elsewhere()
            && self
                .health(account)
                .is_none_or(|health| health.held.is_none())
            && !account.quota_blocks_model(requested_model, now)
    }

    fn candidates(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        explicit_id: Option<&str>,
    ) -> Vec<&ProviderAccount<Self::Secret>> {
        let mut accounts = self
            .store()
            .accounts_for_provider(provider.api_provider(), project_id);
        accounts.retain(|account| {
            explicit_id.map_or_else(|| provider.routes(&account.auth), |id| account.id == id)
                && account.serves_backend(provider.backend())
                && profile_is_on_this_machine(provider, account)
        });
        accounts
    }

    fn eligible(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        explicit_id: Option<&str>,
        excluded_id: Option<&str>,
        requested_model: Option<&str>,
        now: i64,
    ) -> Vec<&ProviderAccount<Self::Secret>> {
        let explicit_id =
            explicit_id.or_else(|| self.store().routed_project_override(provider, project_id));
        let mut accounts = self.candidates(provider, project_id, explicit_id);
        accounts.retain(|account| {
            excluded_id != Some(account.id.as_str())
                && self.is_available(account, requested_model, now)
        });
        accounts
    }

    fn api_key_fallback(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        excluded_id: Option<&str>,
        requested_model: Option<&str>,
        now: i64,
    ) -> Option<&ProviderAccount<Self::Secret>> {
        if provider == RoutedProvider::Agy
            || self
                .store()
                .routed_project_override(provider, project_id)
                .is_some()
        {
            return None;
        }
        self.store()
            .accounts_for_provider(provider.api_provider(), project_id)
            .into_iter()
            .find(|account| {
                matches!(account.auth, ProviderAuth::ApiKey { .. })
                    && account.serves_backend(provider.backend())
                    && excluded_id != Some(account.id.as_str())
                    && self.is_available(account, requested_model, now)
            })
    }

    fn availability(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        explicit_id: Option<&str>,
        excluded_id: Option<&str>,
        requested_model: Option<&str>,
        now: i64,
    ) -> RoutedAvailability {
        let explicit_id =
            explicit_id.or_else(|| self.store().routed_project_override(provider, project_id));
        let mut candidates = self.candidates(provider, project_id, explicit_id);
        candidates.retain(|account| excluded_id != Some(account.id.as_str()));
        if candidates.is_empty() {
            return RoutedAvailability::NoCandidates;
        }
        let earliest = candidates
            .into_iter()
            .filter_map(|account| {
                if self.lapsed_sign_in(account, now).is_some() {
                    return None;
                }
                let at = match self.health(account) {
                    Some(health) => health.available_at(requested_model, now)?,
                    None => now,
                };
                Some((at, account))
            })
            .min_by_key(|(at, account)| (*at, account.sort_order));
        match earliest {
            Some((at, account)) if at <= now => RoutedAvailability::Now(account.id.clone()),
            Some((at, account)) => RoutedAvailability::At(at, account.id.clone()),
            None => RoutedAvailability::Unknown,
        }
    }

    fn unavailable(
        &self,
        account: &ProviderAccount<Self::Secret>,
        requested_model: Option<&str>,
        now: i64,
    ) -> Option<(RejectionCause, String)> {
        let signed_in_as = account.email.as_deref().unwrap_or(&account.label);
        if let Some(expiry) = self.lapsed_sign_in(account, now) {
            return Some((
                RejectionCause::SignedOut,
                expiry.describe_lapse(signed_in_as),
            ));
        }
        let health = self.health(account)?;
        if let Some(hold) = &health.held {
            return Some((
                RejectionCause::Held,
                format!(
                    "{} since {} ({}). {}",
                    hold.kind.summary(),
                    hold.since,
                    hold.detail,
                    hold.kind
                        .operator_action(signed_in_as)
                        .trim_end_matches('.')
                ),
            ));
        }
        if health.is_blocked(now) {
            return Some((
                RejectionCause::Blocked,
                format!(
                    "provider block remains active until {}",
                    health.blocked_until.unwrap_or(now)
                ),
            ));
        }
        health
            .live_headroom(requested_model, now)
            .is_some_and(|headroom| headroom <= 0.0)
            .then(|| {
                (
                    RejectionCause::NoHeadroom,
                    format!(
                        "no current headroom for {}",
                        requested_model.unwrap_or("the requested model")
                    ),
                )
            })
    }

    fn diagnostics(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
        override_id: Option<&str>,
        excluded_id: Option<&str>,
        requested_model: Option<&str>,
        now: i64,
    ) -> Vec<RoutedAccountDiagnostic> {
        self.store()
            .accounts
            .iter()
            .filter(|account| account.api_provider == provider.api_provider())
            .map(|account| {
                let (cause, rejection) =
                    outside_request(account, provider, project_id, override_id, excluded_id)
                        .or_else(|| self.unavailable(account, requested_model, now))
                        .unzip();
                let health = account.health.as_ref();
                RoutedAccountDiagnostic {
                    account_id: account.id.clone(),
                    auth_type: account.auth.auth_type_label().to_string(),
                    project_id: account.project_id.clone(),
                    compatible_backends: account.compatible_backends(),
                    blocked_until: health.and_then(|health| health.blocked_until),
                    live_windows: health
                        .map(|health| {
                            health
                                .windows
                                .iter()
                                .filter(|window| window.resets_at.is_none_or(|reset| reset > now))
                                .cloned()
                                .collect()
                        })
                        .unwrap_or_default(),
                    rejection,
                    cause,
                }
            })
            .collect()
    }
}

fn outside_request<S>(
    account: &ProviderAccount<S>,
    provider: RoutedProvider,
    project_id: Option<&str>,
    override_id: Option<&str>,
    excluded_id: Option<&str>,
) -> Option<(RejectionCause, String)> {
    let backend = provider.backend();
    let in_scope = account.project_id.is_none()
        || project_id.is_some_and(|id| account.project_id.as_deref() == Some(id));
    if !in_scope {
        Some((
            RejectionCause::OutOfScope,
            "project scope does not include this project".to_string(),
        ))
    } else if override_id.is_some_and(|id| id != account.id) {
        Some((
            RejectionCause::OtherAccountSelected,
            "a different account is explicitly selected for this project".to_string(),
        ))
    } else if excluded_id == Some(account.id.as_str()) {
        Some((
            RejectionCause::Excluded,
            "account was excluded from this selection attempt".to_string(),
        ))
    } else if override_id.is_none() && !provider.routes(&account.auth) {
        Some((
            RejectionCause::NotRoutable,
            format!(
                "auth type '{}' is not a routable subscription profile",
                account.auth.auth_type_label()
            ),
        ))
    } else if !account.serves_backend(backend) {
        Some((
            RejectionCause::IncompatibleBackend,
            format!("account is not compatible with backend '{backend}'"),
        ))
    } else {
        None
    }
}

fn profile_is_on_this_machine<S>(provider: RoutedProvider, account: &ProviderAccount<S>) -> bool {
    provider != RoutedProvider::Agy
        || (cfg!(any(target_os = "macos", target_os = "linux"))
            && !account.signed_in_elsewhere()
            && cairn_common::paths::resolve_agy_profile_home(&account.id).is_ok())
}

impl RoutedSelection for CredentialStore {
    type Secret = String;

    fn store(&self) -> &CredentialStore {
        self
    }

    fn sign_in_expiry(&self, account: &ProviderAccount) -> Option<SignInExpiry> {
        account.sign_in_expiry()
    }

    fn health<'a>(&self, account: &'a ProviderAccount) -> Option<Cow<'a, ProviderAccountHealth>> {
        account.health.as_ref().map(Cow::Borrowed)
    }
}

impl ProviderMetadata {
    pub fn holds_a_replaced_login(&self, account: &ProviderAccount<SecretRef>) -> bool {
        let current = match &account.auth {
            ProviderAuth::ClaudeProfile { oauth } => oauth.as_ref(),
            ProviderAuth::OAuthToken { value } => Some(value),
            _ => None,
        };
        let refused = self
            .subscriptions
            .get(&account.id)
            .and_then(|subscription| subscription.expired_slot.as_ref())
            .map(|version| &version.slot_ref);
        current
            .zip(refused)
            .is_some_and(|(current, refused)| current != refused)
    }
}

impl RoutedSelection for ProviderMetadata {
    type Secret = SecretRef;

    fn store(&self) -> &CredentialStore<SecretRef> {
        &self.store
    }

    fn sign_in_expiry(&self, account: &ProviderAccount<SecretRef>) -> Option<SignInExpiry> {
        self.subscriptions.get(&account.id)?.sign_in_expiry
    }

    // WHY: metadata names a slot but not its current generation, so only a hold on a different
    // slot is known to be over. One on the same slot stands until renewal compares generations.
    fn health<'a>(
        &self,
        account: &'a ProviderAccount<SecretRef>,
    ) -> Option<Cow<'a, ProviderAccountHealth>> {
        let health = account.health.as_ref()?;
        let sign_in_expired = health
            .held
            .as_ref()
            .is_some_and(|hold| hold.kind == AccountHoldKind::SignInExpired);
        if sign_in_expired && self.holds_a_replaced_login(account) {
            return Some(Cow::Owned(ProviderAccountHealth {
                held: None,
                ..health.clone()
            }));
        }
        Some(Cow::Borrowed(health))
    }
}

macro_rules! routed_selection_methods {
    ($owner:ty, $secret:ty) => {
        impl $owner {
            pub fn has_routed_accounts(
                &self,
                provider: RoutedProvider,
                project_id: Option<&str>,
            ) -> bool {
                self.routes_any(provider, project_id)
            }

            pub fn routes_any(&self, provider: RoutedProvider, project_id: Option<&str>) -> bool {
                !self.candidates(provider, project_id, None).is_empty()
            }

            pub fn eligible_routed_accounts(
                &self,
                provider: RoutedProvider,
                project_id: Option<&str>,
                explicit_id: Option<&str>,
                excluded_id: Option<&str>,
                requested_model: Option<&str>,
                now: i64,
            ) -> Vec<&ProviderAccount<$secret>> {
                self.eligible(
                    provider,
                    project_id,
                    explicit_id,
                    excluded_id,
                    requested_model,
                    now,
                )
            }

            pub fn routed_account_is_available(
                &self,
                provider: RoutedProvider,
                project_id: Option<&str>,
                account_id: &str,
                requested_model: Option<&str>,
                now: i64,
            ) -> bool {
                self.candidates(provider, project_id, None)
                    .into_iter()
                    .any(|account| {
                        account.id == account_id && self.is_available(account, requested_model, now)
                    })
            }

            pub fn eligible_routed_api_key_fallback(
                &self,
                provider: RoutedProvider,
                project_id: Option<&str>,
                excluded_id: Option<&str>,
                requested_model: Option<&str>,
                now: i64,
            ) -> Option<&ProviderAccount<$secret>> {
                self.api_key_fallback(provider, project_id, excluded_id, requested_model, now)
            }

            pub fn routed_availability(
                &self,
                provider: RoutedProvider,
                project_id: Option<&str>,
                explicit_account: Option<&str>,
                requested_model: Option<&str>,
                now: i64,
            ) -> RoutedAvailability {
                self.availability(
                    provider,
                    project_id,
                    explicit_account,
                    None,
                    requested_model,
                    now,
                )
            }

            pub fn routed_availability_excluding(
                &self,
                provider: RoutedProvider,
                project_id: Option<&str>,
                explicit_account: Option<&str>,
                excluded_id: Option<&str>,
                requested_model: Option<&str>,
                now: i64,
            ) -> RoutedAvailability {
                self.availability(
                    provider,
                    project_id,
                    explicit_account,
                    excluded_id,
                    requested_model,
                    now,
                )
            }

            pub fn routed_account_diagnostics(
                &self,
                provider: RoutedProvider,
                project_id: Option<&str>,
                override_id: Option<&str>,
                excluded_id: Option<&str>,
                requested_model: Option<&str>,
                now: i64,
            ) -> Vec<RoutedAccountDiagnostic> {
                self.diagnostics(
                    provider,
                    project_id,
                    override_id,
                    excluded_id,
                    requested_model,
                    now,
                )
            }
        }
    };
}

routed_selection_methods!(CredentialStore, String);
routed_selection_methods!(ProviderMetadata, SecretRef);

#[cfg(test)]
mod tests;
