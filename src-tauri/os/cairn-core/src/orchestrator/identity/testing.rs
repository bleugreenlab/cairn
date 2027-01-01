use super::*;
use crate::credentials::{CredentialAccess, LoginError};

pub struct SealedAccount {
    pub account: ProviderAccount<SecretRef>,
    sealed: super::SealedAccount,
}

impl SealedAccount {
    pub fn slot_ref(&self) -> SecretRef {
        self.sealed
            .slot
            .as_ref()
            .expect("the seal wrote a slot")
            .1
            .slot_ref
            .clone()
    }
}

#[derive(Debug)]
pub enum PublishFailure {
    Unpublished(String),
    Unconfirmed(String),
}

impl From<super::PublishFailure> for PublishFailure {
    fn from(failure: super::PublishFailure) -> Self {
        match failure {
            super::PublishFailure::Unpublished(error) => Self::Unpublished(error),
            super::PublishFailure::Unconfirmed(error) => Self::Unconfirmed(error),
        }
    }
}

pub fn new_account(
    api_provider: ApiProvider,
    label: String,
    auth: ProviderAuth,
    project_id: Option<String>,
) -> ProviderAccount<String> {
    Orchestrator::new_account(api_provider, label, auth, project_id)
}

pub fn append_account(
    metadata: &mut ProviderMetadata,
    account: ProviderAccount<SecretRef>,
) -> AccountInfo {
    Orchestrator::append_account(metadata, account)
}

pub fn resolve_provider_api_key_with_access(
    orch: &Orchestrator,
    provider: ApiProvider,
    reference: &SecretRef,
    purpose: &str,
    access: CredentialAccess,
) -> Result<cairn_common::security::BrokeredSecret, LoginError> {
    orch.resolve_provider_api_key_with_access(provider, reference, purpose, access)
}

pub fn seal_provider_account(
    orch: &Orchestrator,
    account: ProviderAccount<String>,
    previous: Option<&ProviderAccount<SecretRef>>,
) -> Result<SealedAccount, String> {
    orch.seal_provider_account(account, previous)
        .map(|sealed| SealedAccount {
            account: sealed.account.clone(),
            sealed,
        })
}

pub fn discard_sealed_account(orch: &Orchestrator, sealed: &SealedAccount) -> Result<(), String> {
    orch.discard_sealed_account(&sealed.sealed)
}

pub fn account_slot(
    orch: &Orchestrator,
    account: &ProviderAccount<SecretRef>,
) -> Result<Option<(cairn_secret_store::Locator, cairn_secret_store::Expected)>, String> {
    orch.account_slot(account)
}

pub fn publish_account_rows<T>(
    orch: &Orchestrator,
    edit: impl FnOnce(&mut ProviderMetadata) -> Result<T, String>,
    landed: impl FnOnce(&ProviderMetadata) -> bool,
) -> Result<T, PublishFailure> {
    Ok(orch.publish_account_rows(edit, landed)?)
}

pub fn account_edit_guard(orch: &Orchestrator) -> Result<std::sync::MutexGuard<'_, ()>, String> {
    orch.account_edit_guard()
}

pub fn with_account_leases<T, E: From<String>>(
    orch: &Orchestrator,
    accounts: &[(ApiProvider, String)],
    run: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    orch.with_account_leases(accounts, run)
}

#[allow(clippy::too_many_arguments)]
pub fn costed_routed_account(
    orch: &Orchestrator,
    store: &ProviderMetadata,
    provider: RoutedProvider,
    project_id: Option<&str>,
    override_id: Option<&str>,
    excluded: Option<&str>,
    requested_model: Option<&str>,
    job_id: Option<&str>,
    now: i64,
) -> Option<String> {
    orch.costed_routed_account(
        store,
        provider,
        project_id,
        override_id,
        excluded,
        requested_model,
        job_id,
        now,
    )
}
