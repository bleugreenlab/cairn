use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use cairn_common::security::BrokeredSecret;
use cairn_secret_store::{
    CredentialAccess, Expected, Locator, Provenance, SecretRef, SlotMeta, SlotValue, StoreError,
    Unavailable,
};

pub type AccountSlotSnapshot = (Expected, BTreeMap<String, BrokeredSecret>);

pub trait AccountSecrets: Send + Sync {
    fn open_without_prompting(&self) -> Result<(), Unavailable>;

    fn resolve(
        &self,
        slot: &SecretRef,
        field: &str,
        provider: &str,
        account_id: &str,
        purpose: &str,
    ) -> Result<Option<BrokeredSecret>, Unavailable>;

    fn put(
        &self,
        provider: &str,
        locator: Locator,
        label: String,
        value: SlotValue,
        provenance: Provenance,
    ) -> Result<SlotMeta, StoreError>;

    fn read_slot(
        &self,
        slot: &SecretRef,
        fields: &[&str],
        provider: &str,
        account_id: &str,
        purpose: &str,
    ) -> Result<Option<AccountSlotSnapshot>, Unavailable>;

    fn read_slot_with_access(
        &self,
        slot: &SecretRef,
        fields: &[&str],
        provider: &str,
        account_id: &str,
        purpose: &str,
        access: CredentialAccess,
    ) -> Result<Option<AccountSlotSnapshot>, Unavailable> {
        match access {
            CredentialAccess::PromptAllowed => {
                self.read_slot(slot, fields, provider, account_id, purpose)
            }
            CredentialAccess::NoPrompt => Err(Unavailable::new(
                "these account secrets cannot be read without possibly prompting",
            )),
        }
    }

    fn resolve_with_access(
        &self,
        slot: &SecretRef,
        field: &str,
        provider: &str,
        account_id: &str,
        purpose: &str,
        access: CredentialAccess,
    ) -> Result<Option<BrokeredSecret>, Unavailable> {
        Ok(self
            .read_slot_with_access(slot, &[field], provider, account_id, purpose, access)?
            .and_then(|(_, mut values)| values.remove(field)))
    }

    fn lookup(&self, _locator: &Locator) -> Result<Option<SlotMeta>, Unavailable> {
        Err(Unavailable::new(
            "these account secrets cannot be looked up",
        ))
    }

    fn ready_to_replace(&self, locator: &Locator, expected: &Expected) -> Result<bool, StoreError>;

    fn put_if(
        &self,
        provider: &str,
        locator: Locator,
        label: String,
        value: SlotValue,
        provenance: Provenance,
        expected: &Expected,
    ) -> Result<Option<SlotMeta>, StoreError>;

    fn remove_if(&self, locator: &Locator, expected: &Expected) -> Result<bool, StoreError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginError {
    Unavailable(String),
    Other(String),
}

impl std::fmt::Display for LoginError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable(reason) | Self::Other(reason) => f.write_str(reason),
        }
    }
}

impl From<Unavailable> for LoginError {
    fn from(unavailable: Unavailable) -> Self {
        Self::Unavailable(unavailable.to_string())
    }
}

impl From<String> for LoginError {
    fn from(reason: String) -> Self {
        Self::Other(reason)
    }
}

impl From<&str> for LoginError {
    fn from(reason: &str) -> Self {
        Self::Other(reason.to_string())
    }
}

impl From<LoginError> for String {
    fn from(error: LoginError) -> Self {
        error.to_string()
    }
}

static INSTALLED: OnceLock<Arc<dyn AccountSecrets>> = OnceLock::new();

pub fn install_account_secrets(secrets: Arc<dyn AccountSecrets>) -> bool {
    INSTALLED.set(secrets).is_ok()
}

pub fn account_secrets() -> Option<Arc<dyn AccountSecrets>> {
    INSTALLED.get().cloned()
}
