use std::sync::{Arc, OnceLock};

use cairn_common::security::BrokeredSecret;
use cairn_secret_store::{
    Locator, Provenance, SecretRef, SlotMeta, SlotValue, StoreError, Unavailable,
};

pub trait AccountSecrets: Send + Sync {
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
}

static INSTALLED: OnceLock<Arc<dyn AccountSecrets>> = OnceLock::new();

pub fn install_account_secrets(secrets: Arc<dyn AccountSecrets>) -> bool {
    INSTALLED.set(secrets).is_ok()
}

pub fn account_secrets() -> Option<Arc<dyn AccountSecrets>> {
    INSTALLED.get().cloned()
}
