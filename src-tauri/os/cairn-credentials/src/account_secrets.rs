//! How provider account credentials reach the secret store from below the
//! broker.
//!
//! This crate, and the model crates above it, read and refresh provider
//! credentials but sit below `cairn-core`, where the broker lives. They reach a
//! stored credential only through [`AccountSecrets`], which the broker
//! implements and the orchestrator installs at startup. What comes back is a
//! [`BrokeredSecret`], already registered for scrubbing, never a `String`.

use std::sync::{Arc, OnceLock};

use cairn_common::security::BrokeredSecret;
use cairn_secret_store::{
    Locator, Provenance, SecretRef, SlotMeta, SlotValue, StoreError, Unavailable,
};

/// Resolve and store provider account credentials through the broker.
pub trait AccountSecrets: Send + Sync {
    /// One field of an account's stored credential, registered for scrubbing
    /// under `provider`/`account_id` before it is returned. `purpose` is audit
    /// metadata and decides nothing.
    fn resolve(
        &self,
        slot: &SecretRef,
        field: &str,
        provider: &str,
        account_id: &str,
        purpose: &str,
    ) -> Result<Option<BrokeredSecret>, Unavailable>;

    /// Store (or rotate) an account's credential at `locator`, registering
    /// each field under `provider` before it is sealed.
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

/// Install the process's resolver. The first installation wins and later ones
/// are refused, so nothing can swap the broker out from under a running
/// process. Answers whether this call installed it.
pub fn install_account_secrets(secrets: Arc<dyn AccountSecrets>) -> bool {
    INSTALLED.set(secrets).is_ok()
}

/// The installed resolver, or `None` in a process that has no broker (a test
/// host, an example). A caller with none must treat a stored credential as
/// unavailable, never fall back to another source.
pub fn account_secrets() -> Option<Arc<dyn AccountSecrets>> {
    INSTALLED.get().cloned()
}
