//! The value-store interface the broker is written against.
//!
//! [`crate::SealedFileStore`] is its only implementation. An external vault
//! (OpenBao KV v2 is the likely first) can implement it later without the
//! broker or the slot vocabulary changing.

use crate::model::{
    Family, Locator, Presence, Scope, SecretRef, SlotMeta, SlotValue, SlotWrite, StoreError,
    Unavailable,
};
use crate::store::StoreState;

/// A capability to read plaintext.
///
/// Anyone can name the type; constructing one is what a structural test
/// counts. Cairn constructs exactly one, in `cairn-core`'s
/// `security/broker.rs`, which registers every value it unseals with the
/// scrubbing registry before returning it. A second construction site would be
/// a second place a stored credential becomes unregistered plaintext.
pub struct BrokerKey {
    _private: (),
}

impl BrokerKey {
    // No `Default`: a second spelling of construction is one the structural
    // count would have to know about.
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self { _private: () }
    }
}

/// A slot's metadata and its plaintext.
pub struct Unsealed {
    pub meta: SlotMeta,
    pub value: SlotValue,
}

pub trait SecretBackend: Send + Sync {
    fn state(&self) -> StoreState;

    fn lookup(&self, locator: &Locator) -> Result<Option<SlotMeta>, Unavailable>;

    fn lookup_ref(&self, slot: &SecretRef) -> Result<Option<SlotMeta>, Unavailable>;

    /// Every slot of a family, in one scope or in all of them.
    fn list(&self, family: Family, scope: Option<&Scope>) -> Result<Vec<SlotMeta>, Unavailable>;

    /// Whether a readable value sits at `locator`, from metadata alone. A slot
    /// awaiting re-entry is unavailable, not absent.
    fn presence(&self, locator: &Locator) -> Result<Presence, Unavailable>;

    /// A witness group's generation, `0` if no write has named it.
    fn group_generation(&self, group: &str) -> Result<u64, Unavailable>;

    /// A slot's plaintext. See [`BrokerKey`].
    fn unseal_slot(
        &self,
        key: &BrokerKey,
        slot: &SecretRef,
    ) -> Result<Option<Unsealed>, Unavailable>;

    /// Create or rotate a slot, bumping each named witness group in the same
    /// atomic write.
    fn put(&self, write: SlotWrite, groups: &[&str]) -> Result<SlotMeta, StoreError>;

    /// Remove a slot, bumping each named witness group in the same write.
    /// Answers whether a slot was there.
    fn delete(&self, locator: &Locator, groups: &[&str]) -> Result<bool, StoreError>;
}
