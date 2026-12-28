use crate::model::{
    Expected, Family, GroupGeneration, Locator, Presence, Scope, SecretRef, SlotMeta, SlotValue,
    SlotWrite, StoreError, Unavailable,
};
use crate::store::StoreState;

pub struct BrokerKey {
    _private: (),
}

impl BrokerKey {
    #[allow(
        clippy::new_without_default,
        reason = "a Default impl would be a second BrokerKey construction site the broker's structural count does not see"
    )]
    pub fn new() -> Self {
        Self { _private: () }
    }
}

pub struct Unsealed {
    pub meta: SlotMeta,
    pub value: SlotValue,
}

pub trait SecretBackend: Send + Sync {
    fn state(&self) -> StoreState;

    fn lookup(&self, locator: &Locator) -> Result<Option<SlotMeta>, Unavailable>;

    fn lookup_ref(&self, slot: &SecretRef) -> Result<Option<SlotMeta>, Unavailable>;

    fn list(&self, family: Family, scope: Option<&Scope>) -> Result<Vec<SlotMeta>, Unavailable>;

    fn presence(&self, locator: &Locator) -> Result<Presence, Unavailable>;

    fn group_generation(&self, group: &str) -> Result<Option<GroupGeneration>, Unavailable>;

    fn ensure_group(&self, group: &str) -> Result<GroupGeneration, StoreError>;

    fn unseal_slot(
        &self,
        key: &BrokerKey,
        slot: &SecretRef,
    ) -> Result<Option<Unsealed>, Unavailable>;

    fn put(&self, write: SlotWrite, groups: &[&str]) -> Result<SlotMeta, StoreError>;

    fn put_if(
        &self,
        write: SlotWrite,
        groups: &[&str],
        expected: &Expected,
    ) -> Result<Option<SlotMeta>, StoreError>;

    fn delete(&self, locator: &Locator, groups: &[&str]) -> Result<bool, StoreError>;
}
