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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialAccess {
    PromptAllowed,
    NoPrompt,
}

pub trait SecretBackend: Send + Sync {
    fn state(&self) -> StoreState;

    fn open_without_prompting(&self) -> Result<(), Unavailable>;

    fn lookup(&self, locator: &Locator) -> Result<Option<SlotMeta>, Unavailable>;

    fn lookup_with_access(
        &self,
        locator: &Locator,
        access: CredentialAccess,
    ) -> Result<Option<SlotMeta>, Unavailable> {
        match access {
            CredentialAccess::PromptAllowed => self.lookup(locator),
            CredentialAccess::NoPrompt => Err(Unavailable::new(
                "this secret backend cannot find a slot without possibly prompting",
            )),
        }
    }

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

    fn unseal_slot_with_access(
        &self,
        key: &BrokerKey,
        slot: &SecretRef,
        access: CredentialAccess,
    ) -> Result<Option<Unsealed>, Unavailable> {
        match access {
            CredentialAccess::PromptAllowed => self.unseal_slot(key, slot),
            CredentialAccess::NoPrompt => Err(Unavailable::new(
                "this secret backend cannot read a slot without possibly prompting",
            )),
        }
    }

    fn put(&self, write: SlotWrite, groups: &[&str]) -> Result<SlotMeta, StoreError>;

    fn put_if(
        &self,
        write: SlotWrite,
        groups: &[&str],
        expected: &Expected,
    ) -> Result<Option<SlotMeta>, StoreError>;

    fn ready_to_replace(&self, locator: &Locator, expected: &Expected) -> Result<bool, StoreError>;

    fn delete(&self, locator: &Locator, groups: &[&str]) -> Result<bool, StoreError>;

    fn delete_if(
        &self,
        locator: &Locator,
        groups: &[&str],
        expected: &Expected,
    ) -> Result<bool, StoreError>;
}
