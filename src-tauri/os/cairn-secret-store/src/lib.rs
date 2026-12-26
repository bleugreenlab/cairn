pub mod custody;
pub mod lease;
pub mod recovery;
pub mod restore;

mod backend;
mod backup;
mod escrow;
mod format;
mod model;
mod seal;
mod store;

pub use backend::{BrokerKey, SecretBackend, Unsealed};
pub use backup::BackupSnapshot;
pub use escrow::{EscrowKind, EscrowStatus, IssuedBy, RecoveryCodeStatus};
pub use model::{
    Family, Locator, MigrationState, Presence, Provenance, Scope, SecretRef, SlotKind, SlotMeta,
    SlotState, SlotValue, SlotWrite, StoreError, Unavailable, Via,
};
pub use seal::Dek;
pub use store::{
    HealthKind, HealthRecord, SealedFileStore, StoreState, Transaction, DEFAULT_DEADLINE,
};

pub use cairn_common::auth::SECRET_STORE_FILE;

#[cfg(test)]
mod restore_tests;
#[cfg(test)]
mod tests;
