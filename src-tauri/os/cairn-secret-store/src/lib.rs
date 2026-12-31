pub mod box_setup_custody;
pub mod custody;
pub mod handoff;
pub mod lease;
pub mod recovery;
pub mod restore;
pub mod unsaved_renewal;

mod backend;
mod backup;
mod escrow;
mod format;
mod migrate;
mod model;
mod seal;
mod store;

pub use backend::{BrokerKey, CredentialAccess, SecretBackend, Unsealed};
pub use backup::BackupSnapshot;
pub use escrow::{EscrowKind, EscrowStatus, IssuedBy, RecoveryCodeStatus};
pub use migrate::{
    GroupSeed, LegacyEntry, LegacyRead, LegacySource, Listing, MigrationObserver, Moved,
    Outstanding, OutstandingState, SourceGuard, Target,
};
pub use model::{
    Expected, Family, GroupGeneration, Locator, MigrationState, Presence, Provenance, Scope,
    SecretRef, SlotKind, SlotMeta, SlotState, SlotValue, SlotWrite, StoreError, Unavailable, Via,
};
pub use seal::Dek;
pub use store::{
    HealthKind, HealthRecord, Reopened, SealedFileStore, StoreState, Transaction, DEFAULT_DEADLINE,
};

pub use cairn_common::auth::SECRET_STORE_FILE;

#[cfg(test)]
mod handoff_tests;

#[cfg(test)]
mod box_setup_custody_tests;
#[cfg(test)]
mod migrate_tests;
#[cfg(test)]
mod restore_tests;
#[cfg(test)]
mod tests;
