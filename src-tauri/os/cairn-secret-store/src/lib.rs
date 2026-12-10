//! Cairn's one secret store.
//!
//! Every stored credential lives in one file per Cairn home, `secrets.sealed`.
//! Each value in it is sealed with XChaCha20-Poly1305 under keys derived from a
//! random 32-byte data-encryption key, and that key is the only secret the
//! platform holds: a login-keychain item on production macOS, a Credential
//! Manager entry on Windows, a `0600` key file outside the Cairn home on Linux
//! and in macOS dev mode ([`custody`]). It is read once per process, on a dedicated thread with a
//! deadline, so a locked keychain is a degraded state rather than a hang.
//!
//! # Why a file and not a table
//!
//! Runs can read the database; they cannot read a file the operator credential
//! floor names, and `secrets.sealed` is one. The crates that refresh provider
//! credentials sit below the database. And a file outside the database is never
//! reached by replica sync, archival, or a lineage mistake, so "private only" is
//! a fact of where the bytes are rather than a rule to remember.
//!
//! # What the file reveals without the key
//!
//! Slot names, families, owners, labels, generations and provenance are
//! non-secret metadata and sit in the clear. Values are sealed, each with the
//! slot's identity as associated data so ciphertext cannot be moved between
//! slots, and a manifest tag over everything else detects edits, removal and
//! splicing. A whole-file rollback by a same-user writer is not detected. The
//! file is safe to copy anywhere the key is not.
//!
//! # Backup and recovery
//!
//! The file carries its own escrow ([`escrow`]): the data key wrapped under a
//! recovery code the operator wrote down ([`recovery`]), never stored. Any copy
//! of the file plus that code is a working store on another machine
//! ([`restore`]). Whoever holds a code and a copy from its era holds every
//! secret of that era; issuing a new code does not revoke old copies.
//!
//! # Plaintext
//!
//! Nothing in this crate's public surface returns a value except
//! [`SecretBackend::unseal_slot`], which demands a [`BrokerKey`]. Cairn constructs
//! exactly one of those, in `cairn-core`'s `security/broker.rs`, which registers
//! every value with the scrubbing registry before it hands it on. A structural
//! test keeps both facts true.

pub mod custody;
pub mod lease;
pub mod recovery;
pub mod restore;

mod backend;
mod escrow;
mod format;
mod model;
mod seal;
mod store;

pub use backend::{BrokerKey, SecretBackend, Unsealed};
pub use escrow::{EscrowKind, EscrowStatus, IssuedBy, RecoveryCodeStatus};
pub use model::{
    Family, Locator, MigrationState, Presence, Provenance, Scope, SecretRef, SlotKind, SlotMeta,
    SlotState, SlotValue, SlotWrite, StoreError, Unavailable, Via,
};
pub use seal::Dek;
pub use store::{
    HealthKind, HealthRecord, SealedFileStore, StoreState, Transaction, DEFAULT_DEADLINE,
};

/// The store file's name in a Cairn home.
pub use cairn_common::auth::SECRET_STORE_FILE;

#[cfg(test)]
mod restore_tests;
#[cfg(test)]
mod tests;
