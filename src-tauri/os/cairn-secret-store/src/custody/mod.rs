//! Where the data key lives, per platform.
//!
//! | Platform | Holder |
//! |---|---|
//! | macOS | login keychain item `computer.cairn.secret-store.{env}`, account `data-key`; its access list is the creating app, so another binary gets an OS prompt rather than a silent read |
//! | Windows | Credential Manager generic credential of the same name, protected by DPAPI under the user's logon secret |
//! | Linux | `0600` key file in a `0700` directory outside the Cairn home (`cairn_common::auth::secret_store_key_path`) |
//!
//! Linux uses the file even where a Secret Service exists: an absent Secret
//! Service and a broken one cannot be told apart (cairn/6176), and the
//! unlocked collection is open to every same-user process over D-Bus, so
//! against a local reader it is no stronger than the file.
//!
//! A custody answers in three ways and never guesses between them: the key is
//! present, it is absent, or it cannot be read right now.

use std::sync::Arc;

use crate::seal::Dek;

#[cfg(unix)]
mod key_file;
#[cfg(any(target_os = "macos", target_os = "windows"))]
mod keychain;
#[cfg(any(test, feature = "test-utils"))]
mod memory;

#[cfg(unix)]
pub use key_file::KeyFileCustody;
#[cfg(any(target_os = "macos", target_os = "windows"))]
pub use keychain::KeychainCustody;
#[cfg(any(test, feature = "test-utils"))]
pub use memory::MemoryCustody;

/// The keychain service that holds the data key, per mode.
pub const KEYCHAIN_SERVICE_PREFIX: &str = "computer.cairn.secret-store";
/// The account the data key is stored under, within that service.
pub const KEYCHAIN_ACCOUNT: &str = "data-key";

pub fn keychain_service(env: &str) -> String {
    format!("{KEYCHAIN_SERVICE_PREFIX}.{env}")
}

/// One read of the data key.
pub enum KeyRead {
    Present(Dek),
    /// No key has been stored. Only this, never an error, may lead to minting.
    Absent,
    /// The holder did not answer usably. The reason is non-secret.
    Unavailable(String),
}

impl std::fmt::Debug for KeyRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Present(_) => f.write_str("Present(<data key>)"),
            Self::Absent => f.write_str("Absent"),
            Self::Unavailable(reason) => write!(f, "Unavailable({reason:?})"),
        }
    }
}

/// A second holder a copy of the data key can be escrowed to.
///
/// None exists yet, so this has no values and the escrow methods below cannot
/// be reached; the seam is here so a target (an OpenBao key, a printed
/// recovery code) can be added without changing the store's layout.
pub enum EscrowTarget {}

/// Holds the data key.
///
/// Escrow export and restore are operator acts, reachable only from the
/// desktop, never from an agent's tool call.
pub trait KeyCustody: Send + Sync {
    /// Names the holder for the operator ("the login keychain item ...").
    fn describe(&self) -> String;

    /// Read the key. May block, possibly indefinitely on an OS prompt; the
    /// store calls it on a dedicated thread under a deadline.
    fn load(&self) -> KeyRead;

    /// Store a newly minted key, refusing if one is already there. Called only
    /// under the lease named by [`Self::mint_lock`].
    fn create(&self, dek: &Dek) -> Result<(), String>;

    /// The lease (directory, scope) that serializes minting this key.
    ///
    /// One key serves every Cairn home of a mode (every dev instance shares
    /// the dev key), so a lock inside one home cannot serialize minting: two
    /// homes starting together would each mint, and the second would orphan
    /// the first's store. The lock lives with the key's identity instead,
    /// outside every home.
    fn mint_lock(&self) -> Result<(std::path::PathBuf, String), String>;

    fn export_escrow(&self, target: &EscrowTarget) -> Result<(), String> {
        match *target {}
    }

    fn restore_escrow(&self, target: &EscrowTarget) -> Result<Dek, String> {
        match *target {}
    }
}

/// This platform's custody for one mode (`dev`, `prod`).
pub fn for_platform(env: &str) -> Result<Arc<dyn KeyCustody>, String> {
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    {
        let lock_dir = cairn_common::auth::secret_store_lock_dir()
            .ok_or("no local data directory resolves for the secret store key lock")?;
        Ok(Arc::new(KeychainCustody::new(
            keychain_service(env),
            KEYCHAIN_ACCOUNT,
            lock_dir,
        )))
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        cairn_common::auth::secret_store_key_path(env)
            .map(|path| Arc::new(KeyFileCustody::new(path)) as Arc<dyn KeyCustody>)
            .ok_or_else(|| "no config directory resolves for the secret store key file".into())
    }
    #[cfg(not(any(unix, target_os = "windows")))]
    {
        let _ = env;
        Err("this platform has no secret store key custody".into())
    }
}
