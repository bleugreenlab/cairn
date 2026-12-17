//! Where the data key lives, per platform and mode
//! (`cairn_common::auth::secret_store_key_in_file` decides).
//!
//! | Platform | Holder |
//! |---|---|
//! | macOS, production | login keychain item `computer.cairn.secret-store.prod`, account `data-key`; its access list is the creating app, so another binary gets an OS prompt rather than a silent read |
//! | macOS, dev | the key file below (`$XDG_CONFIG_HOME/cairn/secret-store-dev.key`, default `~/.config/cairn/`), so a freshly built dev binary opens it without a prompt; a key an older build left in the keychain item `computer.cairn.secret-store.dev` is moved into the file once ([`adopting`]) and the item is left in place |
//! | Windows | Credential Manager generic credential `computer.cairn.secret-store.{env}`, protected by DPAPI under the user's logon secret |
//! | Linux | `0600` key file in a `0700` directory outside the Cairn home (`cairn_common::auth::secret_store_key_path`) |
//!
//! Linux uses the file even where a Secret Service exists: an absent Secret
//! Service and a broken one cannot be told apart (cairn/6176), and the
//! unlocked collection is open to every same-user process over D-Bus, so
//! against a local reader it is no stronger than the file.
//!
//! macOS dev mode accepts the same trade: any process running as the user
//! reads the dev key file without a prompt, so the dev store is protected by
//! file permissions alone. An agent shell is still refused every home's
//! `secrets.sealed` by the operator credential floor, so it holds the key
//! without the store.
//!
//! A custody answers in three ways and never guesses between them: the key is
//! present, it is absent, or it cannot be read right now.

use std::sync::Arc;

use crate::seal::Dek;

#[cfg(all(unix, any(target_os = "macos", test)))]
pub(crate) mod adopting;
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

/// Holds the data key.
///
/// Escrow never goes through the holder: a recovery code or an OpenBao key
/// wraps the data key into the store file itself (`crate::escrow`), and a
/// restore installs a recovered key with [`Self::create`] into an empty
/// holder, the same call that stores a newly minted one.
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
}

/// This platform's custody for one mode (`dev`, `prod`).
pub fn for_platform(env: &str) -> Result<Arc<dyn KeyCustody>, String> {
    if cairn_common::auth::secret_store_key_in_file(std::env::consts::OS, env) {
        key_file(env)
    } else {
        keychain(env)
    }
}

#[cfg(unix)]
fn key_file(env: &str) -> Result<Arc<dyn KeyCustody>, String> {
    let path = cairn_common::auth::secret_store_key_path(env)
        .ok_or("no config directory resolves for the secret store key file")?;
    let file = KeyFileCustody::new(path);
    // macOS held every mode's key in the keychain before dev mode moved to the
    // file; a key already there is moved over rather than orphaned.
    #[cfg(target_os = "macos")]
    let custody: Arc<dyn KeyCustody> =
        Arc::new(adopting::AdoptingKeyFile::new(file, keychain(env)?));
    #[cfg(not(target_os = "macos"))]
    let custody: Arc<dyn KeyCustody> = Arc::new(file);
    Ok(custody)
}

#[cfg(not(unix))]
fn key_file(_env: &str) -> Result<Arc<dyn KeyCustody>, String> {
    Err("this platform keeps no secret store key file".into())
}

#[cfg(any(target_os = "macos", target_os = "windows"))]
fn keychain(env: &str) -> Result<Arc<dyn KeyCustody>, String> {
    let lock_dir = cairn_common::auth::secret_store_lock_dir()
        .ok_or("no local data directory resolves for the secret store key lock")?;
    Ok(Arc::new(KeychainCustody::new(
        keychain_service(env),
        KEYCHAIN_ACCOUNT,
        lock_dir,
    )))
}

#[cfg(not(any(target_os = "macos", target_os = "windows")))]
fn keychain(_env: &str) -> Result<Arc<dyn KeyCustody>, String> {
    Err("this platform has no keychain for the secret store key".into())
}
