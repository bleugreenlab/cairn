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
pub(crate) mod private_file;

#[cfg(unix)]
pub use key_file::KeyFileCustody;
#[cfg(any(target_os = "macos", target_os = "windows"))]
pub use keychain::KeychainCustody;
#[cfg(any(test, feature = "test-utils"))]
pub use memory::MemoryCustody;

pub const KEYCHAIN_SERVICE_PREFIX: &str = "computer.cairn.secret-store";
pub const KEYCHAIN_ACCOUNT: &str = "data-key";

pub fn keychain_service(env: &str) -> String {
    format!("{KEYCHAIN_SERVICE_PREFIX}.{env}")
}

pub enum KeyRead {
    Present(Dek),
    Absent,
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

pub trait KeyCustody: Send + Sync {
    fn describe(&self) -> String;

    fn load(&self) -> KeyRead;

    // WHY: a holder answers here only if the read can never put a prompt in front of a person.
    fn load_without_prompting(&self) -> Option<KeyRead> {
        None
    }

    fn create(&self, dek: &Dek) -> Result<(), String>;

    fn destroy(&self) -> Result<(), String> {
        Err(format!("{} cannot be destroyed here", self.describe()))
    }

    fn mint_lock(&self) -> Result<(std::path::PathBuf, String), String>;

    fn leftovers(&self) -> Vec<std::path::PathBuf> {
        Vec::new()
    }
}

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
