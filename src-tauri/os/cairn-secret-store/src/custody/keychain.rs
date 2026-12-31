use zeroize::Zeroizing;

use super::{KeyCustody, KeyRead};
use crate::seal::Dek;

pub struct KeychainCustody {
    service: String,
    account: String,
    lock_dir: std::path::PathBuf,
}

impl KeychainCustody {
    pub fn new(
        service: impl Into<String>,
        account: impl Into<String>,
        lock_dir: impl Into<std::path::PathBuf>,
    ) -> Self {
        Self {
            service: service.into(),
            account: account.into(),
            lock_dir: lock_dir.into(),
        }
    }

    fn entry(&self) -> Result<keyring::Entry, String> {
        keyring::Entry::new(&self.service, &self.account).map_err(|error| category(&error))
    }
}

impl KeyCustody for KeychainCustody {
    fn describe(&self) -> String {
        if cfg!(target_os = "windows") {
            format!("the Windows credential {}", self.service)
        } else {
            format!("the login keychain item {}", self.service)
        }
    }

    fn load(&self) -> KeyRead {
        let entry = match self.entry() {
            Ok(entry) => entry,
            Err(reason) => return KeyRead::Unavailable(reason),
        };
        match entry.get_password() {
            Ok(text) => {
                let text = Zeroizing::new(text);
                match Dek::from_text(&text) {
                    Some(dek) => KeyRead::Present(dek),
                    None => KeyRead::Unavailable("the stored data key is malformed".into()),
                }
            }
            Err(keyring::Error::NoEntry) => KeyRead::Absent,
            Err(error) => KeyRead::Unavailable(category(&error)),
        }
    }

    fn create(&self, dek: &Dek) -> Result<(), String> {
        let entry = self.entry()?;
        // WHY: the keychain write overwrites, so check first; the mint lock makes
        // check-then-write safe.
        match entry.get_password() {
            Err(keyring::Error::NoEntry) => {}
            Ok(_) => return Err("a data key already exists".into()),
            Err(error) => return Err(category(&error)),
        }
        entry
            .set_password(&dek.to_text())
            .map_err(|error| category(&error))
    }

    fn destroy(&self) -> Result<(), String> {
        match self.entry()?.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(error) => Err(category(&error)),
        }
    }

    fn mint_lock(&self) -> Result<(std::path::PathBuf, String), String> {
        Ok((self.lock_dir.clone(), self.service.clone()))
    }
}

// WHY: never format the error itself: `BadEncoding` carries the stored bytes.
fn category(error: &keyring::Error) -> String {
    match error {
        keyring::Error::NoStorageAccess(_) => {
            "keychain storage cannot be accessed; it may be locked or access may be denied"
        }
        keyring::Error::BadEncoding(_) => "the stored data key is not valid text",
        keyring::Error::PlatformFailure(_) => "the platform keychain operation failed",
        _ => "the keychain operation failed",
    }
    .into()
}
