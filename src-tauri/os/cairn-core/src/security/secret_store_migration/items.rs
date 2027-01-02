use cairn_secret_store::LegacyEntry;
use zeroize::Zeroizing;

use cairn_core_base::keychain_items::ItemId;

pub(super) type InstallationId = Box<dyn Fn() -> Result<String, String> + Send + Sync>;

pub(super) fn entry_id(item: &ItemId) -> String {
    format!("{}/{}", item.service, item.account)
}

pub(super) fn item_of(entry: &LegacyEntry) -> ItemId {
    let (service, account) = entry.id.split_once('/').unwrap_or((&entry.id, ""));
    ItemId {
        service: service.to_string(),
        account: account.to_string(),
    }
}

pub(super) enum ItemRead {
    Value(Zeroizing<String>),
    Gone,
    NotText,
    Unavailable(&'static str),
}

pub(super) trait Items: Send + Sync {
    fn list(&self) -> Result<Option<Vec<ItemId>>, String>;
    fn read(&self, id: &ItemId) -> ItemRead;
    fn delete(&self, id: &ItemId) -> Result<(), String>;
}

pub(super) struct SystemItems;

impl Items for SystemItems {
    fn list(&self) -> Result<Option<Vec<ItemId>>, String> {
        system::list()
    }

    fn read(&self, id: &ItemId) -> ItemRead {
        let entry = match keyring::Entry::new(&id.service, &id.account) {
            Ok(entry) => entry,
            Err(error) => return ItemRead::Unavailable(describe(&error)),
        };
        match entry.get_password() {
            Ok(value) => ItemRead::Value(Zeroizing::new(value)),
            Err(keyring::Error::NoEntry) => ItemRead::Gone,
            Err(keyring::Error::BadEncoding(_)) => ItemRead::NotText,
            Err(error) => ItemRead::Unavailable(describe(&error)),
        }
    }

    fn delete(&self, id: &ItemId) -> Result<(), String> {
        let entry = keyring::Entry::new(&id.service, &id.account)
            .map_err(|error| describe(&error).to_string())?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(error) => Err(describe(&error).to_string()),
        }
    }
}

// WHY: a keyring error can carry the secret's bytes, so its own text is never used.
fn describe(error: &keyring::Error) -> &'static str {
    match error {
        keyring::Error::NoStorageAccess(_) => "the keychain is locked or access was denied",
        keyring::Error::PlatformFailure(_) => "the keychain did not complete the request",
        _ => "the keychain could not be used",
    }
}

#[cfg(target_os = "macos")]
mod system {
    use cairn_core_base::keychain_items::{ItemId, KeychainItems, SystemKeychain};

    pub(super) fn list() -> Result<Option<Vec<ItemId>>, String> {
        SystemKeychain.list().map(Some)
    }
}

#[cfg(target_os = "windows")]
mod system {
    use windows_sys::Win32::Foundation::{GetLastError, ERROR_NOT_FOUND};
    use windows_sys::Win32::Security::Credentials::{CredEnumerateW, CredFree, CREDENTIALW};

    use cairn_core_base::keychain_items::ItemId;

    unsafe fn text(pointer: *const u16) -> Option<String> {
        if pointer.is_null() {
            return None;
        }
        let mut length = 0;
        // SAFETY: Credential Manager returns NUL-terminated strings.
        while unsafe { *pointer.add(length) } != 0 {
            length += 1;
        }
        // SAFETY: the loop above measured `length` readable units.
        String::from_utf16(unsafe { std::slice::from_raw_parts(pointer, length) }).ok()
    }

    pub(super) fn list() -> Result<Option<Vec<ItemId>>, String> {
        let mut count = 0;
        let mut credentials: *mut *mut CREDENTIALW = std::ptr::null_mut();
        // SAFETY: both out-pointers are valid, and a null filter lists this user's credentials.
        if unsafe { CredEnumerateW(std::ptr::null(), 0, &mut count, &mut credentials) } == 0 {
            // SAFETY: reads this thread's last error.
            return match unsafe { GetLastError() } {
                ERROR_NOT_FOUND => Ok(Some(Vec::new())),
                code => Err(format!("Credential Manager could not be listed ({code})")),
            };
        }
        let mut items = Vec::new();
        for index in 0..count as usize {
            // SAFETY: the call succeeded with `count` valid entries.
            let named = unsafe {
                let credential = &**credentials.add(index);
                text(credential.TargetName).zip(text(credential.UserName))
            };
            // WHY: `keyring` names a credential `{account}.{service}`.
            if let Some((target, account)) = named {
                if let Some(service) = target
                    .strip_prefix(&account)
                    .and_then(|rest| rest.strip_prefix('.'))
                {
                    items.push(ItemId {
                        service: service.to_string(),
                        account,
                    });
                }
            }
        }
        // SAFETY: frees exactly the buffer the call returned.
        unsafe { CredFree(credentials.cast()) };
        Ok(Some(items))
    }
}

#[cfg(target_os = "linux")]
mod system {
    use std::collections::HashMap;

    use secret_service::blocking::SecretService;
    use secret_service::{EncryptionType, Error};

    use cairn_core_base::keychain_items::ItemId;

    pub(super) fn list() -> Result<Option<Vec<ItemId>>, String> {
        match search() {
            Ok(items) => Ok(Some(items)),
            Err(error) if is_missing(&error) => Ok(None),
            Err(error) => Err(format!("Secret Service could not be listed: {error}")),
        }
    }

    fn search() -> Result<Vec<ItemId>, Error> {
        let service = SecretService::connect(EncryptionType::Plain)?;
        let found = service.search_items(HashMap::from([("application", "rust-keyring")]))?;
        found
            .unlocked
            .iter()
            .chain(&found.locked)
            .filter_map(|item| match item.get_attributes() {
                Ok(mut attributes) => attributes
                    .remove("service")
                    .zip(attributes.remove("username"))
                    .map(|(service, account)| Ok(ItemId { service, account })),
                Err(error) => Some(Err(error)),
            })
            .collect()
    }

    fn is_missing(error: &Error) -> bool {
        matches!(error, Error::Unavailable)
            || ["ServiceUnknown", "NameHasNoOwner"]
                .iter()
                .any(|name| format!("{error:?}").contains(name))
    }
}

#[cfg(not(any(target_os = "macos", target_os = "windows", target_os = "linux")))]
mod system {
    use cairn_core_base::keychain_items::ItemId;

    pub(super) fn list() -> Result<Option<Vec<ItemId>>, String> {
        Ok(None)
    }
}
