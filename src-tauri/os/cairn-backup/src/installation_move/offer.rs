use std::sync::Arc;

use cairn_common::installation_move::BoxOffer;
use cairn_secret_store::custody::KeyCustody;
#[cfg(unix)]
use cairn_secret_store::handoff::RecipientKeyFile;
use cairn_secret_store::handoff::{held_key_id, RecipientKey};

#[cfg(not(unix))]
pub(super) const UNSUPPORTED: &str = "an installation can move only to a Linux or macOS machine";

fn key_path() -> Result<std::path::PathBuf, String> {
    cairn_common::auth::move_recipient_key_path(cairn_common::paths::env_str())
        .ok_or_else(|| "no config directory resolves for the move's one-use key".into())
}

#[cfg(unix)]
pub fn recipient_key() -> Result<Option<RecipientKey>, String> {
    RecipientKeyFile::new(key_path()?)
        .load()
        .map_err(|error| format!("The move's one-use key cannot be used: {error}"))
}

#[cfg(not(unix))]
pub fn recipient_key() -> Result<Option<RecipientKey>, String> {
    Err(UNSUPPORTED.into())
}

pub fn held_recipient_key() -> Result<Option<String>, String> {
    Ok(recipient_key()?.map(|key| key.public().encode()))
}

// WHY: the key file belongs to the account, not to one home. Another home's key may be the only thing
// that opens a packet already released to it, so it is never replaced.
pub fn refuse_held_key() -> Result<(), String> {
    if matches!(recipient_key(), Ok(None)) {
        return Ok(());
    }
    Err(format!(
        "Another home of this account is already waiting for an installation, and its one-use key would be lost. Finish that move, or clear that home with `cairn-orch move clear`, then prepare again. If that home no longer exists and nothing was released to it, delete {}",
        key_path()?.display()
    ))
}

pub fn generate_recipient_key() -> RecipientKey {
    RecipientKey::generate()
}

#[cfg(unix)]
pub fn keep_recipient_key(key: &RecipientKey) -> Result<(), String> {
    RecipientKeyFile::new(key_path()?)
        .place(key)
        .map_err(|error| format!("The move's one-use key was not saved: {error}"))
}

#[cfg(not(unix))]
pub fn keep_recipient_key(_key: &RecipientKey) -> Result<(), String> {
    Err(UNSUPPORTED.into())
}

#[cfg(unix)]
pub fn destroy_recipient_key(offer: &BoxOffer) -> Result<(), String> {
    if held_recipient_key()?.as_ref() != Some(&offer.recipient_key) {
        return Ok(());
    }
    RecipientKeyFile::new(key_path()?)
        .destroy()
        .map_err(|error| format!("The move's one-use key could not be destroyed: {error}"))
}

#[cfg(not(unix))]
pub fn destroy_recipient_key(_offer: &BoxOffer) -> Result<(), String> {
    Err(UNSUPPORTED.into())
}

// WHY: by now the other machine no longer starts either, so the operator needs a way on. The data key
// is installed before `installed` is recorded, so nothing here needs the one-use key any more.
pub fn destroy_spent_recipient_key(offer: &BoxOffer) -> Result<(), String> {
    destroy_recipient_key(offer).map_err(|error| {
        let path = key_path().map_or_else(
            |_| "the key file".to_string(),
            |path| path.display().to_string(),
        );
        format!(
            "{error}. This installation no longer needs that key, because its own key is already in place. Delete {path}, then start cairn-orch again. Don't delete it if another Cairn home of this account is still waiting for an installation"
        )
    })
}

#[cfg(unix)]
pub fn destroy_recipient_key_named(fingerprint: &str) -> Result<(), String> {
    match recipient_key()? {
        Some(key) if key.public().fingerprint() == fingerprint => {
            RecipientKeyFile::new(key_path()?)
                .destroy()
                .map_err(|error| format!("The move's one-use key could not be destroyed: {error}"))
        }
        _ => Ok(()),
    }
}

#[cfg(not(unix))]
pub fn destroy_recipient_key_named(_fingerprint: &str) -> Result<(), String> {
    Err(UNSUPPORTED.into())
}

pub fn data_key_custody() -> Result<Arc<dyn KeyCustody>, String> {
    cairn_secret_store::custody::for_platform(cairn_common::paths::env_str())
}

// WHY: `install` refuses such a key too, but by then the other machine has released its own. The key
// belongs to the account, not to one home, so it stays when a home is moved aside.
pub fn refuse_data_key_other_than(
    custody: &dyn KeyCustody,
    expected: Option<&str>,
) -> Result<(), String> {
    held_data_key(custody, expected).map(drop)
}

pub fn held_data_key(
    custody: &dyn KeyCustody,
    expected: Option<&str>,
) -> Result<Option<String>, String> {
    let found = match held_key_id(custody) {
        Ok(None) => return Ok(None),
        Ok(held) if expected.is_some() && held.as_deref() == expected => return Ok(held),
        Ok(Some(_)) => {
            "This machine already holds the data key of another Cairn installation".to_string()
        }
        Err(reason) => format!("This machine's data key cannot be read: {reason}"),
    };
    Err(format!(
        "{found}. It is {}. Move it aside, then try again. Don't delete it: the secrets it protects cannot be opened without it",
        custody.describe()
    ))
}
