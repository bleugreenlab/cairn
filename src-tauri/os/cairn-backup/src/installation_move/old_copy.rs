use std::path::{Path, PathBuf};

use cairn_common::auth::SECRET_STORE_FILE;
use cairn_common::installation_move::{stage_home, MovePhase, MoveRecord, OtherSide};
use cairn_common::paths::{AGY_HOME_DIR, AGY_PROFILES_DIR};
use cairn_secret_store::custody::{keychain_service, KeyCustody, KeyRead};
use cairn_secret_store::handoff::key_id_without_prompting;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataKey {
    Held,
    Another,
    Gone,
    NotChecked,
}

// WHY: lists the keychain's items by their attributes. Reading the key itself could ask the operator.
#[cfg(target_os = "macos")]
fn keychain_holds(env: &str) -> Option<bool> {
    use cairn_core_base::keychain_items::{KeychainItems, SystemKeychain};
    use cairn_secret_store::custody::KEYCHAIN_ACCOUNT;

    let service = keychain_service(env);
    SystemKeychain.list().ok().map(|items| {
        items
            .iter()
            .any(|item| item.service == service && item.account == KEYCHAIN_ACCOUNT)
    })
}

#[cfg(not(target_os = "macos"))]
fn keychain_holds(_env: &str) -> Option<bool> {
    Some(false)
}

pub fn data_key(custody: &dyn KeyCustody, key_id: &str) -> DataKey {
    found_key(custody, key_id, || {
        keychain_holds(cairn_common::paths::env_str())
    })
}

fn found_key(
    custody: &dyn KeyCustody,
    key_id: &str,
    in_keychain: impl FnOnce() -> Option<bool>,
) -> DataKey {
    match custody.load_without_prompting() {
        Some(KeyRead::Present(_)) => {
            if key_id_without_prompting(custody).as_deref() == Some(key_id) {
                DataKey::Held
            } else {
                DataKey::Another
            }
        }
        Some(KeyRead::Unavailable(_)) => DataKey::NotChecked,
        Some(KeyRead::Absent) | None => match in_keychain() {
            Some(true) => DataKey::Held,
            Some(false) => DataKey::Gone,
            None => DataKey::NotChecked,
        },
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OldCopy {
    pub about: &'static str,
    pub delete: Vec<String>,
    pub after: &'static str,
}

const ABOUT: &str = "This machine still holds a readable copy of every secret Cairn had when it moved. To get rid of it, delete all of these, and nothing else in Cairn's folder:";
const AFTER: &str = "After that, Cairn's old copy can no longer be started here if the other machine is lost. Bringing Cairn back from the other machine still works. Old conversations stay readable in cairn.db.";

fn sealed_stores(home: &Path) -> Result<Vec<PathBuf>, String> {
    let failed = |error: std::io::Error| format!("list {}: {error}", home.display());
    let mut found = Vec::new();
    for entry in std::fs::read_dir(home).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(SECRET_STORE_FILE)
        {
            found.push(entry.path());
        }
    }
    found.sort();
    Ok(found)
}

// WHY: a return that stopped just after the two homes changed places leaves the old one at the staging
// path without a mark, and the key it used is the live one again.
fn was_replaced(home: &Path, record: &MoveRecord) -> bool {
    record.return_trip.is_some()
        || home
            .file_name()
            .is_some_and(|name| name.to_string_lossy().ends_with(".returning"))
}

// WHY: a development Mac keeps its key in a file, and the keychain item it was copied from stays. The next
// read would make the file again from that item, so both are named. A write that stopped leaves the whole key
// in a file of its own, which stays when the others are deleted.
fn key_places(
    custody: &dyn KeyCustody,
    key_id: &str,
    in_keychain: impl Fn() -> Option<bool>,
) -> Vec<String> {
    let staged = shown(custody.leftovers());
    if matches!(
        found_key(custody, key_id, &in_keychain),
        DataKey::Gone | DataKey::Another
    ) {
        return staged.collect();
    }
    let mut places = Vec::new();
    if matches!(
        custody.load_without_prompting(),
        Some(KeyRead::Present(_) | KeyRead::Unavailable(_))
    ) {
        places.push(custody.describe());
    }
    if in_keychain() != Some(false) {
        let service = keychain_service(cairn_common::paths::env_str());
        places.push(format!("the login keychain item {service}"));
    }
    places.extend(staged);
    places
}

pub fn leftover(
    home: &Path,
    record: &MoveRecord,
    custody: &dyn KeyCustody,
) -> Result<Option<OldCopy>, String> {
    leftover_with(home, record, custody, || {
        keychain_holds(cairn_common::paths::env_str())
    })
}

// WHY: until the other machine answered that it started, this copy may be the only one. A return in
// progress keeps using this machine's key, and it is prepared beside the folder itself, not beside a
// link to it.
pub fn leftover_with(
    home: &Path,
    record: &MoveRecord,
    custody: &dyn KeyCustody,
    in_keychain: impl Fn() -> Option<bool>,
) -> Result<Option<OldCopy>, String> {
    let MovePhase::Released {
        packet,
        other_side: OtherSide::Started,
        ..
    } = &record.state
    else {
        return Ok(None);
    };
    let home = &home
        .canonicalize()
        .map_err(|error| format!("open {}: {error}", home.display()))?;
    if was_replaced(home, record) || stage_home(home)?.symlink_metadata().is_ok() {
        return Ok(None);
    }
    let mut delete = key_places(custody, &packet.key_id, in_keychain);
    let stores = sealed_stores(home)?;
    if delete.is_empty() && stores.is_empty() {
        return Ok(None);
    }
    delete.extend(shown(stores));
    delete.extend(shown(
        [AGY_PROFILES_DIR, AGY_HOME_DIR]
            .iter()
            .map(|name| home.join(name))
            .filter(|path| path.is_dir())
            .collect(),
    ));
    Ok(Some(OldCopy {
        about: ABOUT,
        delete,
        after: AFTER,
    }))
}

fn shown(paths: Vec<PathBuf>) -> impl Iterator<Item = String> {
    paths.into_iter().map(|path| path.display().to_string())
}
