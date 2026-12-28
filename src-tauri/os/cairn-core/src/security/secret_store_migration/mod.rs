// WHY: a test build compiles the platform listers but never reaches the real keychain.
#[cfg_attr(any(test, feature = "test-utils"), allow(dead_code))]
mod items;
#[cfg_attr(feature = "test-utils", allow(dead_code))]
mod keychain;
#[cfg(any(test, feature = "test-utils"))]
pub mod mock_keychain;
#[cfg(test)]
mod tests;

use cairn_secret_store::{LegacySource, SealedFileStore};

use keychain::KeychainSource;

#[cfg_attr(feature = "test-utils", allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HomeRole {
    Owns,
    Copies,
    Ignores,
}

// WHY: every home of a mode shares one set of keychain items, so only the mode's default
// home may take them; a dev build is a new binary and would be prompted for each item.
#[cfg_attr(feature = "test-utils", allow(dead_code))]
fn home_role(home: &std::path::Path, user_home: &std::path::Path, env: &str) -> HomeRole {
    let dev = env != "prod";
    let default = user_home.join(if dev { ".cairn-dev" } else { ".cairn" });
    if crate::teardown::is_canonical_home(home, &default) {
        HomeRole::Owns
    } else if dev {
        HomeRole::Ignores
    } else {
        HomeRole::Copies
    }
}

#[cfg(not(any(test, feature = "test-utils")))]
fn keychain_source() -> &'static Option<KeychainSource> {
    static SOURCE: std::sync::OnceLock<Option<KeychainSource>> = std::sync::OnceLock::new();
    SOURCE.get_or_init(|| {
        let env = cairn_common::paths::env_str();
        let user_home = cairn_common::paths::os_home_dir()?;
        match home_role(&cairn_common::paths::cairn_home(), &user_home, env) {
            HomeRole::Ignores => None,
            role => Some(KeychainSource::system(env, role == HomeRole::Copies)),
        }
    })
}

// WHY: a test build never reaches the machine's real keychain.
#[cfg(any(test, feature = "test-utils"))]
fn keychain_source() -> &'static Option<KeychainSource> {
    &None
}

pub(crate) fn sources() -> &'static [&'static dyn LegacySource] {
    static SOURCES: std::sync::OnceLock<Vec<&'static dyn LegacySource>> =
        std::sync::OnceLock::new();
    SOURCES.get_or_init(|| {
        keychain_source()
            .iter()
            .map(|source| source as &'static dyn LegacySource)
            .collect()
    })
}

pub(crate) fn left_behind(store: &SealedFileStore) -> Vec<String> {
    keychain_source()
        .iter()
        .flat_map(|source| source.left_behind(store))
        .collect()
}
