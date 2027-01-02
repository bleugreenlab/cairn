#[cfg_attr(feature = "test-utils", allow(dead_code))]
mod database;
// WHY: a test build compiles the platform listers but never reaches the real keychain.
#[cfg_attr(feature = "test-utils", allow(dead_code))]
mod inference;
#[cfg_attr(any(test, feature = "test-utils"), allow(dead_code))]
mod items;
#[cfg_attr(feature = "test-utils", allow(dead_code))]
mod keychain;
#[cfg(test)]
mod tests;

use cairn_secret_store::{LegacySource, SealedFileStore};

use inference::InferenceKeySource;
use keychain::KeychainSource;

pub(crate) use database::set_database;

struct Keychain {
    credentials: KeychainSource,
    inference: InferenceKeySource,
}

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
    if cairn_core_base::keychain_items::is_canonical_home(home, &default) {
        HomeRole::Owns
    } else if dev {
        HomeRole::Ignores
    } else {
        HomeRole::Copies
    }
}

#[cfg(not(any(test, feature = "test-utils")))]
fn keychain() -> &'static Option<Keychain> {
    static KEYCHAIN: std::sync::OnceLock<Option<Keychain>> = std::sync::OnceLock::new();
    KEYCHAIN.get_or_init(|| {
        let env = cairn_common::paths::env_str();
        let user_home = cairn_common::paths::os_home_dir()?;
        match home_role(&cairn_common::paths::cairn_home(), &user_home, env) {
            HomeRole::Ignores => None,
            role => {
                let copies = role == HomeRole::Copies;
                Some(Keychain {
                    credentials: KeychainSource::system(env, copies),
                    inference: InferenceKeySource::system(env, copies),
                })
            }
        }
    })
}

// WHY: a test build never reaches the machine's real keychain.
#[cfg(any(test, feature = "test-utils"))]
fn keychain() -> &'static Option<Keychain> {
    &None
}

#[cfg(not(any(test, feature = "test-utils")))]
fn database_source() -> Option<&'static dyn LegacySource> {
    static SOURCE: std::sync::OnceLock<database::DatabaseSource> = std::sync::OnceLock::new();
    Some(SOURCE.get_or_init(database::DatabaseSource::system))
}

// WHY: a test process opens many databases and one store, so none of them is the store's own.
#[cfg(any(test, feature = "test-utils"))]
fn database_source() -> Option<&'static dyn LegacySource> {
    None
}

#[cfg(test)]
pub(super) static TEST_PROVIDER: std::sync::OnceLock<crate::credentials::ProviderCredentialSource> =
    std::sync::OnceLock::new();

#[cfg(test)]
pub(super) static TEST_OTHER: std::sync::OnceLock<Box<dyn LegacySource>> =
    std::sync::OnceLock::new();

#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) fn provider() -> Option<&'static dyn LegacySource> {
    static PROVIDER: std::sync::OnceLock<crate::credentials::ProviderCredentialSource> =
        std::sync::OnceLock::new();
    Some(PROVIDER.get_or_init(|| {
        crate::credentials::ProviderCredentialSource::new(
            cairn_common::paths::cairn_home(),
            Box::new(|| {
                super::broker::store::from_this_machine(cairn_secret_store::Via::Migration)
            }),
        )
    }))
}

#[cfg(test)]
pub(crate) fn provider() -> Option<&'static dyn LegacySource> {
    TEST_PROVIDER
        .get()
        .map(|source| source as &'static dyn LegacySource)
}

#[cfg(all(not(test), feature = "test-utils"))]
pub(crate) fn provider() -> Option<&'static dyn LegacySource> {
    None
}

// WHY: the database first, because the keychain can wait on a person and the database never does.
pub(crate) fn others() -> impl Iterator<Item = &'static dyn LegacySource> {
    let keychain = keychain().iter().flat_map(|keychain| {
        [
            &keychain.credentials as &'static dyn LegacySource,
            &keychain.inference,
        ]
    });
    let others = database_source().into_iter().chain(keychain);
    #[cfg(test)]
    let others = others.chain(TEST_OTHER.get().map(|source| &**source));
    others
}

pub(crate) fn sources() -> Vec<&'static dyn LegacySource> {
    provider().into_iter().chain(others()).collect()
}

pub(crate) fn left_behind(store: &SealedFileStore) -> Vec<String> {
    keychain()
        .iter()
        .flat_map(|keychain| keychain.credentials.left_behind(store))
        .collect()
}
