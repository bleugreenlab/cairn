//! This process's secret store, and its health in the notification center.
//!
//! [`start`] opens `<cairn_home>/secrets.sealed` on a thread of its own, so a
//! keychain that waits on the operator never holds up startup, and registers a
//! hold source that reports the store's degraded health: a locked or missing
//! data key, or an unreadable file. Plaintext is reached only through
//! [`super::broker::store`]; this module hands out the backend, never a value.

use std::sync::{Arc, OnceLock};

use cairn_secret_store::custody::{KeyCustody, KeyRead};
use cairn_secret_store::{
    Dek, HealthKind, HealthRecord, SealedFileStore, SecretBackend, DEFAULT_DEADLINE,
};

use crate::notifications::{ExpectedRelease, Hold, HoldSource, HOLDS_TABLE, RECENT_WINDOW_SECS};
use crate::services::EventEmitter;

const SOURCE: &str = "secret_store_key";
const HOLD_PREFIX: &str = "secret-store:";
const RESET_LABEL: &str = "Reset secret store";

static STORE: OnceLock<Arc<SealedFileStore>> = OnceLock::new();

/// The opened store, once [`start`] has opened it.
pub fn backend() -> Option<Arc<dyn SecretBackend>> {
    STORE
        .get()
        .map(|store| store.clone() as Arc<dyn SecretBackend>)
}

/// Open the store in the background and return its hold source.
///
/// Also installs the broker as the provider-account resolver for the crates
/// below `cairn-core`.
pub fn start(emitter: Arc<dyn EventEmitter>) -> Arc<dyn HoldSource> {
    let announcer = emitter.clone();
    let opened = std::thread::Builder::new()
        .name("secret-store-open".into())
        .spawn(move || {
            let store = STORE.get_or_init(|| Arc::new(open()));
            let listener = announcer.clone();
            store.set_health_listener(move || announce(&*listener));
            announce(&*announcer);
        });
    if let Err(error) = opened {
        log::error!("the secret store could not be opened: {error}");
    }
    cairn_models::accounts::install_account_secrets(Arc::new(
        super::broker::store::BrokerAccountSecrets,
    ));
    Arc::new(Health { _emitter: emitter })
}

/// Open this process's store over a private temporary home with an in-memory
/// key, for tests that drive the broker through the process-wide store. The
/// first caller opens it and every later one shares it, so such tests keep
/// their slots apart by name.
#[cfg(test)]
pub fn open_for_test() {
    STORE.get_or_init(|| {
        let home = tempfile::tempdir().expect("a temporary home").keep();
        Arc::new(SealedFileStore::open(
            home,
            Arc::new(cairn_secret_store::custody::MemoryCustody::new()),
            DEFAULT_DEADLINE,
        ))
    });
}

fn open() -> SealedFileStore {
    let custody: Arc<dyn KeyCustody> =
        match cairn_secret_store::custody::for_platform(cairn_common::paths::env_str()) {
            Ok(custody) => custody,
            Err(reason) => Arc::new(NoCustody(reason)),
        };
    SealedFileStore::open(cairn_common::paths::cairn_home(), custody, DEFAULT_DEADLINE)
}

fn announce(emitter: &dyn EventEmitter) {
    let _ = emitter.emit("db-change", serde_json::json!({ "table": HOLDS_TABLE }));
}

/// A platform with nowhere to keep the key: the store stays locked, and says
/// why, rather than minting a key it could not keep.
struct NoCustody(String);

impl KeyCustody for NoCustody {
    fn describe(&self) -> String {
        "no key holder on this platform".into()
    }

    fn load(&self) -> KeyRead {
        KeyRead::Unavailable(self.0.clone())
    }

    fn create(&self, _dek: &Dek) -> Result<(), String> {
        Err(self.0.clone())
    }

    fn mint_lock(&self) -> Result<(std::path::PathBuf, String), String> {
        Err(self.0.clone())
    }
}

struct Health {
    _emitter: Arc<dyn EventEmitter>,
}

impl HoldSource for Health {
    fn name(&self) -> &'static str {
        SOURCE
    }

    fn holds(&self, _project_id: &str) -> Vec<Hold> {
        STORE
            .get()
            .and_then(|store| store.health())
            .and_then(|record| hold_for(&record, chrono::Utc::now().timestamp()))
            .into_iter()
            .collect()
    }

    /// Reset after a lost key. Reached only through `override_operator_hold`,
    /// which requires the desktop operator's credential.
    fn override_hold(&self, hold_id: &str) -> Result<(), String> {
        let store = STORE
            .get()
            .ok_or("The secret store has not been opened in this process.")?;
        reset_for(store, hold_id)
    }
}

fn hold_for(record: &HealthRecord, now: i64) -> Option<Hold> {
    if record
        .released_at
        .is_some_and(|at| at < now - RECENT_WINDOW_SECS)
    {
        return None;
    }
    let release = match record.kind {
        HealthKind::Locked => "After the secret store's data key can be read",
        HealthKind::KeyLost => "After the key is restored or the secret store is reset",
        HealthKind::Corrupt => "After the secret store file is repaired or restored",
    };
    let resettable = record.kind == HealthKind::KeyLost && record.released_at.is_none();
    Some(Hold {
        id: format!("{HOLD_PREFIX}{}", record.id),
        project_id: None,
        reason: record.reason.clone(),
        expected_release: Some(ExpectedRelease::Text(release.into())),
        override_label: resettable.then(|| RESET_LABEL.to_string()),
        source_uri: None,
        opened_at: record.opened_at,
        released_at: record.released_at,
    })
}

fn reset_for(store: &SealedFileStore, hold_id: &str) -> Result<(), String> {
    let current = store.health().filter(|record| {
        record.kind == HealthKind::KeyLost
            && record.released_at.is_none()
            && hold_id == format!("{HOLD_PREFIX}{}", record.id)
    });
    if current.is_none() {
        return Err("This hold is not an open lost-key hold of the secret store.".into());
    }
    let orphan = store.reset_after_key_loss()?;
    log::warn!(
        "secret store reset after its key was lost; the old store is kept at {}",
        orphan.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use cairn_secret_store::custody::MemoryCustody;
    use cairn_secret_store::StoreState;

    use super::*;

    fn lost_key_store(home: &std::path::Path) -> SealedFileStore {
        let custody = Arc::new(MemoryCustody::new());
        drop(SealedFileStore::open(
            home,
            custody.clone(),
            DEFAULT_DEADLINE,
        ));
        custody.forget();
        let store = SealedFileStore::open(home, custody, DEFAULT_DEADLINE);
        assert_eq!(store.state(), StoreState::KeyLost);
        store
    }

    #[test]
    fn a_lost_key_is_a_workspace_hold_whose_override_resets_the_store() {
        let home = tempfile::tempdir().unwrap();
        let store = lost_key_store(home.path());
        let record = store.health().unwrap();
        let hold = hold_for(&record, record.opened_at).unwrap();
        assert_eq!(hold.project_id, None);
        assert_eq!(hold.override_label.as_deref(), Some(RESET_LABEL));
        assert!(
            hold.reason.contains("reset the secret store"),
            "{}",
            hold.reason
        );

        assert!(reset_for(&store, "secret-store:another-hold").is_err());
        reset_for(&store, &hold.id).unwrap();
        assert_eq!(store.state(), StoreState::Ready);
        let released = hold_for(&store.health().unwrap(), record.opened_at).unwrap();
        assert!(released.released_at.is_some());
        assert_eq!(released.override_label, None, "no reset once resolved");
        assert!(reset_for(&store, &hold.id).is_err());
    }

    #[test]
    fn a_locked_key_offers_no_override_and_ages_out_once_released() {
        let record = HealthRecord {
            id: "h".into(),
            kind: HealthKind::Locked,
            reason: "keychain did not answer".into(),
            opened_at: 100,
            released_at: None,
        };
        assert_eq!(hold_for(&record, 200).unwrap().override_label, None);
        let released = HealthRecord {
            released_at: Some(200),
            ..record
        };
        assert!(hold_for(&released, 300).is_some());
        assert!(hold_for(&released, 201 + RECENT_WINDOW_SECS).is_none());
    }
}
