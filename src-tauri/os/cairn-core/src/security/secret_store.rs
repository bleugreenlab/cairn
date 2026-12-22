//! This process's secret store, and its health in the notification center.
//!
//! [`start`] opens `<cairn_home>/secrets.sealed` on a thread of its own, so a
//! keychain that waits on the operator never holds up startup, and registers a
//! hold source that reports the store's degraded health: a locked or missing
//! data key, or an unreadable file. It also reports a store with no recovery
//! code, which is not degraded but would not survive losing this machine; that
//! notice opens on first creation and again after any restore or reset that
//! dropped the code. Plaintext is reached only through
//! [`super::broker::store`]; this module hands out the backend, never a value.
//!
//! Neither hold is released from here. Resetting after a lost key and issuing
//! a recovery code are desktop acts behind Touch ID
//! ([`super::secret_store_escrow`]); the notification center's button for
//! either opens the desktop's own path, and an override that reaches the
//! runner is refused.

use std::sync::{Arc, Mutex, OnceLock};

use cairn_secret_store::custody::{KeyCustody, KeyRead};
use cairn_secret_store::{
    Dek, HealthKind, HealthRecord, SealedFileStore, SecretBackend, StoreState, DEFAULT_DEADLINE,
};

use crate::notifications::{ExpectedRelease, Hold, HoldSource, HOLDS_TABLE, RECENT_WINDOW_SECS};
use cairn_core_base::services::EventEmitter;

const SOURCE: &str = "secret_store_key";
const HOLD_PREFIX: &str = "secret-store:";
const RESET_LABEL: &str = "Reset secret store";
/// The recovery-code notice's hold id. Never a health record's id, which is
/// a UUID.
const RECOVERY_HOLD: &str = "secret-store:recovery-code";
const RECOVERY_LABEL: &str = "Set up a recovery code";
const DESKTOP_ONLY: &str = "This is done in the Cairn desktop app, which asks for Touch ID: open Settings, then Secret store.";

static STORE: OnceLock<Arc<SealedFileStore>> = OnceLock::new();
static ANNOUNCER: OnceLock<Arc<dyn EventEmitter>> = OnceLock::new();
static RECOVERY_NOTICE: Mutex<Option<Notice>> = Mutex::new(None);

/// The opened store, once [`start`] has opened it.
pub fn backend() -> Option<Arc<dyn SecretBackend>> {
    STORE
        .get()
        .map(|store| store.clone() as Arc<dyn SecretBackend>)
}

/// Why this process's store cannot answer reads now, or `None` when it can.
/// An opened store can still be starting, locked or without its key.
pub(crate) fn unavailable() -> Option<String> {
    match STORE.get() {
        None => Some("The secret store has not been opened in this process yet.".to_string()),
        Some(store) => unavailable_in(store),
    }
}

fn unavailable_in(store: &SealedFileStore) -> Option<String> {
    match store.state() {
        StoreState::Ready => None,
        StoreState::Starting => Some("The secret store is still reading its key.".to_string()),
        StoreState::KeyLost => {
            Some("The secret store's key is lost; restore it or reset the store.".to_string())
        }
        #[allow(unreachable_patterns)]
        _ => Some("The secret store's key cannot be read now.".to_string()),
    }
}

/// The opened store itself, for the operator's escrow and restore acts.
pub(crate) fn sealed() -> Result<Arc<SealedFileStore>, String> {
    STORE
        .get()
        .cloned()
        .ok_or_else(|| "The secret store has not been opened in this process yet.".to_string())
}

pub(crate) fn visit_export_secrets(
    home: &std::path::Path,
    visit: impl FnMut(
        &cairn_common::workspace_teardown::SecretLocator,
        &[u8],
    ) -> Result<(), cairn_common::workspace_teardown::ExportError>,
) -> Result<(), cairn_common::workspace_teardown::ExportError> {
    use cairn_common::workspace_teardown::ExportError;

    const MAX_SEALED_BYTES: u64 = 16 * 1024 * 1024;
    let store = STORE.get();
    let path = store.map_or_else(
        || home.join(cairn_secret_store::SECRET_STORE_FILE),
        |store| store.path(),
    );
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Ok(meta) if meta.is_file() && meta.len() <= MAX_SEALED_BYTES => {
            let store = store.ok_or(ExportError::scrub())?;
            super::broker::store::visit_export_secrets(store.as_ref(), visit)
        }
        _ => Err(ExportError::scrub()),
    }
}

/// Tell the notification center the store's holds may have changed.
pub(crate) fn announce_change() {
    if let Some(emitter) = ANNOUNCER.get() {
        announce(&**emitter);
    }
}

/// Open the store in the background and return its hold source.
///
/// Also installs the broker as the provider-account resolver for the crates
/// below `cairn-core`.
pub fn start(emitter: Arc<dyn EventEmitter>) -> Arc<dyn HoldSource> {
    let _ = ANNOUNCER.set(emitter.clone());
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
#[cfg(any(test, feature = "test-utils"))]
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
        let Some(store) = STORE.get() else {
            return Vec::new();
        };
        let now = chrono::Utc::now().timestamp();
        let health = store.health().and_then(|record| hold_for(&record, now));
        // Only a readable store can say it has no code; a store that cannot
        // answer shows its health hold instead.
        let missing_code = match store.state() {
            StoreState::Ready => store
                .escrow_status()
                .ok()
                .map(|status| status.recovery_code.is_none()),
            _ => None,
        };
        let notice = missing_code.and_then(|missing| {
            let mut state = RECOVERY_NOTICE
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            recovery_notice(&mut state, missing, now)
        });
        health.into_iter().chain(notice).collect()
    }

    /// Both of this source's buttons are desktop acts behind Touch ID; the
    /// desktop takes them its own way, never through a hold override.
    fn override_hold(&self, _hold_id: &str) -> Result<(), String> {
        Err(DESKTOP_ONLY.into())
    }
}

/// The recovery-code notice's lifecycle: opened when a readable store is
/// first seen without a code, released when one appears, reported for a
/// while after release, and opened afresh if the code is dropped again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Notice {
    opened_at: i64,
    released_at: Option<i64>,
}

fn recovery_notice(state: &mut Option<Notice>, missing: bool, now: i64) -> Option<Hold> {
    let open = state.is_some_and(|notice| notice.released_at.is_none());
    match (missing, open) {
        (true, false) => {
            *state = Some(Notice {
                opened_at: now,
                released_at: None,
            })
        }
        (false, true) => {
            if let Some(notice) = state.as_mut() {
                notice.released_at = Some(now);
            }
        }
        _ => {}
    }
    let notice = state.filter(|notice| {
        notice
            .released_at
            .is_none_or(|at| at >= now - RECENT_WINDOW_SECS)
    })?;
    Some(Hold {
        id: RECOVERY_HOLD.into(),
        project_id: None,
        reason: "Your secret store has no recovery code. Set one up so its secrets can be restored if this machine is lost.".into(),
        expected_release: Some(ExpectedRelease::Text(
            "After a recovery code is set up in Settings, Secret store".into(),
        )),
        override_label: notice.released_at.is_none().then(|| RECOVERY_LABEL.to_string()),
        source_uri: None,
        opened_at: notice.opened_at,
        released_at: notice.released_at,
    })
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

/// Reset after a lost key, if the store's open health record is one. Answers
/// where the old store was kept.
pub(crate) fn reset_after_key_loss(store: &SealedFileStore) -> Result<std::path::PathBuf, String> {
    let lost = store
        .health()
        .is_some_and(|record| record.kind == HealthKind::KeyLost && record.released_at.is_none());
    if !lost {
        return Err("The secret store's key is not lost; there is nothing to reset.".into());
    }
    let orphan = store.reset_after_key_loss()?;
    log::warn!(
        "secret store reset after its key was lost; the old store is kept at {}",
        orphan.display()
    );
    Ok(orphan)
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

    /// An opened store without its key answers the storage slot list as
    /// unavailable even when no slot rows exist, and as ready once it has
    /// its key again.
    #[tokio::test]
    async fn an_opened_store_without_its_key_is_unavailable_for_the_slot_list() {
        use crate::object_storage::{eligible_backend_slots_in, EligibleSlots};
        let home = tempfile::tempdir().unwrap();
        let store = lost_key_store(home.path());
        let db = Arc::new(
            cairn_core_base::storage::LocalDb::open_migrated_for_test(home.path().join("slots.db"))
                .await
                .unwrap(),
        );
        let listed = eligible_backend_slots_in(&db, None, unavailable_in(&store))
            .await
            .unwrap();
        assert!(
            matches!(&listed, EligibleSlots::Unavailable(reason) if reason.contains("key is lost")),
            "{listed:?}"
        );
        reset_after_key_loss(&store).unwrap();
        assert_eq!(
            eligible_backend_slots_in(&db, None, unavailable_in(&store))
                .await
                .unwrap(),
            EligibleSlots::Ready(Vec::new())
        );
    }

    #[test]
    fn a_lost_key_is_a_workspace_hold_reset_only_from_the_desktop() {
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

        // A hold override is a runner invoke a signed-in admin can make; reset
        // is not one.
        struct Silent;
        impl EventEmitter for Silent {
            fn emit(&self, _event: &str, _payload: serde_json::Value) -> Result<(), String> {
                Ok(())
            }
            fn emit_empty(&self, _event: &str) -> Result<(), String> {
                Ok(())
            }
        }
        let health = Health {
            _emitter: Arc::new(Silent),
        };
        assert_eq!(health.override_hold(&hold.id).unwrap_err(), DESKTOP_ONLY);
        assert_eq!(store.state(), StoreState::KeyLost);

        reset_after_key_loss(&store).unwrap();
        assert_eq!(store.state(), StoreState::Ready);
        let released = hold_for(&store.health().unwrap(), record.opened_at).unwrap();
        assert!(released.released_at.is_some());
        assert_eq!(released.override_label, None, "no reset once resolved");
        assert!(reset_after_key_loss(&store).is_err());
    }

    #[test]
    fn the_recovery_notice_opens_releases_and_reopens() {
        let mut state = None;
        let opened = recovery_notice(&mut state, true, 100).unwrap();
        assert_eq!(opened.id, RECOVERY_HOLD);
        assert_eq!(opened.override_label.as_deref(), Some(RECOVERY_LABEL));
        assert_eq!(
            recovery_notice(&mut state, true, 150).unwrap().opened_at,
            100,
            "stays one notice while open"
        );
        let released = recovery_notice(&mut state, false, 200).unwrap();
        assert_eq!(released.released_at, Some(200));
        assert_eq!(released.override_label, None);
        assert!(recovery_notice(&mut state, false, 201 + RECENT_WINDOW_SECS).is_none());
        let reopened = recovery_notice(&mut state, true, 300 + RECENT_WINDOW_SECS).unwrap();
        assert_eq!(reopened.opened_at, 300 + RECENT_WINDOW_SECS);
        assert!(recovery_notice(&mut None, false, 1).is_none());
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
