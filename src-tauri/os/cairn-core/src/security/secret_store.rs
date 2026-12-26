use std::sync::{Arc, Mutex, OnceLock};

use cairn_secret_store::custody::{KeyCustody, KeyRead};
use cairn_secret_store::{
    Dek, HealthKind, HealthRecord, SealedFileStore, SecretBackend, StoreState, DEFAULT_DEADLINE,
};

use crate::notifications::{ExpectedRelease, Hold, HoldSource, HOLDS_TABLE, RECENT_WINDOW_SECS};
use cairn_core_base::services::EventEmitter;
use cairn_db::storage::LocalDb;

use super::secret_store_escrow::{self, RecoveryCodeConfirmation};

const SOURCE: &str = "secret_store_key";
const HOLD_PREFIX: &str = "secret-store:";
const RESET_LABEL: &str = "Reset secret store";
const RECOVERY_HOLD: &str = "secret-store:recovery-code";
const RECOVERY_LABEL: &str = "Set up a recovery code";
const DESKTOP_ONLY: &str = "This is done in the Cairn desktop app, which asks for Touch ID: open Settings, then Secret store.";

static STORE: OnceLock<Arc<SealedFileStore>> = OnceLock::new();
static ANNOUNCER: OnceLock<Arc<dyn EventEmitter>> = OnceLock::new();
static RECOVERY_NOTICE: Mutex<Option<Notice>> = Mutex::new(None);

pub fn backend() -> Option<Arc<dyn SecretBackend>> {
    STORE
        .get()
        .map(|store| store.clone() as Arc<dyn SecretBackend>)
}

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

pub(crate) fn announce_change() {
    if let Some(emitter) = ANNOUNCER.get() {
        announce(&**emitter);
    }
}

// WHY: opened on a thread of its own, because a keychain that waits on the operator must never
// hold up startup.
pub fn start(emitter: Arc<dyn EventEmitter>, db: Arc<LocalDb>) -> Arc<dyn HoldSource> {
    let _ = ANNOUNCER.set(emitter.clone());
    let runtime = tokio::runtime::Handle::current();
    let opened = std::thread::Builder::new()
        .name("secret-store-open".into())
        .spawn(move || {
            let store = STORE.get_or_init(|| Arc::new(open()));
            let refresh = move || {
                let db = db.clone();
                cairn_common::task::spawn_on(&runtime, async move {
                    secret_store_escrow::refresh_confirmation(&db, store).await;
                    announce_change();
                });
            };
            store.set_health_listener(refresh.clone());
            refresh();
        });
    if let Err(error) = opened {
        log::error!("the secret store could not be opened: {error}");
    }
    cairn_models::accounts::install_account_secrets(Arc::new(
        super::broker::store::BrokerAccountSecrets,
    ));
    Arc::new(Health { _emitter: emitter })
}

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
        let confirmation = match store.state() {
            StoreState::Ready => store
                .escrow_status()
                .ok()
                .and_then(|status| secret_store_escrow::cached_confirmation(&status)),
            _ => None,
        };
        let notice = confirmation.and_then(|confirmation| {
            let mut state = RECOVERY_NOTICE
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            recovery_notice(&mut state, confirmation, now)
        });
        health.into_iter().chain(notice).collect()
    }

    fn override_hold(&self, _hold_id: &str) -> Result<(), String> {
        Err(DESKTOP_ONLY.into())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Notice {
    opened_at: i64,
    released_at: Option<i64>,
    pending_confirmation: bool,
}

fn recovery_notice(
    state: &mut Option<Notice>,
    confirmation: RecoveryCodeConfirmation,
    now: i64,
) -> Option<Hold> {
    let pending = confirmation == RecoveryCodeConfirmation::Pending;
    let owed = pending || confirmation == RecoveryCodeConfirmation::Missing;
    let open = state.is_some_and(|notice| notice.released_at.is_none());
    match (owed, open) {
        (true, false) => {
            *state = Some(Notice {
                opened_at: now,
                released_at: None,
                pending_confirmation: pending,
            })
        }
        (true, true) => {
            if let Some(notice) = state.as_mut() {
                notice.pending_confirmation = pending;
            }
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
        reason: if notice.pending_confirmation {
            "The current recovery code was issued but not confirmed as saved. Issuing a new code replaces it."
        } else {
            "Your secret store has no recovery code. Set one up so its secrets can be restored if this machine is lost."
        }.into(),
        expected_release: Some(ExpectedRelease::Text(
            "After the current recovery code is confirmed in Settings, Secret store".into(),
        )),
        override_label: notice.released_at.is_none().then(|| {
            if notice.pending_confirmation { "Issue a new recovery code" } else { RECOVERY_LABEL }.to_string()
        }),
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
        use RecoveryCodeConfirmation::*;
        let opened = recovery_notice(&mut state, Missing, 100).unwrap();
        assert_eq!(opened.id, RECOVERY_HOLD);
        assert_eq!(opened.override_label.as_deref(), Some(RECOVERY_LABEL));
        assert_eq!(
            recovery_notice(&mut state, Pending, 150).unwrap().opened_at,
            100,
            "stays one notice while open"
        );
        let pending = recovery_notice(&mut state, Pending, 160).unwrap();
        assert!(pending.reason.contains("not confirmed as saved"));
        assert!(pending.released_at.is_none());
        let released = recovery_notice(&mut state, Confirmed, 200).unwrap();
        assert_eq!(released.released_at, Some(200));
        assert_eq!(released.override_label, None);
        assert!(recovery_notice(&mut state, Confirmed, 201 + RECENT_WINDOW_SECS).is_none());
        let reopened = recovery_notice(&mut state, Pending, 300 + RECENT_WINDOW_SECS).unwrap();
        assert_eq!(reopened.opened_at, 300 + RECENT_WINDOW_SECS);
        assert!(recovery_notice(&mut None, NotRecorded, 1).is_none());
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
