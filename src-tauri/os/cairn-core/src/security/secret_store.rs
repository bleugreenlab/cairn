use std::sync::{mpsc, Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use cairn_secret_store::custody::{KeyCustody, KeyRead};
use cairn_secret_store::{
    Dek, HealthKind, HealthRecord, LegacySource, Outstanding, OutstandingState, SealedFileStore,
    SecretBackend, StoreState, Unavailable, DEFAULT_DEADLINE,
};
use tokio::sync::watch;

use crate::notifications::{ExpectedRelease, Hold, HoldSource, HOLDS_TABLE, RECENT_WINDOW_SECS};
use cairn_core_base::services::EventEmitter;
use cairn_db::storage::LocalDb;

use super::secret_store_escrow::{self, RecoveryCodeConfirmation};
use super::secret_store_migration as migration;

const SOURCE: &str = "secret_store_key";
const HOLD_PREFIX: &str = "secret-store:";
const RESET_LABEL: &str = "Reset secret store";
const RECOVERY_HOLD: &str = "secret-store:recovery-code";
const RECOVERY_LABEL: &str = "Set up a recovery code";
const MIGRATION_HOLD: &str = "secret-store:migration";
const READ_HEALTH_FILE: &str = "keychain-read-health.json";
const MIGRATION_LABEL: &str = "Try again";
const DESKTOP_ONLY: &str = "This is done in the Cairn desktop app, which asks for Touch ID: open Settings, then Secret store.";

static STORE: OnceLock<Arc<SealedFileStore>> = OnceLock::new();
static ANNOUNCER: OnceLock<Arc<dyn EventEmitter>> = OnceLock::new();
static RECOVERY_NOTICE: Mutex<Option<Notice>> = Mutex::new(None);
static MIGRATION_NOTICE: Mutex<Option<MigrationNotice>> = Mutex::new(None);
static RUNNER: Mutex<Runner> = Mutex::new(Runner {
    active: false,
    again: None,
});
static AFTER_MIGRATION: OnceLock<Box<dyn Fn() + Send + Sync>> = OnceLock::new();

struct Runner {
    active: bool,
    again: Option<bool>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn change_sender() -> &'static watch::Sender<u64> {
    static CHANGES: OnceLock<watch::Sender<u64>> = OnceLock::new();
    CHANGES.get_or_init(|| watch::Sender::new(0))
}

pub(crate) fn changes() -> watch::Receiver<u64> {
    change_sender().subscribe()
}

pub fn outstanding_migrations() -> Result<Vec<Outstanding>, Unavailable> {
    STORE
        .get()
        .ok_or_else(|| Unavailable::new("the secret store has not been opened yet"))?
        .outstanding()
}

pub(crate) fn forget_original(
    locator: &cairn_secret_store::Locator,
) -> Result<bool, cairn_secret_store::StoreError> {
    let Some(store) = STORE.get() else {
        return Ok(false);
    };
    let mut forgotten = false;
    for source in migration::sources() {
        forgotten |= store.forget_original(*source, locator)?;
    }
    Ok(forgotten)
}

pub(crate) fn nudge_migration() {
    if migration::sources().is_empty() {
        return;
    }
    if outstanding_migrations().is_ok_and(|left| !left.is_empty()) {
        start_migration(false);
    }
}

fn start_migration(retry_failed: bool) {
    run_passes(&RUNNER, retry_failed, migrate_once, || {
        watch_for_stalls(DEFAULT_DEADLINE, current_reason, || {
            if let Some(emitter) = ANNOUNCER.get() {
                announce(&**emitter);
            }
        })
    });
}

// WHY: a thread of its own: a source can wait on a person's keychain prompt.
fn run_passes(
    runner: &'static Mutex<Runner>,
    retry_failed: bool,
    pass: impl Fn(bool) + Send + 'static,
    watch: impl FnOnce() -> Option<mpsc::Sender<()>>,
) {
    {
        let mut runner = lock(runner);
        if runner.active {
            runner.again = Some(retry_failed || runner.again == Some(true));
            return;
        }
        runner.active = true;
    }
    let watching = watch();
    let spawned = std::thread::Builder::new()
        .name("secret-store-migration".into())
        .spawn(move || {
            let _watching = watching;
            let mut retry = retry_failed;
            loop {
                let pass = std::panic::AssertUnwindSafe(|| pass(retry));
                if std::panic::catch_unwind(pass).is_err() {
                    log::error!("moving credentials into the secret store panicked");
                }
                let mut runner = lock(runner);
                match runner.again.take() {
                    Some(again) => retry = again,
                    None => {
                        runner.active = false;
                        return;
                    }
                }
            }
        });
    if let Err(error) = spawned {
        log::error!("credentials could not start moving into the secret store: {error}");
        lock(runner).active = false;
    }
}

// WHY: a stall is only time passing, so nothing else would announce the notice it opens. The
// watch ends when the returned sender is dropped.
fn watch_for_stalls(
    every: Duration,
    reason: impl Fn() -> Option<String> + Send + 'static,
    announce: impl Fn() + Send + 'static,
) -> Option<mpsc::Sender<()>> {
    let (running, ended) = mpsc::channel::<()>();
    let spawned = std::thread::Builder::new()
        .name("secret-store-migration-watch".into())
        .spawn(move || {
            let mut shown = None;
            while ended.recv_timeout(every) == Err(mpsc::RecvTimeoutError::Timeout) {
                let now = reason();
                if now != shown {
                    announce();
                    shown = now;
                }
            }
        });
    if let Err(error) = &spawned {
        log::warn!("a stalled credential move will not be announced: {error}");
    }
    spawned.is_ok().then_some(running)
}

fn current_reason() -> Option<String> {
    let store = STORE.get()?;
    migration_reason(
        &store.outstanding().unwrap_or_default(),
        &migration::left_behind(store),
    )
}

fn migrate_once(retry_failed: bool) {
    let Some(store) = STORE.get() else {
        return;
    };
    for source in migration::sources() {
        let moved = super::broker::store::migrate(store, &**source, retry_failed, &|| {
            announce_change();
        });
        if let Err(error) = moved {
            log::warn!(
                "credentials in {} are not in the secret store yet: {error}",
                source.name()
            );
        }
    }
    if store.state() == StoreState::Ready {
        if let Some(after) = AFTER_MIGRATION.get() {
            after();
        }
    }
    announce_change();
}

pub fn backend() -> Option<Arc<dyn SecretBackend>> {
    STORE
        .get()
        .map(|store| store.clone() as Arc<dyn SecretBackend>)
}

pub(crate) fn home() -> Result<std::path::PathBuf, String> {
    sealed()?
        .path()
        .parent()
        .map(std::path::Path::to_path_buf)
        .ok_or_else(|| "The secret store has no home folder.".to_string())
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

    if let Some(store) = STORE.get() {
        return visit_export_secrets_in(store, visit);
    }
    // WHY: until the store opens, nobody knows whether an older place still holds credentials.
    let nothing_to_move = migration::sources().is_empty();
    match std::fs::symlink_metadata(home.join(cairn_secret_store::SECRET_STORE_FILE)) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && nothing_to_move => Ok(()),
        _ => Err(ExportError::scrub()),
    }
}

// WHY: a missing file is not an empty store: the slot listing still refuses while a credential waits
// to move into it.
pub(crate) fn visit_export_secrets_in(
    store: &SealedFileStore,
    visit: impl FnMut(
        &cairn_common::workspace_teardown::SecretLocator,
        &[u8],
    ) -> Result<(), cairn_common::workspace_teardown::ExportError>,
) -> Result<(), cairn_common::workspace_teardown::ExportError> {
    const MAX_SEALED_BYTES: u64 = 16 * 1024 * 1024;
    match std::fs::symlink_metadata(store.path()) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Ok(meta) if meta.is_file() && meta.len() <= MAX_SEALED_BYTES => {}
        _ => return Err(cairn_common::workspace_teardown::ExportError::scrub()),
    }
    super::broker::store::visit_export_secrets(store, visit)
}

pub(crate) fn announce_change() {
    change_sender().send_modify(|revision| *revision += 1);
    if let Some(emitter) = ANNOUNCER.get() {
        announce(&**emitter);
    }
}

// WHY: opened on a thread of its own, because a keychain that waits on the operator must never
// hold up startup.
pub fn start(
    emitter: Arc<dyn EventEmitter>,
    db: Arc<LocalDb>,
    after_migration: impl Fn() + Send + Sync + 'static,
) -> Arc<dyn HoldSource> {
    let _ = ANNOUNCER.set(emitter.clone());
    let _ = AFTER_MIGRATION.set(Box::new(after_migration));
    migration::set_database(db.clone());
    let runtime = tokio::runtime::Handle::current();
    let opened = std::thread::Builder::new()
        .name("secret-store-open".into())
        .spawn(move || {
            let _ = std::fs::remove_file(cairn_common::paths::cairn_home().join(READ_HEALTH_FILE));
            let store = STORE.get_or_init(|| Arc::new(open()));
            let refresh = move || {
                let db = db.clone();
                if store.state() == StoreState::Ready {
                    start_migration(false);
                }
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

// WHY: a moving installation's store must stay byte for byte what it was, so no older credential
// place is registered here. Nothing then starts a migration, and `outstanding_migrations` proves
// nothing in this process: the move checks it before going quiet.
pub fn open_for_move() {
    let opened = std::thread::Builder::new()
        .name("secret-store-open".into())
        .spawn(|| {
            STORE.get_or_init(|| Arc::new(open_sealed()));
        });
    if let Err(error) = opened {
        log::error!("the secret store could not be opened: {error}");
    }
    cairn_models::accounts::install_account_secrets(Arc::new(
        super::broker::store::BrokerAccountSecrets,
    ));
}

#[cfg(any(test, feature = "test-utils"))]
pub fn open_for_test() -> Arc<SealedFileStore> {
    STORE
        .get_or_init(|| {
            let home = tempfile::tempdir().expect("a temporary home").keep();
            Arc::new(SealedFileStore::open(
                home,
                Arc::new(cairn_secret_store::custody::MemoryCustody::new()),
                DEFAULT_DEADLINE,
            ))
        })
        .clone()
}

#[cfg(any(test, feature = "test-utils"))]
pub struct BrokenStore {
    path: std::path::PathBuf,
    bytes: Vec<u8>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Drop for BrokenStore {
    fn drop(&mut self) {
        std::fs::write(&self.path, &self.bytes).expect("the test store is restored");
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn break_for_test() -> BrokenStore {
    open_for_test();
    let path = STORE.get().expect("an open test store").path();
    let bytes = std::fs::read(&path).expect("the test store file");
    std::fs::write(&path, "damaged").expect("the test store is damaged");
    BrokenStore { path, bytes }
}

fn open_sealed() -> SealedFileStore {
    let custody: Arc<dyn KeyCustody> =
        match cairn_secret_store::custody::for_platform(cairn_common::paths::env_str()) {
            Ok(custody) => custody,
            Err(reason) => Arc::new(NoCustody(reason)),
        };
    SealedFileStore::open(cairn_common::paths::cairn_home(), custody, DEFAULT_DEADLINE)
}

fn open() -> SealedFileStore {
    let store = open_sealed();
    let sources: Vec<&dyn LegacySource> = migration::sources()
        .iter()
        .map(|source| &**source as &dyn LegacySource)
        .collect();
    store.govern(&sources);
    store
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
        let moving = match store.state() {
            StoreState::Ready => {
                migration_notice(&mut lock(&MIGRATION_NOTICE), current_reason(), now)
            }
            _ => None,
        };
        health.into_iter().chain(notice).chain(moving).collect()
    }

    fn override_hold(&self, hold_id: &str) -> Result<(), String> {
        if hold_id == MIGRATION_HOLD {
            start_migration(true);
            return Ok(());
        }
        Err(DESKTOP_ONLY.into())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct MigrationNotice {
    reason: String,
    opened_at: i64,
    released_at: Option<i64>,
}

fn migration_reason(outstanding: &[Outstanding], left_behind: &[String]) -> Option<String> {
    let mut waiting = Vec::new();
    for left in outstanding {
        let label = left.label.as_deref().unwrap_or("stored credentials");
        match &left.state {
            OutstandingState::Reading { since } | OutstandingState::Listing { since, .. }
                if since.elapsed() >= DEFAULT_DEADLINE =>
            {
                waiting.push(format!(
                    "{label} (waiting for the keychain; approve its prompt on the desktop)"
                ))
            }
            OutstandingState::Failed(reason)
            | OutstandingState::Unlisted(Some(reason))
            | OutstandingState::Listing {
                last_error: Some(reason),
                ..
            } => waiting.push(format!("{label} ({reason})")),
            OutstandingState::NeedsReentry(reason) => {
                waiting.push(format!("{label} ({reason}; enter it again)"))
            }
            OutstandingState::OriginalRemains(Some(reason)) => waiting.push(format!(
                "{label} (moved, but its old copy could not be removed: {reason})"
            )),
            _ => {}
        }
    }
    let mut parts = Vec::new();
    if !waiting.is_empty() {
        parts.push(format!(
            "Cairn is moving stored credentials from this machine's keychain into its secret store. Nothing was lost. Still to finish: {}.",
            waiting.join("; ")
        ));
    }
    if !left_behind.is_empty() {
        parts.push(format!(
            "These sign-ins belong to this machine's main Cairn home and were not copied here, so sign in again: {}.",
            left_behind.join(", ")
        ));
    }
    (!parts.is_empty()).then(|| parts.join(" "))
}

fn migration_notice(
    state: &mut Option<MigrationNotice>,
    reason: Option<String>,
    now: i64,
) -> Option<Hold> {
    match (reason, state.as_mut()) {
        (Some(reason), Some(notice)) if notice.released_at.is_none() => notice.reason = reason,
        (Some(reason), _) => {
            *state = Some(MigrationNotice {
                reason,
                opened_at: now,
                released_at: None,
            })
        }
        (None, Some(notice)) if notice.released_at.is_none() => notice.released_at = Some(now),
        (None, _) => {}
    }
    let notice = state.as_ref().filter(|notice| {
        notice
            .released_at
            .is_none_or(|at| at >= now - RECENT_WINDOW_SECS)
    })?;
    Some(Hold {
        id: MIGRATION_HOLD.into(),
        project_id: None,
        reason: notice.reason.clone(),
        expected_release: Some(ExpectedRelease::Text(
            "After every credential is in the secret store".into(),
        )),
        override_label: notice
            .released_at
            .is_none()
            .then(|| MIGRATION_LABEL.to_string()),
        source_uri: None,
        opened_at: notice.opened_at,
        released_at: notice.released_at,
    })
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
    fn the_migration_notice_names_what_is_left_and_releases_when_nothing_is() {
        let left = |label: &str, state| Outstanding {
            source: "keychain",
            label: Some(label.into()),
            state,
        };
        let stalled = std::time::Instant::now()
            .checked_sub(DEFAULT_DEADLINE)
            .unwrap();
        let ordinary = [
            left("queued", OutstandingState::Waiting),
            left(
                "in progress",
                OutstandingState::Reading {
                    since: std::time::Instant::now(),
                },
            ),
            left("being removed", OutstandingState::OriginalRemains(None)),
        ];
        assert_eq!(
            migration_reason(&ordinary, &[]),
            None,
            "progress is no notice"
        );

        let reason = migration_reason(
            &[
                left("KEY for linear", OutstandingState::Failed("denied".into())),
                left(
                    "KEY for github",
                    OutstandingState::Reading { since: stalled },
                ),
            ],
            &["notion".into()],
        )
        .unwrap();
        for named in ["KEY for linear", "KEY for github", "notion"] {
            assert!(reason.contains(named), "{reason}");
        }

        let listing = |since, last_error: Option<&str>| {
            migration_reason(
                &[Outstanding {
                    source: "keychain",
                    label: None,
                    state: OutstandingState::Listing {
                        since,
                        last_error: last_error.map(str::to_string),
                    },
                }],
                &[],
            )
        };
        let now = std::time::Instant::now();
        assert_eq!(listing(now, None), None);
        assert!(listing(now, Some("locked")).unwrap().contains("locked"));
        assert!(listing(stalled, None)
            .unwrap()
            .contains("approve its prompt"));

        let mut state = None;
        let opened = migration_notice(&mut state, Some(reason), 100).unwrap();
        assert_eq!(opened.override_label.as_deref(), Some(MIGRATION_LABEL));
        let fewer = migration_notice(&mut state, Some("one left".into()), 150).unwrap();
        assert_eq!((fewer.opened_at, fewer.reason.as_str()), (100, "one left"));
        let released = migration_notice(&mut state, None, 200).unwrap();
        assert_eq!(
            (released.released_at, released.override_label),
            (Some(200), None)
        );
        assert!(migration_notice(&mut state, None, 201 + RECENT_WINDOW_SECS).is_none());
    }

    #[tokio::test]
    async fn a_source_that_blocks_on_async_work_holds_up_only_its_own_thread() {
        static TEST_RUNNER: Mutex<Runner> = Mutex::new(Runner {
            active: false,
            again: None,
        });
        const LIMIT: Duration = Duration::from_secs(30);
        let runtime = tokio::runtime::Handle::current();
        let (answer, answered) = watch::channel(false);
        let (passed, mut passes) = tokio::sync::mpsc::unbounded_channel();
        let (announced, mut announcements) = tokio::sync::mpsc::unbounded_channel();
        let stalled = Arc::new(Mutex::new(None));
        let reading = stalled.clone();
        let pass = move |retry| {
            let mut answered = answered.clone();
            *lock(&reading) = Some("waiting".to_string());
            runtime
                .block_on(async { answered.wait_for(|done| *done).await.map(|_| ()) })
                .unwrap();
            *lock(&reading) = None;
            passed.send(retry).unwrap();
        };
        run_passes(&TEST_RUNNER, false, pass, || {
            watch_for_stalls(
                Duration::from_millis(5),
                move || lock(&stalled).clone(),
                move || {
                    let _ = announced.send(());
                },
            )
        });
        run_passes(&TEST_RUNNER, true, |_| unreachable!(), || unreachable!());
        tokio::time::timeout(LIMIT, announcements.recv())
            .await
            .expect("the stall is announced")
            .unwrap();
        assert!(passes.try_recv().is_err());

        answer.send(true).unwrap();
        for retry in [false, true] {
            let ran = tokio::time::timeout(LIMIT, passes.recv()).await.unwrap();
            assert_eq!(ran, Some(retry));
        }
    }

    #[test]
    fn a_stall_that_begins_before_the_watcher_runs_is_announced_once() {
        let (checked, events) = mpsc::channel();
        let announced = checked.clone();
        let _running = watch_for_stalls(
            Duration::from_millis(1),
            move || {
                let _ = checked.send("checked");
                Some("waiting".to_string())
            },
            move || {
                let _ = announced.send("announced");
            },
        )
        .expect("the watcher starts");
        let seen: Vec<_> = (0..4)
            .map(|_| events.recv_timeout(Duration::from_secs(30)).unwrap())
            .collect();
        assert_eq!(seen, ["checked", "announced", "checked", "checked"]);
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
