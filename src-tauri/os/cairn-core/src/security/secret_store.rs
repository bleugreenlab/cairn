use std::sync::{mpsc, Arc, Mutex, MutexGuard, OnceLock};
use std::time::Duration;

use cairn_secret_store::custody::{KeyCustody, KeyRead};
use cairn_secret_store::{
    Dek, HealthKind, HealthRecord, LegacySource, Outstanding, OutstandingState, Reopened,
    SealedFileStore, SecretBackend, StoreState, Unavailable, DEFAULT_DEADLINE,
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
const RETRY_LABEL: &str = "Try again";
const DESKTOP_ONLY: &str = "This is done in the Cairn desktop app, which asks for Touch ID: open Settings, then Secret store.";

static STORE: OnceLock<Arc<SealedFileStore>> = OnceLock::new();
static ANNOUNCER: OnceLock<Arc<dyn EventEmitter>> = OnceLock::new();
static RECOVERY_NOTICE: Mutex<Option<Notice>> = Mutex::new(None);
static MIGRATION_NOTICE: Mutex<Option<MigrationNotice>> = Mutex::new(None);
static PROVIDER_RUNNER: Mutex<Runner> = Mutex::new(Runner {
    active: false,
    again: None,
});
static OTHERS_RUNNER: Mutex<Runner> = Mutex::new(Runner {
    active: false,
    again: None,
});
static PROVIDER_RETRY: Mutex<Runner> = Mutex::new(Runner {
    active: false,
    again: None,
});
const FIRST_PROVIDER_RETRY: Duration = Duration::from_secs(1);
const LONGEST_PROVIDER_RETRY: Duration = Duration::from_secs(5 * 60);
static PROVIDER_PASS: OnceLock<Box<dyn Fn(bool) + Send + Sync>> = OnceLock::new();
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

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct CredentialsLeft {
    pub waiting: Vec<String>,
    pub enter_again: Vec<String>,
    pub originals: Vec<String>,
}

fn sort_credentials(outstanding: Vec<Outstanding>) -> CredentialsLeft {
    let mut left = CredentialsLeft::default();
    for entry in outstanding {
        let label = entry
            .label
            .unwrap_or_else(|| format!("everything in {}", entry.source));
        match entry.state {
            OutstandingState::NeedsReentry(_) => left.enter_again.push(label),
            OutstandingState::OriginalRemains(_) => left.originals.push(label),
            OutstandingState::Failed(reason)
            | OutstandingState::Unlisted(Some(reason))
            | OutstandingState::Listing {
                last_error: Some(reason),
                ..
            } => left.waiting.push(format!("{label} ({reason})")),
            OutstandingState::Unlisted(None)
            | OutstandingState::Listing { .. }
            | OutstandingState::Waiting
            | OutstandingState::Reading { .. } => left.waiting.push(label),
        }
    }
    left
}

// WHY: with no place registered, an empty answer would mean that nothing was looked for. Test builds
// never register one.
pub(crate) fn credentials_left() -> Result<CredentialsLeft, String> {
    if migration::sources().is_empty() && !cfg!(any(test, feature = "test-utils")) {
        return Err("Cairn cannot tell whether a credential is still waiting in an old place, because none of those places is known here".into());
    }
    outstanding_migrations()
        .map(sort_credentials)
        .map_err(|error| format!("The secret store cannot be read: {}", error.reason()))
}

pub fn retry_credentials() {
    start_migration(true);
}

pub(crate) fn forget_original(
    locator: &cairn_secret_store::Locator,
) -> Result<bool, cairn_secret_store::StoreError> {
    let Some(store) = STORE.get() else {
        return Ok(false);
    };
    let mut forgotten = false;
    for source in migration::sources() {
        forgotten |= store.forget_original(source, locator)?;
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
    start_provider_passes(retry_failed);
    start_passes(&OTHERS_RUNNER, retry_failed, migrate_others);
}

fn start_provider_passes(retry_failed: bool) {
    start_passes(&PROVIDER_RUNNER, retry_failed, migrate_providers);
    run_passes(
        &PROVIDER_RETRY,
        true,
        |_| retry_providers_until_moved(),
        || None,
    );
}

// WHY: starts the provider's runner and no other: a retry nobody asked for must not raise a
// keychain prompt.
fn retry_providers_until_moved() {
    let Some(store) = STORE.get() else {
        return;
    };
    let mut delay = FIRST_PROVIDER_RETRY;
    loop {
        std::thread::sleep(delay);
        if store.state() != StoreState::Ready {
            delay = match store.reopen_without_prompting() {
                Reopened::Open => FIRST_PROVIDER_RETRY,
                Reopened::StillClosed => (delay * 2).min(LONGEST_PROVIDER_RETRY),
                Reopened::NeedsPerson => return,
            };
            continue;
        }
        if !provider_move_unfinished() {
            return;
        }
        // WHY: a pass can wait a long time for a lease; asking for another meanwhile would run it
        // straight after, with no pause.
        if lock(&PROVIDER_RUNNER).active {
            continue;
        }
        start_passes(&PROVIDER_RUNNER, true, migrate_providers);
        delay = (delay * 2).min(LONGEST_PROVIDER_RETRY);
    }
}

// WHY: the state is checked first because reading a locked store asks for its key, which can prompt.
// A store that opens later starts a new pass itself.
fn provider_move_unfinished() -> bool {
    let (Some(store), Some(source)) = (STORE.get(), migration::provider()) else {
        return false;
    };
    store.state() == StoreState::Ready
        && store.outstanding().map_or(true, |left| {
            left.iter().any(|left| {
                left.source == source.name()
                    && !matches!(left.state, OutstandingState::NeedsReentry(_))
            })
        })
}

fn start_passes(runner: &'static Mutex<Runner>, retry_failed: bool, pass: fn(bool)) {
    run_passes(runner, retry_failed, pass, || {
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

fn migrate_source(store: &SealedFileStore, source: &dyn LegacySource, retry_failed: bool) {
    let moved = super::broker::store::migrate(store, source, retry_failed, &|| {
        announce_change();
    });
    if let Err(error) = moved {
        log::warn!(
            "credentials in {} are not in the secret store yet: {error}",
            source.name()
        );
    }
}

// WHY: reported before the move as well, because the move can wait on another process's lease and
// an installation that has already moved has nothing to wait for.
fn migrate_providers(retry_failed: bool) {
    let Some(store) = STORE.get() else {
        return;
    };
    let report = || {
        if let Some(pass) = PROVIDER_PASS.get() {
            pass(provider_logins_readable(store));
        }
    };
    report();
    if store.state() == StoreState::Ready {
        if let Some(source) = migration::provider() {
            migrate_source(store, source, retry_failed);
            report();
        }
    }
    announce_change();
}

fn provider_logins_readable(store: &SealedFileStore) -> bool {
    let Some(source) = migration::provider() else {
        return store.state() == StoreState::Ready;
    };
    store.state() == StoreState::Ready
        && store.outstanding().is_ok_and(|left| {
            left.iter()
                .filter(|left| left.source == source.name())
                .all(|left| {
                    matches!(
                        left.state,
                        OutstandingState::NeedsReentry(_) | OutstandingState::OriginalRemains(_)
                    )
                })
        })
}

fn migrate_others(retry_failed: bool) {
    let Some(store) = STORE.get() else {
        return;
    };
    for source in migration::others() {
        migrate_source(store, source, retry_failed);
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
        &cairn_secret_store::SlotMeta,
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
        &cairn_secret_store::SlotMeta,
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
    provider_pass: impl Fn(bool) + Send + Sync + 'static,
    after_migration: impl Fn() + Send + Sync + 'static,
) -> Arc<dyn HoldSource> {
    let _ = ANNOUNCER.set(emitter.clone());
    let _ = PROVIDER_PASS.set(Box::new(provider_pass));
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
                start_provider_passes(false);
                if store.state() == StoreState::Ready {
                    start_passes(&OTHERS_RUNNER, false, migrate_others);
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
        super::broker::store::BrokerAccountSecrets::default(),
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
        super::broker::store::BrokerAccountSecrets::default(),
    ));
}

#[cfg(any(test, feature = "test-utils"))]
pub fn open_for_test() -> Arc<SealedFileStore> {
    let store = STORE
        .get_or_init(|| {
            let home = tempfile::tempdir().expect("a temporary home").keep();
            Arc::new(SealedFileStore::open(
                home,
                Arc::new(cairn_secret_store::custody::MemoryCustody::new()),
                DEFAULT_DEADLINE,
            ))
        })
        .clone();
    cairn_models::accounts::install_account_secrets(Arc::new(
        super::broker::store::BrokerAccountSecrets::default(),
    ));
    store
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
    store.govern(&migration::sources());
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
        if let Some(store) = STORE.get() {
            let locked = store.health().is_some_and(|record| {
                record.kind == HealthKind::Locked && hold_id == health_hold_id(&record)
            });
            if locked {
                return open_on_request(store.clone());
            }
        }
        Err(DESKTOP_ONLY.into())
    }
}

// WHY: a thread of its own: the key read can wait on a person's keychain prompt. Whatever waits for
// the store hears of its opening through the health listener.
fn open_on_request(store: Arc<SealedFileStore>) -> Result<(), String> {
    std::thread::Builder::new()
        .name("secret-store-open".into())
        .spawn(move || {
            if let Err(error) = store.open_now() {
                log::warn!("the secret store did not open when asked: {error}");
            }
        })
        .map(|_| ())
        .map_err(|error| format!("The secret store could not be asked to open: {error}"))
}

fn health_hold_id(record: &HealthRecord) -> String {
    format!("{HOLD_PREFIX}{}", record.id)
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
            .then(|| RETRY_LABEL.to_string()),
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
    let reason = match record.kind {
        HealthKind::Locked => format!(
            "Sign-ins and other stored secrets are unavailable because the secret store is locked: {} Sessions waiting for a sign-in continue by themselves once it opens.",
            record.reason
        ),
        HealthKind::KeyLost | HealthKind::Corrupt => record.reason.clone(),
    };
    let label = match record.kind {
        HealthKind::Locked => Some(RETRY_LABEL),
        HealthKind::KeyLost => Some(RESET_LABEL),
        HealthKind::Corrupt => None,
    };
    Some(Hold {
        id: health_hold_id(record),
        project_id: None,
        reason,
        expected_release: Some(ExpectedRelease::Text(release.into())),
        override_label: label
            .filter(|_| record.released_at.is_none())
            .map(str::to_string),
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

#[cfg(all(test, unix))]
mod reopen_tests;
#[cfg(test)]
mod tests;
