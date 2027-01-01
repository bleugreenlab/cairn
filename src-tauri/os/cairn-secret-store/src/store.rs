use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use crate::backend::{BrokerKey, CredentialAccess, SecretBackend, Unsealed};
use crate::backup::BackupSnapshot;
use crate::custody::{KeyCustody, KeyRead};
use crate::escrow::{
    EscrowKind, EscrowRecord, EscrowStatus, IssuedBy, RecoveryCodeRecord, RecoveryCodeStatus,
};
use crate::format::{self, DeletedRecord, GroupRecord, SlotRecord, StoreFile};
use crate::lease::{acquire_credential_lease, CredentialLease, DEFAULT_LEASE_WAIT};
use crate::migrate::Gates;
use crate::model::{
    Expected, Family, GroupGeneration, Locator, MigrationState, Presence, Scope, SecretRef,
    SlotMeta, SlotState, SlotValue, SlotWrite, StoreError, Unavailable,
};
use crate::recovery::{RecoveryCode, RecoveryKey};
use crate::restore::{
    self, RestoreKind, RestoreOptions, RestoreOutcome, RestoreRefusal, VerifiedBackup,
};
use crate::seal::{Dek, Keys};
use cairn_common::auth::SECRET_STORE_FILE;
use cairn_common::private_file::staged_prefix;

pub const DEFAULT_DEADLINE: Duration = Duration::from_secs(3);

pub(crate) const LEASE_SCOPE: &str = "secret-store";
const TIMEOUT_REASON: &str =
    "it did not answer; it may be locked or waiting for approval on the desktop";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreState {
    Starting,
    Ready,
    Locked(String),
    KeyLost,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reopened {
    Open,
    StillClosed,
    NeedsPerson,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HealthKind {
    Locked,
    KeyLost,
    Corrupt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthRecord {
    pub id: String,
    pub kind: HealthKind,
    pub reason: String,
    pub opened_at: i64,
    pub released_at: Option<i64>,
}

enum Phase {
    Starting,
    Ready(Arc<Keys>),
    Locked(String),
    KeyLost,
}

struct Inner {
    phase: Phase,
    loading: bool,
    health: Option<HealthRecord>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Stamp {
    len: u64,
    modified: Option<SystemTime>,
    identity: u64,
}

struct Cached {
    stamp: Stamp,
    file: Arc<StoreFile>,
}

type Listener = Arc<dyn Fn() + Send + Sync>;

pub(crate) struct Shared {
    pub(crate) home: PathBuf,
    custody: Arc<dyn KeyCustody>,
    deadline: Duration,
    inner: Mutex<Inner>,
    changed: Condvar,
    cache: Mutex<Option<Cached>>,
    listener: Mutex<Option<Listener>>,
    pub(crate) gates: Gates,
    #[cfg(test)]
    pub(crate) before_read_back: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

pub struct SealedFileStore {
    pub(crate) shared: Arc<Shared>,
}

enum StillShut {
    Closed,
    NeedsPerson,
}

enum Outcome {
    Ready(Arc<Keys>),
    Locked(String),
    KeyLost,
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

impl SealedFileStore {
    pub fn open(
        home: impl Into<PathBuf>,
        custody: Arc<dyn KeyCustody>,
        deadline: Duration,
    ) -> Self {
        let store = Self {
            shared: Arc::new(Shared {
                home: home.into(),
                custody,
                deadline,
                inner: Mutex::new(Inner {
                    phase: Phase::Starting,
                    loading: false,
                    health: None,
                }),
                changed: Condvar::new(),
                cache: Mutex::new(None),
                listener: Mutex::new(None),
                gates: Gates::default(),
                #[cfg(test)]
                before_read_back: Mutex::new(None),
            }),
        };
        let _ = store.shared.keys();
        store
    }

    pub fn path(&self) -> PathBuf {
        self.shared.path()
    }

    pub fn set_health_listener(&self, listener: impl Fn() + Send + Sync + 'static) {
        *lock(&self.shared.listener) = Some(Arc::new(listener));
    }

    pub fn health(&self) -> Option<HealthRecord> {
        lock(&self.shared.inner).health.clone()
    }

    pub fn custody_description(&self) -> String {
        self.shared.custody.describe()
    }

    pub fn open_now(&self) -> Result<(), Unavailable> {
        self.shared.keys().map(|_| ())
    }

    pub fn reopen_without_prompting(&self) -> Reopened {
        match self.shared.reopen_without_prompting() {
            Ok(_) => Reopened::Open,
            Err(StillShut::Closed) => Reopened::StillClosed,
            Err(StillShut::NeedsPerson) => Reopened::NeedsPerson,
        }
    }

    pub fn migration(&self, family: &str) -> Result<Option<MigrationState>, Unavailable> {
        let file = self.shared.snapshot()?;
        Ok(file.migrations.get(family).copied())
    }

    pub fn write<T>(
        &self,
        apply: impl FnOnce(&mut Transaction<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        self.shared.write(apply)
    }

    pub fn issue_recovery_code(
        &self,
        issued_by: &IssuedBy,
        replacing: Option<&str>,
    ) -> Result<RecoveryCode, StoreError> {
        self.shared.write(|tx| {
            let current = tx.recovery_code_id();
            if current.as_deref() != replacing {
                return Err(StoreError::Invalid(format!(
                    "the recovery code changed since this was asked for (it is now {}); refresh and issue again",
                    current.as_deref().unwrap_or("none")
                )));
            }
            Ok(tx.replace_recovery_code(issued_by))
        })
    }

    pub fn snapshot_bytes(&self) -> Result<Vec<u8>, Unavailable> {
        self.shared.capture_snapshot().map(|(bytes, _, _)| bytes)
    }

    pub(crate) fn capture(&self) -> Result<(Vec<u8>, StoreFile, Arc<Keys>), Unavailable> {
        self.shared.capture_snapshot()
    }

    pub fn snapshot_for_backup(&self) -> Result<(BackupSnapshot, EscrowStatus), Unavailable> {
        let (bytes, file, keys) = self.shared.capture_snapshot()?;
        let status = escrow_status_of(&file);
        Ok((BackupSnapshot::new(bytes, &file, keys), status))
    }

    pub fn escrow_status(&self) -> Result<EscrowStatus, Unavailable> {
        self.shared.snapshot().map(|file| escrow_status_of(&file))
    }

    pub fn restore(
        &self,
        backup: VerifiedBackup,
        options: RestoreOptions,
    ) -> Result<RestoreOutcome, RestoreRefusal> {
        self.shared.restore(backup, options)
    }

    pub fn reset_after_key_loss(&self) -> Result<PathBuf, String> {
        self.shared.reset_after_key_loss()
    }
}

impl Shared {
    fn path(&self) -> PathBuf {
        self.home.join(SECRET_STORE_FILE)
    }

    fn state(&self) -> StoreState {
        match &lock(&self.inner).phase {
            Phase::Starting => StoreState::Starting,
            Phase::Ready(_) => StoreState::Ready,
            Phase::Locked(reason) => StoreState::Locked(reason.clone()),
            Phase::KeyLost => StoreState::KeyLost,
        }
    }

    fn locked(&self, reason: &str) -> Unavailable {
        Unavailable::new(format!(
            "its data key, {}, cannot be read: {reason}. {}",
            self.custody.describe(),
            guidance()
        ))
    }

    fn key_lost(&self) -> Unavailable {
        Unavailable::new(format!(
            "the store exists but its data key, {}, is missing, so no stored secret can be read. Restore it with your recovery code in the desktop's Secret store settings, or reset the secret store there to start empty; the old file is kept beside it.",
            self.custody.describe()
        ))
    }

    pub(crate) fn keys(self: &Arc<Self>) -> Result<Arc<Keys>, Unavailable> {
        let mut inner = lock(&self.inner);
        match &inner.phase {
            Phase::Ready(keys) => return Ok(keys.clone()),
            Phase::KeyLost => return Err(self.key_lost()),
            Phase::Starting | Phase::Locked(_) => {}
        }
        if !inner.loading {
            inner.loading = true;
            let shared = self.clone();
            let spawned = std::thread::Builder::new()
                .name("secret-store-key".into())
                .spawn(move || shared.finish_load());
            if spawned.is_err() {
                inner.loading = false;
                let reason = "a key reader thread could not start".to_string();
                inner.phase = Phase::Locked(reason.clone());
                let changed = self.set_health(&mut inner, Some((HealthKind::Locked, &reason)));
                drop(inner);
                self.notify(changed);
                return Err(self.locked(&reason));
            }
        }
        let (mut inner, _) = self
            .changed
            .wait_timeout_while(inner, self.deadline, |inner| inner.loading)
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (result, changed) = match &inner.phase {
            Phase::Ready(keys) => (Ok(keys.clone()), false),
            Phase::KeyLost => (Err(self.key_lost()), false),
            Phase::Locked(reason) if !inner.loading => (Err(self.locked(reason)), false),
            Phase::Starting | Phase::Locked(_) => {
                inner.phase = Phase::Locked(TIMEOUT_REASON.into());
                let changed =
                    self.set_health(&mut inner, Some((HealthKind::Locked, TIMEOUT_REASON)));
                (Err(self.locked(TIMEOUT_REASON)), changed)
            }
        };
        drop(inner);
        self.notify(changed);
        result
    }

    fn finish_load(self: Arc<Self>) {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.load_key()))
            .unwrap_or_else(|_| Outcome::Locked("the key read panicked".into()));
        let ready = matches!(outcome, Outcome::Ready(_));
        let mut inner = lock(&self.inner);
        inner.loading = false;
        // WHY: the store can be reopened from its key file while this read waits on a prompt, and
        // the late answer must not close it.
        if matches!(inner.phase, Phase::Ready(_)) {
            self.changed.notify_all();
            return;
        }
        let changed = match outcome {
            Outcome::Ready(keys) => {
                inner.phase = Phase::Ready(keys);
                self.set_health(&mut inner, None)
            }
            Outcome::Locked(reason) => {
                let changed = self.set_health(&mut inner, Some((HealthKind::Locked, &reason)));
                inner.phase = Phase::Locked(reason);
                changed
            }
            Outcome::KeyLost => {
                inner.phase = Phase::KeyLost;
                let reason = self.key_lost().reason().to_string();
                self.set_health(&mut inner, Some((HealthKind::KeyLost, &reason)))
            }
        };
        self.changed.notify_all();
        drop(inner);
        self.notify(changed);
        if ready {
            let _ = self.snapshot();
        }
    }

    fn keys_with_access(
        self: &Arc<Self>,
        access: CredentialAccess,
    ) -> Result<Arc<Keys>, Unavailable> {
        match access {
            CredentialAccess::PromptAllowed => self.keys(),
            CredentialAccess::NoPrompt => self.keys_without_prompting(),
        }
    }

    fn keys_without_prompting(&self) -> Result<Arc<Keys>, Unavailable> {
        if let Ok(keys) = self.reopen_without_prompting() {
            return Ok(keys);
        }
        match &lock(&self.inner).phase {
            Phase::Ready(keys) => Ok(keys.clone()),
            Phase::Starting => Err(Unavailable::new("its data key is still being read")),
            Phase::Locked(reason) => Err(self.locked(reason)),
            Phase::KeyLost => Err(self.key_lost()),
        }
    }

    fn reopen_without_prompting(&self) -> Result<Arc<Keys>, StillShut> {
        if let Phase::Ready(keys) = &lock(&self.inner).phase {
            return Ok(keys.clone());
        }
        let keys = match self.custody.load_without_prompting() {
            None => return Err(StillShut::NeedsPerson),
            Some(KeyRead::Present(dek)) => Arc::new(Keys::derive(&dek)),
            Some(KeyRead::Absent | KeyRead::Unavailable(_)) => return Err(StillShut::Closed),
        };
        let Ok(local) = self.local_file(None) else {
            return Err(StillShut::Closed);
        };
        let sealed_under_it = local
            .metadata
            .is_some_and(|file| file.key_id == keys.key_id);
        let inner = lock(&self.inner);
        let opens = match &inner.phase {
            Phase::Ready(admitted) => return Ok(admitted.clone()),
            Phase::Starting => false,
            Phase::Locked(_) => sealed_under_it || !local.exists,
            Phase::KeyLost => sealed_under_it,
        };
        if !opens {
            return Err(StillShut::Closed);
        }
        self.admit(inner, keys.clone());
        let _ = self.read_file(&keys);
        Ok(keys)
    }

    fn unseal(&self, keys: &Keys, slot: &SecretRef) -> Result<Option<Unsealed>, Unavailable> {
        let file = self.read_file(keys)?;
        let Some(record) = file.slots.iter().find(|record| &record.slot_ref == slot) else {
            return Ok(None);
        };
        let (meta, value) = self.open_record(keys, record)?;
        Ok(Some(Unsealed { meta, value }))
    }

    fn load_key(&self) -> Outcome {
        match self.custody.load() {
            KeyRead::Present(dek) => {
                if !self.custody.leftovers().is_empty() {
                    if let Ok(_mint) = mint_lease(self.custody.as_ref(), Duration::ZERO) {
                        sweep_leftovers(self.custody.as_ref());
                    }
                }
                Outcome::Ready(Arc::new(Keys::derive(&dek)))
            }
            KeyRead::Unavailable(reason) => Outcome::Locked(reason),
            KeyRead::Absent => self.first_run(),
        }
    }

    fn first_run(&self) -> Outcome {
        let _mint = match self.mint_lease() {
            Ok(lease) => lease,
            Err(error) => return Outcome::Locked(error),
        };
        let _lease = match acquire_credential_lease(&self.home, LEASE_SCOPE, DEFAULT_LEASE_WAIT) {
            Ok(lease) => lease,
            Err(error) => return Outcome::Locked(error.to_string()),
        };
        match self.custody.load() {
            KeyRead::Present(dek) => return Outcome::Ready(Arc::new(Keys::derive(&dek))),
            KeyRead::Unavailable(reason) => return Outcome::Locked(reason),
            KeyRead::Absent => {}
        }
        match std::fs::symlink_metadata(self.path()) {
            Ok(_) => return Outcome::KeyLost,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Outcome::Locked(format!("the store file cannot be inspected: {error}"))
            }
        }
        self.mint_under_lease()
    }

    fn mint_under_lease(&self) -> Outcome {
        if let Err(error) = self.custody.create(&Dek::generate()) {
            return Outcome::Locked(format!("a new data key could not be stored: {error}"));
        }
        let dek = match self.custody.load() {
            KeyRead::Present(dek) => dek,
            KeyRead::Absent => return Outcome::Locked("a new data key did not persist".into()),
            KeyRead::Unavailable(reason) => return Outcome::Locked(reason),
        };
        let keys = Arc::new(Keys::derive(&dek));
        let mut empty = StoreFile::empty(&keys.key_id);
        empty.written_at = Some(now());
        empty.manifest = keys.manifest_tag(&format::manifest_aad(&empty));
        if let Err(error) = self.publish(&empty) {
            return Outcome::Locked(format!("the empty store could not be written: {error}"));
        }
        Outcome::Ready(keys)
    }

    fn mint_lease(&self) -> Result<CredentialLease, String> {
        let lease = mint_lease(self.custody.as_ref(), DEFAULT_LEASE_WAIT)?;
        sweep_leftovers(self.custody.as_ref());
        Ok(lease)
    }

    fn reset_after_key_loss(self: &Arc<Self>) -> Result<PathBuf, String> {
        if !matches!(lock(&self.inner).phase, Phase::KeyLost) {
            return Err("The secret store's key is not lost; there is nothing to reset.".into());
        }
        let _mint = self.mint_lease()?;
        let _lease = acquire_credential_lease(&self.home, LEASE_SCOPE, DEFAULT_LEASE_WAIT)
            .map_err(|error| error.to_string())?;
        if !matches!(self.custody.load(), KeyRead::Absent) {
            return Err("The data key is readable again or its holder is unavailable; reset refused. Restart Cairn to pick the key up.".into());
        }
        let orphan = self
            .home
            .join(format!("{SECRET_STORE_FILE}.orphaned-{}", now()));
        std::fs::rename(self.path(), &orphan)
            .map_err(|error| format!("cannot move the orphaned store aside: {error}"))?;
        *lock(&self.cache) = None;
        let outcome = self.mint_under_lease();
        let mut inner = lock(&self.inner);
        let changed = match outcome {
            Outcome::Ready(keys) => {
                inner.phase = Phase::Ready(keys);
                self.set_health(&mut inner, None)
            }
            Outcome::Locked(reason) => {
                let changed = self.set_health(&mut inner, Some((HealthKind::Locked, &reason)));
                inner.phase = Phase::Locked(reason.clone());
                drop(inner);
                self.notify(changed);
                return Err(format!(
                    "The orphaned store was moved aside, but a new key could not be made: {reason}"
                ));
            }
            Outcome::KeyLost => unreachable!("minting never reports a lost key"),
        };
        drop(inner);
        self.notify(changed);
        Ok(orphan)
    }

    fn set_health(&self, inner: &mut Inner, failure: Option<(HealthKind, &str)>) -> bool {
        let before = inner.health.clone();
        match failure {
            Some((kind, reason)) => {
                let reason = match kind {
                    HealthKind::Locked => self.locked(reason).reason().to_string(),
                    HealthKind::KeyLost | HealthKind::Corrupt => reason.to_string(),
                };
                let open = inner
                    .health
                    .as_ref()
                    .filter(|record| record.released_at.is_none());
                inner.health = Some(HealthRecord {
                    id: open.map_or_else(|| uuid::Uuid::new_v4().to_string(), |r| r.id.clone()),
                    opened_at: open.map_or_else(now, |r| r.opened_at),
                    kind,
                    reason,
                    released_at: None,
                });
            }
            None => {
                if let Some(record) = &mut inner.health {
                    if record.released_at.is_none() {
                        record.released_at = Some(now());
                    }
                }
            }
        }
        inner.health != before
    }

    fn notify(&self, changed: bool) {
        if !changed {
            return;
        }
        let listener = lock(&self.listener).clone();
        if let Some(listener) = listener {
            listener();
        }
    }

    fn corrupt(&self, detail: &str) -> Unavailable {
        let reason = format!(
            "The secret store file {} cannot be used: {detail}. Nothing was changed and no stored secret can be read until it is repaired or restored from a backup.",
            self.path().display()
        );
        let mut inner = lock(&self.inner);
        let changed = self.set_health(&mut inner, Some((HealthKind::Corrupt, &reason)));
        drop(inner);
        self.notify(changed);
        Unavailable::new(reason)
    }

    fn readable(&self) {
        let mut inner = lock(&self.inner);
        let corrupt = inner.health.as_ref().is_some_and(|record| {
            record.kind == HealthKind::Corrupt && record.released_at.is_none()
        });
        let changed = corrupt && self.set_health(&mut inner, None);
        drop(inner);
        self.notify(changed);
    }

    pub(crate) fn snapshot(self: &Arc<Self>) -> Result<Arc<StoreFile>, Unavailable> {
        let keys = self.keys()?;
        self.read_file(&keys)
    }

    pub(crate) fn read_back(self: &Arc<Self>) -> Result<ReadBack, Unavailable> {
        #[cfg(test)]
        if let Some(fault) = lock(&self.before_read_back).take() {
            fault();
        }
        *lock(&self.cache) = None;
        let keys = self.keys()?;
        let file = self.read_file(&keys)?;
        Ok(ReadBack {
            shared: self.clone(),
            keys,
            file,
        })
    }

    fn open_record(
        &self,
        keys: &Keys,
        record: &SlotRecord,
    ) -> Result<(SlotMeta, SlotValue), Unavailable> {
        let meta = record.meta();
        let Some(sealed) = record.sealed.as_deref() else {
            return Err(needs_reentry(&meta));
        };
        let aad = format::value_aad(&keys.key_id, record);
        let value = keys
            .open_value(&aad, sealed)
            .and_then(|plaintext| SlotValue::decode(&plaintext))
            .ok_or_else(|| {
                self.corrupt(&format!(
                    "the value of slot {} does not open",
                    meta.slot_ref
                ))
            })?;
        Ok((meta, value))
    }

    fn read_file(&self, keys: &Keys) -> Result<Arc<StoreFile>, Unavailable> {
        // WHY: a link is refused, never followed: a write would replace it, and its
        // target may sit outside the credential floor's rule.
        match std::fs::symlink_metadata(self.path()) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(self.corrupt(
                    "it is a symbolic link; the store must be a regular file in the Cairn home",
                ))
            }
            Ok(meta) if !meta.file_type().is_file() => {
                return Err(self.corrupt("it is not a regular file"))
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let mut empty = StoreFile::empty(&keys.key_id);
                empty.manifest = keys.manifest_tag(&format::manifest_aad(&empty));
                return Ok(Arc::new(empty));
            }
            Err(error) => return Err(self.corrupt(&format!("it cannot be inspected ({error})"))),
        }
        let mut handle = std::fs::File::open(self.path())
            .map_err(|error| self.corrupt(&format!("it cannot be opened ({error})")))?;
        let stamp = handle
            .metadata()
            .map(|meta| stamp_of(&meta))
            .map_err(|error| self.corrupt(&format!("it cannot be inspected ({error})")))?;
        if let Some(cached) = lock(&self.cache).as_ref().filter(|c| c.stamp == stamp) {
            if cached.file.key_id == keys.key_id {
                return Ok(cached.file.clone());
            }
        }
        let mut text = String::new();
        handle
            .read_to_string(&mut text)
            .map_err(|error| self.corrupt(&format!("it cannot be read ({error})")))?;
        let mut file = format::parse(&text).map_err(|detail| self.corrupt(&detail))?;
        if file.key_id != keys.key_id {
            return Err(self.corrupt("it was sealed under a different data key"));
        }
        if !keys.manifest_matches(&format::manifest_aad(&file), &file.manifest) {
            return Err(self.corrupt("its integrity manifest does not match its contents"));
        }
        format::upgrade(&mut file);
        let file = Arc::new(file);
        *lock(&self.cache) = Some(Cached {
            stamp,
            file: file.clone(),
        });
        self.readable();
        Ok(file)
    }

    fn write<T>(
        self: &Arc<Self>,
        apply: impl FnOnce(&mut Transaction<'_>) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let keys = self.keys()?;
        let _lease = acquire_credential_lease(&self.home, LEASE_SCOPE, DEFAULT_LEASE_WAIT)
            .map_err(|error| Unavailable::new(error.to_string()))?;
        let current = self.read_file(&keys)?;
        let mut tx = Transaction {
            keys: &keys,
            file: (*current).clone(),
            changed: false,
        };
        let out = apply(&mut tx)?;
        if tx.changed {
            let mut file = tx.file;
            file.epoch += 1;
            file.written_at = Some(now());
            file.manifest = keys.manifest_tag(&format::manifest_aad(&file));
            self.publish(&file).map_err(StoreError::Write)?;
        }
        Ok(out)
    }

    fn capture_snapshot(self: &Arc<Self>) -> Result<(Vec<u8>, StoreFile, Arc<Keys>), Unavailable> {
        let keys = self.keys()?;
        let _lease = acquire_credential_lease(&self.home, LEASE_SCOPE, DEFAULT_LEASE_WAIT)
            .map_err(|error| Unavailable::new(error.to_string()))?;
        self.read_file(&keys)?;
        let bytes = match std::fs::read(self.path()) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(Unavailable::new(
                    "the secret store has not been written yet, so there is nothing to back up",
                ))
            }
            Err(error) => return Err(self.corrupt(&format!("it cannot be read ({error})"))),
        };
        let text = std::str::from_utf8(&bytes).map_err(|_| self.corrupt("it is not text"))?;
        let file = format::parse(text).map_err(|detail| self.corrupt(&detail))?;
        restore::verify(&keys, &file).map_err(|detail| self.corrupt(&detail))?;
        Ok((bytes, file, keys))
    }

    fn restore(
        self: &Arc<Self>,
        backup: VerifiedBackup,
        options: RestoreOptions,
    ) -> Result<RestoreOutcome, RestoreRefusal> {
        let local_keys = match self.keys() {
            Ok(keys) => Some(keys),
            Err(error) => match lock(&self.inner).phase {
                Phase::KeyLost => None,
                _ => return Err(RestoreRefusal::Unavailable(error.reason().to_string())),
            },
        };
        let _mint = self.mint_lease().map_err(RestoreRefusal::Unavailable)?;
        let _lease = acquire_credential_lease(&self.home, LEASE_SCOPE, DEFAULT_LEASE_WAIT)
            .map_err(|error| RestoreRefusal::Unavailable(error.to_string()))?;
        if local_keys.is_none() && !matches!(self.custody.load(), KeyRead::Absent) {
            return Err(RestoreRefusal::Unavailable(
                "the data key's holder is no longer empty; restart Cairn and try again".into(),
            ));
        }
        let local = self.local_file(local_keys.as_deref())?;
        let same_key_local = local
            .metadata
            .as_ref()
            .filter(|meta| meta.key_id == backup.file.key_id);
        if let Some(meta) = same_key_local {
            if meta.epoch > backup.file.epoch && !options.allow_older {
                return Err(RestoreRefusal::Stale {
                    this_epoch: backup.file.epoch,
                    newer_epoch: meta.epoch,
                    newer: "the secret store on this machine".into(),
                });
            }
            if local_keys.is_none()
                && meta.epoch == backup.file.epoch
                && restore::verify(&backup.keys, meta).is_ok()
            {
                let slots = meta.slots.len();
                let recovery_code_kept = meta
                    .escrow
                    .iter()
                    .any(|record| record.kind() == EscrowKind::RecoveryCode);
                let keys = self.install_key(&backup)?;
                *lock(&self.cache) = None;
                self.become_ready(keys);
                return Ok(RestoreOutcome {
                    kind: RestoreKind::KeyInstalled,
                    slots,
                    recovery_code_kept,
                    replaced: None,
                    backup_epoch: backup.file.epoch,
                    epoch: meta.epoch,
                    recorded_in_backup: backup.recorded_in_backup().clone(),
                });
            }
        }
        let local_slots = local.metadata.as_ref().map(|meta| meta.slots.len());
        let holds_secrets = local.exists && local_slots != Some(0);
        if holds_secrets && !options.replace_existing {
            return Err(RestoreRefusal::WouldReplace { count: local_slots });
        }
        let under_backup_key = local_keys.is_none();
        let target = match &local_keys {
            Some(keys) => keys.clone(),
            None => Arc::new(Keys::derive(backup.keys.dek())),
        };
        let file = restore::rebuild(
            &backup,
            &target,
            local.metadata.as_ref(),
            local.verified,
            &options.grant_generations,
            now(),
        )?;
        let replaced = if holds_secrets || (local.exists && under_backup_key) {
            let aside = self
                .home
                .join(format!("{SECRET_STORE_FILE}.replaced-{}", now()));
            std::fs::rename(self.path(), &aside).map_err(|error| {
                RestoreRefusal::Write(format!("cannot move the current store aside: {error}"))
            })?;
            Some(aside)
        } else {
            None
        };
        // WHY: written before the key is installed, so a crash in between leaves a lost
        // key beside a file the same code still opens.
        self.publish(&file).map_err(RestoreRefusal::Write)?;
        let keys = if under_backup_key {
            self.install_key(&backup)?
        } else {
            target
        };
        self.become_ready(keys);
        Ok(RestoreOutcome {
            kind: RestoreKind::Resealed { under_backup_key },
            slots: file.slots.len(),
            recovery_code_kept: file
                .escrow
                .iter()
                .any(|record| record.kind() == EscrowKind::RecoveryCode),
            replaced,
            backup_epoch: backup.file.epoch,
            epoch: file.epoch,
            recorded_in_backup: backup.recorded_in_backup().clone(),
        })
    }

    fn local_file(&self, keys: Option<&Keys>) -> Result<LocalFile, RestoreRefusal> {
        match std::fs::symlink_metadata(self.path()) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(LocalFile {
                    exists: false,
                    metadata: None,
                    verified: false,
                })
            }
            Err(error) => {
                return Err(RestoreRefusal::Unavailable(format!(
                    "the store file cannot be inspected: {error}"
                )))
            }
            Ok(meta) if !meta.file_type().is_file() => {
                return Err(RestoreRefusal::Unavailable(format!(
                    "{} is not a regular file; move it aside and try again",
                    self.path().display()
                )))
            }
            Ok(_) => {}
        }
        let metadata = std::fs::read_to_string(self.path())
            .ok()
            .and_then(|text| format::parse(&text).ok());
        let verified = match (&metadata, keys) {
            (Some(file), Some(keys)) => restore::verify(keys, file).is_ok(),
            _ => false,
        };
        Ok(LocalFile {
            exists: true,
            metadata,
            verified,
        })
    }

    fn install_key(&self, backup: &VerifiedBackup) -> Result<Arc<Keys>, RestoreRefusal> {
        install_key(self.custody.as_ref(), &backup.keys).map_err(|error| {
            RestoreRefusal::Unavailable(format!(
                "the backup's data key could not be stored: {error}. Restore again with the same code to finish."
            ))
        })
    }

    fn become_ready(&self, keys: Arc<Keys>) {
        self.admit(lock(&self.inner), keys);
    }

    fn admit(&self, mut inner: MutexGuard<'_, Inner>, keys: Arc<Keys>) {
        inner.phase = Phase::Ready(keys);
        let changed = self.set_health(&mut inner, None);
        drop(inner);
        self.notify(changed);
    }

    fn publish(&self, file: &StoreFile) -> Result<(), String> {
        let text = format::render(file)?;
        let staged = stage_store(&self.home, text.as_bytes())?;
        let published = staged
            .persist(self.path())
            .map_err(|error| format!("cannot replace the store: {}", error.error))?;
        #[cfg(unix)]
        if let Ok(dir) = std::fs::File::open(&self.home) {
            let _ = dir.sync_all();
        }
        if let Ok(meta) = published.metadata() {
            *lock(&self.cache) = Some(Cached {
                stamp: stamp_of(&meta),
                file: Arc::new(file.clone()),
            });
        }
        Ok(())
    }
}

// WHY: callers take this before the home's store lease, the only order in which both are held.
pub(crate) fn mint_lease(
    custody: &dyn KeyCustody,
    wait: Duration,
) -> Result<CredentialLease, String> {
    let (dir, scope) = custody.mint_lock()?;
    acquire_credential_lease(&dir, &scope, wait).map_err(|error| error.to_string())
}

// WHY: the caller holds the mint lease, so no live writer owns a staged key found here.
pub(crate) fn sweep_leftovers(custody: &dyn KeyCustody) {
    for path in custody.leftovers() {
        if let Err(error) = std::fs::remove_file(&path) {
            log::warn!(
                "a staged data key at {} could not be removed: {error}",
                path.display()
            );
        }
    }
}

pub(crate) fn install_key(custody: &dyn KeyCustody, keys: &Keys) -> Result<Arc<Keys>, String> {
    custody.create(keys.dek())?;
    match custody.load() {
        KeyRead::Present(dek) => {
            let held = Keys::derive(&dek);
            if held.key_id == keys.key_id {
                Ok(Arc::new(held))
            } else {
                Err("its holder returned a different key".into())
            }
        }
        KeyRead::Absent => Err("it did not persist in its holder".into()),
        KeyRead::Unavailable(reason) => Err(reason),
    }
}

pub(crate) fn stage_store(home: &Path, bytes: &[u8]) -> Result<tempfile::NamedTempFile, String> {
    std::fs::create_dir_all(home)
        .map_err(|error| format!("cannot create {}: {error}", home.display()))?;
    let mut staged = tempfile::Builder::new()
        .prefix(&staged_prefix(SECRET_STORE_FILE))
        .suffix(".tmp")
        .tempfile_in(home)
        .map_err(|error| format!("cannot stage the store: {error}"))?;
    restrict(staged.as_file())?;
    staged
        .write_all(bytes)
        .and_then(|()| staged.as_file().sync_all())
        .map_err(|error| format!("cannot write the staged store: {error}"))?;
    Ok(staged)
}

#[cfg(unix)]
pub(crate) fn restrict(file: &std::fs::File) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))
        .map_err(|error| format!("cannot make the staged store private: {error}"))
}

#[cfg(not(unix))]
pub(crate) fn restrict(_file: &std::fs::File) -> Result<(), String> {
    Ok(())
}

pub(crate) struct ReadBack {
    shared: Arc<Shared>,
    keys: Arc<Keys>,
    pub(crate) file: Arc<StoreFile>,
}

impl ReadBack {
    pub(crate) fn open(
        &self,
        locator: &Locator,
    ) -> Result<Option<(SlotMeta, SlotValue)>, Unavailable> {
        match self.file.slots.iter().find(|slot| slot.is_at(locator)) {
            None => Ok(None),
            Some(record) => self.shared.open_record(&self.keys, record).map(Some),
        }
    }
}

struct LocalFile {
    exists: bool,
    metadata: Option<StoreFile>,
    verified: bool,
}

fn stamp_of(meta: &std::fs::Metadata) -> Stamp {
    #[cfg(unix)]
    let identity = {
        use std::os::unix::fs::MetadataExt;
        meta.ino()
    };
    #[cfg(not(unix))]
    let identity = 0;
    Stamp {
        len: meta.len(),
        modified: meta.modified().ok(),
        identity,
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
fn guidance() -> &'static str {
    "Unlock your login keychain and choose Try again on the secret store notice in the Cairn desktop app, then approve the keychain prompt if one appears."
}

#[cfg(target_os = "windows")]
fn guidance() -> &'static str {
    "Sign in to Windows as the user who runs Cairn so Credential Manager can be read, then choose Try again on the secret store notice."
}

#[cfg(target_os = "linux")]
fn guidance() -> &'static str {
    "Check that the key file exists, is owned by you, and has mode 600 in a directory of mode 700. Cairn checks the file again every few minutes; choose Try again on the secret store notice to check now."
}

pub struct Transaction<'a> {
    keys: &'a Keys,
    pub(crate) file: StoreFile,
    changed: bool,
}

impl Transaction<'_> {
    fn position(&self, locator: &Locator) -> Option<usize> {
        self.file.slots.iter().position(|slot| slot.is_at(locator))
    }

    pub fn lookup(&self, locator: &Locator) -> Option<SlotMeta> {
        self.position(locator)
            .map(|index| self.file.slots[index].meta())
    }

    fn holds(&self, locator: &Locator, expected: &Expected) -> bool {
        self.lookup(locator).as_ref().map(Expected::from).as_ref() == Some(expected)
    }

    pub fn put(&mut self, write: SlotWrite) -> Result<SlotMeta, StoreError> {
        if write.value.is_empty() {
            return Err(StoreError::Invalid(
                "a slot value needs at least one field".into(),
            ));
        }
        let plaintext = write.value.encode();
        let mut record = self.record_for(&write.locator, write.label, write.provenance);
        record.kind = write.kind;
        record.audience = write.audience;
        record.state = SlotState::Present;
        let aad = format::value_aad(&self.keys.key_id, &record);
        record.sealed = Some(self.keys.seal_value(&aad, &plaintext));
        Ok(self.place(record))
    }

    pub fn put_unrecoverable(
        &mut self,
        locator: &Locator,
        kind: crate::SlotKind,
        label: String,
        provenance: crate::Provenance,
    ) -> SlotMeta {
        let mut record = self.record_for(locator, label, provenance);
        record.kind = kind;
        record.state = SlotState::Unrecoverable;
        record.sealed = None;
        self.place(record)
    }

    fn record_for(
        &self,
        locator: &Locator,
        label: String,
        provenance: crate::Provenance,
    ) -> SlotRecord {
        let (slot_ref, generation) = match self.position(locator) {
            Some(index) => {
                let slot = &self.file.slots[index];
                (slot.slot_ref.clone(), slot.generation + 1)
            }
            None => (self.unused_ref(), 1),
        };
        SlotRecord {
            slot_ref,
            family: locator.family,
            scope: locator.scope.clone(),
            owner: locator.owner.clone(),
            field: locator.field.clone(),
            kind: crate::SlotKind::Secret,
            generation,
            state: SlotState::Present,
            label,
            provenance,
            audience: None,
            sealed: None,
        }
    }

    fn unused_ref(&self) -> SecretRef {
        loop {
            let minted = SecretRef::mint();
            if !self.file.slots.iter().any(|slot| slot.slot_ref == minted) {
                return minted;
            }
        }
    }

    fn place(&mut self, record: SlotRecord) -> SlotMeta {
        let meta = record.meta();
        self.file.raise_high_water(&record);
        match self.position(&meta.locator) {
            Some(index) => self.file.slots[index] = record,
            None => self.file.slots.push(record),
        }
        self.changed = true;
        meta
    }

    pub fn delete(&mut self, locator: &Locator) -> bool {
        let Some(index) = self.position(locator) else {
            return false;
        };
        self.file.slots.remove(index);
        self.changed = true;
        true
    }

    pub fn bump_group(&mut self, group: &str) -> Result<GroupGeneration, StoreError> {
        let bumped = match self
            .file
            .groups
            .iter_mut()
            .find(|record| record.group == group)
        {
            Some(record) => {
                record.generation = record.generation.checked_add(1).ok_or_else(|| {
                    StoreError::Invalid(format!("the generation of {group} is exhausted"))
                })?;
                let incarnation = record
                    .incarnation
                    .get_or_insert_with(|| GroupGeneration::first().incarnation);
                GroupGeneration {
                    incarnation: incarnation.clone(),
                    counter: record.generation,
                }
            }
            None => {
                let first = GroupGeneration {
                    counter: 1,
                    ..GroupGeneration::first()
                };
                self.seed_group(group, first.clone());
                first
            }
        };
        self.changed = true;
        Ok(bumped)
    }

    pub fn seed_group(&mut self, group: &str, seed: GroupGeneration) -> bool {
        if self.file.group(group).is_some() {
            return false;
        }
        self.file.groups.push(GroupRecord {
            group: group.to_string(),
            incarnation: Some(seed.incarnation),
            generation: seed.counter,
        });
        self.changed = true;
        true
    }

    pub(crate) fn record_deleted(&mut self, source: &str, locator: &Locator) {
        if !self.file.is_deleted(source, locator) {
            self.file.deleted.push(DeletedRecord::new(source, locator));
            self.changed = true;
        }
    }

    pub fn recovery_code_id(&self) -> Option<String> {
        self.file.escrow.iter().find_map(|record| match record {
            EscrowRecord::RecoveryCode(record) => Some(record.code_id.clone()),
            _ => None,
        })
    }

    pub(crate) fn replace_recovery_code(&mut self, issued_by: &IssuedBy) -> RecoveryCode {
        let key = RecoveryKey::generate();
        let record = RecoveryCodeRecord {
            code_id: key.code_id(),
            wrapped: key.wrap(self.keys.dek(), &self.keys.key_id),
            issued_at: now(),
            issued_by_sealed: self.keys.seal_issuer(EscrowKind::RecoveryCode, issued_by),
        };
        self.file
            .escrow
            .retain(|existing| existing.kind() != EscrowKind::RecoveryCode);
        self.file.escrow.push(EscrowRecord::RecoveryCode(record));
        self.changed = true;
        RecoveryCode::of(&key)
    }

    pub fn set_migration(&mut self, family: &str, state: MigrationState) {
        if state == MigrationState::Done {
            let before = self.file.deleted.len();
            self.file.deleted.retain(|record| record.source != family);
            self.changed |= self.file.deleted.len() != before;
        }
        if self.file.migrations.get(family) != Some(&state) {
            self.file.migrations.insert(family.to_string(), state);
            self.changed = true;
        }
    }
}

impl SecretBackend for SealedFileStore {
    fn state(&self) -> StoreState {
        self.shared.state()
    }

    fn open_without_prompting(&self) -> Result<(), Unavailable> {
        self.shared.keys_without_prompting().map(|_| ())
    }

    fn lookup(&self, locator: &Locator) -> Result<Option<SlotMeta>, Unavailable> {
        self.lookup_with_access(locator, CredentialAccess::PromptAllowed)
    }

    fn lookup_with_access(
        &self,
        locator: &Locator,
        access: CredentialAccess,
    ) -> Result<Option<SlotMeta>, Unavailable> {
        let keys = self.shared.keys_with_access(access)?;
        let file = self.shared.read_file(&keys)?;
        let found = file
            .slots
            .iter()
            .find(|slot| slot.is_at(locator))
            .map(SlotRecord::meta);
        if found.is_none() {
            self.shared.gates.check_absent_slot(&file, locator)?;
        }
        Ok(found)
    }

    fn lookup_ref(&self, slot: &SecretRef) -> Result<Option<SlotMeta>, Unavailable> {
        let file = self.shared.snapshot()?;
        Ok(file
            .slots
            .iter()
            .find(|record| &record.slot_ref == slot)
            .map(SlotRecord::meta))
    }

    fn list(&self, family: Family, scope: Option<&Scope>) -> Result<Vec<SlotMeta>, Unavailable> {
        let file = self.shared.snapshot()?;
        self.shared.gates.check_family(&file, family, scope)?;
        Ok(file
            .slots
            .iter()
            .filter(|slot| slot.family == family && scope.is_none_or(|scope| &slot.scope == scope))
            .map(SlotRecord::meta)
            .collect())
    }

    fn presence(&self, locator: &Locator) -> Result<Presence, Unavailable> {
        match self.lookup(locator)? {
            None => Ok(Presence::Absent),
            Some(meta) if meta.state == SlotState::Unrecoverable => Err(needs_reentry(&meta)),
            Some(_) => Ok(Presence::Present),
        }
    }

    fn group_generation(&self, group: &str) -> Result<Option<GroupGeneration>, Unavailable> {
        let file = self.shared.snapshot()?;
        let found = file.group(group).map(generation_of);
        if found.is_none() {
            self.shared.gates.check_absent_group(&file, group)?;
        }
        Ok(found)
    }

    fn ensure_group(&self, group: &str) -> Result<GroupGeneration, StoreError> {
        if let Some(found) = self.group_generation(group)? {
            return Ok(found);
        }
        self.write(|tx| {
            self.shared.gates.check_absent_group(&tx.file, group)?;
            tx.seed_group(group, GroupGeneration::first());
            Ok(generation_of(tx.file.group(group).expect("a seeded group")))
        })
    }

    fn unseal_slot(
        &self,
        key: &BrokerKey,
        slot: &SecretRef,
    ) -> Result<Option<Unsealed>, Unavailable> {
        self.unseal_slot_with_access(key, slot, CredentialAccess::PromptAllowed)
    }

    fn unseal_slot_with_access(
        &self,
        _key: &BrokerKey,
        slot: &SecretRef,
        access: CredentialAccess,
    ) -> Result<Option<Unsealed>, Unavailable> {
        let keys = self.shared.keys_with_access(access)?;
        self.shared.unseal(&keys, slot)
    }

    fn put(&self, write: SlotWrite, groups: &[&str]) -> Result<SlotMeta, StoreError> {
        self.write(|tx| {
            let meta = tx.put(write)?;
            for group in groups {
                tx.bump_group(group)?;
            }
            Ok(meta)
        })
    }

    fn put_if(
        &self,
        write: SlotWrite,
        groups: &[&str],
        expected: &Expected,
    ) -> Result<Option<SlotMeta>, StoreError> {
        self.write(|tx| {
            if !tx.holds(&write.locator, expected) {
                return Ok(None);
            }
            let meta = tx.put(write)?;
            for group in groups {
                tx.bump_group(group)?;
            }
            Ok(Some(meta))
        })
    }

    fn ready_to_replace(&self, locator: &Locator, expected: &Expected) -> Result<bool, StoreError> {
        self.write(|tx| {
            if !tx.holds(locator, expected) {
                return Ok(false);
            }
            let text = format::render(&tx.file).map_err(StoreError::Write)?;
            stage_store(&self.shared.home, text.as_bytes())
                .map_err(StoreError::Write)?
                .close()
                .map_err(|error| {
                    StoreError::Write(format!("cannot remove a staged store: {error}"))
                })?;
            Ok(true)
        })
    }

    fn delete(&self, locator: &Locator, groups: &[&str]) -> Result<bool, StoreError> {
        self.write(|tx| self.shared.gates.delete(tx, locator, groups))
    }

    fn delete_if(
        &self,
        locator: &Locator,
        groups: &[&str],
        expected: &Expected,
    ) -> Result<bool, StoreError> {
        self.write(|tx| {
            if !tx.holds(locator, expected) {
                return Ok(false);
            }
            self.shared.gates.delete(tx, locator, groups)
        })
    }
}

impl Gates {
    fn delete(
        &self,
        tx: &mut Transaction<'_>,
        locator: &Locator,
        groups: &[&str],
    ) -> Result<bool, StoreError> {
        self.check_forgotten(locator)?;
        let mut removed = tx.delete(locator);
        for (source, held) in self.originals_of(&tx.file, locator) {
            tx.record_deleted(source, locator);
            removed |= held;
        }
        if removed {
            for group in groups {
                tx.bump_group(group)?;
            }
        }
        Ok(removed)
    }
}

fn generation_of(record: &GroupRecord) -> GroupGeneration {
    GroupGeneration {
        incarnation: record.incarnation.clone().unwrap_or_default(),
        counter: record.generation,
    }
}

fn needs_reentry(meta: &SlotMeta) -> Unavailable {
    Unavailable::new(format!(
        "\"{}\" needs to be entered again: its stored value could not be recovered",
        meta.label
    ))
}

#[cfg(test)]
impl SealedFileStore {
    pub(crate) fn key_id(&self) -> Option<String> {
        match &lock(&self.shared.inner).phase {
            Phase::Ready(keys) => Some(keys.key_id.clone()),
            _ => None,
        }
    }

    pub(crate) fn close(&self) {
        lock(&self.shared.inner).phase = Phase::Locked("closed by a test".into());
    }

    pub(crate) fn is_reading_key(&self) -> bool {
        lock(&self.shared.inner).loading
    }

    pub(crate) fn tamper_and_retag(&self, edit: impl FnOnce(&mut StoreFile)) {
        let keys = self.shared.keys().unwrap();
        let mut file = (*self.shared.read_file(&keys).unwrap()).clone();
        edit(&mut file);
        file.manifest = keys.manifest_tag(&format::manifest_aad(&file));
        self.shared.publish(&file).unwrap();
    }
}

fn escrow_status_of(file: &StoreFile) -> EscrowStatus {
    EscrowStatus {
        key_id: file.key_id.clone(),
        epoch: file.epoch,
        written_at: file.written_at,
        slots: file.slots.len(),
        recovery_code: file.escrow.iter().find_map(|record| match record {
            EscrowRecord::RecoveryCode(record) => Some(RecoveryCodeStatus {
                code_id: record.code_id.clone(),
                issued_at: record.issued_at,
            }),
            _ => None,
        }),
    }
}
