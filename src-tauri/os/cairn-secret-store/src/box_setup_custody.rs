use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use crate::lease::{acquire_credential_lease, DEFAULT_LEASE_WAIT};
use crate::seal::Keys;
use crate::store::{restrict, Shared};
use cairn_common::auth::BOX_SETUP_CUSTODY_FILE;

const VERSION: u32 = 1;
const LEASE_SCOPE: &str = "box-setup-custody";
const STAGED_PREFIX: &str = ".box-setup.sealed.";
const STAGED_SUFFIX: &str = ".tmp";
const MAX_FILE_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CustodyError {
    #[error("Box setup is unavailable for now: {0}")]
    Unavailable(String),
    #[error("This machine cannot keep a setup token safely: {0}")]
    Unsupported(&'static str),
    #[error("This box setup is no longer open")]
    NotOpen,
    #[error("This box setup changed while the request was in progress")]
    Stale,
    #[error("The box setup change could not be saved: {0}")]
    NotSaved(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ended {
    HostRestarted,
    Expired,
    ClockWentBack,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Found {
    Intact,
    HostRestarted,
    Missing,
    Discarded(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileMarks {
    pub inode: u64,
    pub born_ns: u64,
}

pub trait Machine: Send + Sync {
    fn boot_id(&self) -> Option<String>;
    fn marks(&self, file: &std::fs::File) -> Option<FileMarks>;
    fn now_ms(&self) -> i64;
}

pub struct ThisMachine;

impl Machine for ThisMachine {
    fn boot_id(&self) -> Option<String> {
        cairn_common::process_identity::boot_id()
    }

    // WHY: the device number is left out because it can change across a restart, which must not look like a copied file.
    #[cfg(unix)]
    fn marks(&self, file: &std::fs::File) -> Option<FileMarks> {
        use std::os::unix::fs::MetadataExt;
        let meta = file.metadata().ok()?;
        let born = meta
            .created()
            .ok()?
            .duration_since(std::time::UNIX_EPOCH)
            .ok()?;
        Some(FileMarks {
            inode: meta.ino(),
            born_ns: u64::try_from(born.as_nanos()).ok().filter(|ns| *ns != 0)?,
        })
    }

    #[cfg(not(unix))]
    fn marks(&self, _file: &std::fs::File) -> Option<FileMarks> {
        None
    }

    fn now_ms(&self) -> i64 {
        chrono::Utc::now().timestamp_millis()
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TokenDigest([u8; 32]);

impl TokenDigest {
    pub fn new(digest: [u8; 32]) -> Self {
        Self(digest)
    }

    pub fn matches(&self, digest: &[u8; 32]) -> bool {
        bool::from(self.0.ct_eq(digest))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Custody {
    revision: u64,
    ended: Option<Ended>,
    active_at_ms: i64,
    pub expires_at_ms: i64,
    pub paired: bool,
    pub token: Option<TokenDigest>,
    pub change: String,
}

impl Custody {
    pub fn opened(expires_at_ms: i64, token: TokenDigest, change: String) -> Self {
        Self {
            revision: 1,
            ended: None,
            active_at_ms: 0,
            expires_at_ms,
            paired: false,
            token: Some(token),
            change,
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn ended(&self) -> Option<Ended> {
        self.ended
    }

    pub fn active_at_ms(&self) -> i64 {
        self.active_at_ms
    }

    // WHY: a paired setup keeps the hash of its used token. It can pair nothing else, and it is what recognises a second box or a repeated acceptance.
    fn end(&mut self, why: Ended) -> bool {
        if self.paired || self.ended.is_some() {
            return false;
        }
        self.token = None;
        self.ended = Some(why);
        true
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    version: u32,
    boot_id: String,
    marks: FileMarks,
    seen_ms: i64,
    setups: BTreeMap<String, Custody>,
}

pub struct CustodyTransaction<'a> {
    setups: &'a mut BTreeMap<String, Custody>,
    changed: bool,
    found: Found,
    now_ms: i64,
}

impl CustodyTransaction<'_> {
    pub fn found(&self) -> Found {
        self.found
    }

    pub fn now_ms(&self) -> i64 {
        self.now_ms
    }

    pub fn get(&self, setup_id: &str) -> Option<&Custody> {
        self.setups.get(setup_id)
    }

    pub fn ids(&self) -> Vec<String> {
        self.setups.keys().cloned().collect()
    }

    pub fn open(&mut self, setup_id: &str, mut custody: Custody) -> Result<(), CustodyError> {
        if self.setups.contains_key(setup_id) || custody.expires_at_ms <= self.now_ms {
            return Err(CustodyError::Stale);
        }
        custody.active_at_ms = self.now_ms;
        self.setups.insert(setup_id.to_owned(), custody);
        self.changed = true;
        Ok(())
    }

    fn at_revision(&mut self, setup_id: &str, expected: u64) -> Result<&mut Custody, CustodyError> {
        let current = self.setups.get_mut(setup_id).ok_or(CustodyError::NotOpen)?;
        if current.ended.is_some() {
            return Err(CustodyError::NotOpen);
        }
        if current.revision != expected {
            return Err(CustodyError::Stale);
        }
        Ok(current)
    }

    pub fn record_activity(&mut self, setup_id: &str, expected: u64) -> Result<(), CustodyError> {
        let now_ms = self.now_ms;
        let current = self.at_revision(setup_id, expected)?;
        current.active_at_ms = current.active_at_ms.max(now_ms);
        self.changed = true;
        Ok(())
    }

    pub fn advance(
        &mut self,
        setup_id: &str,
        expected: u64,
        change: String,
        apply: impl FnOnce(&mut Custody) -> Result<(), CustodyError>,
    ) -> Result<u64, CustodyError> {
        let now_ms = self.now_ms;
        let current = self.at_revision(setup_id, expected)?;
        let mut next = current.clone();
        apply(&mut next)?;
        next.active_at_ms = next.active_at_ms.max(now_ms);
        next.revision = expected.checked_add(1).ok_or(CustodyError::Stale)?;
        next.change = change;
        let revision = next.revision;
        *current = next;
        self.changed = true;
        Ok(revision)
    }

    pub fn remove(&mut self, setup_id: &str) -> bool {
        let removed = self.setups.remove(setup_id).is_some();
        self.changed |= removed;
        removed
    }
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CrashPoint {
    BeforeRename,
    AfterRename,
}

pub struct BoxSetupCustody {
    shared: Arc<Shared>,
    machine: Arc<dyn Machine>,
    #[cfg(test)]
    pub(crate) crash: std::sync::Mutex<Option<CrashPoint>>,
}

impl crate::SealedFileStore {
    pub fn box_setup_custody(&self, machine: Arc<dyn Machine>) -> BoxSetupCustody {
        BoxSetupCustody {
            shared: self.shared.clone(),
            machine,
            #[cfg(test)]
            crash: std::sync::Mutex::new(None),
        }
    }
}

impl BoxSetupCustody {
    fn path(&self) -> PathBuf {
        self.shared.home.join(BOX_SETUP_CUSTODY_FILE)
    }

    pub fn now_ms(&self) -> i64 {
        self.machine.now_ms()
    }

    pub fn transact<T>(
        &self,
        apply: impl FnOnce(&mut CustodyTransaction<'_>) -> Result<T, CustodyError>,
    ) -> Result<T, CustodyError> {
        let keys = self
            .shared
            .keys()
            .map_err(|error| CustodyError::Unavailable(error.reason().to_string()))?;
        let _lease = acquire_credential_lease(&self.shared.home, LEASE_SCOPE, DEFAULT_LEASE_WAIT)
            .map_err(|error| CustodyError::Unavailable(error.to_string()))?;
        self.sweep_staged()?;
        let boot_id = self.machine.boot_id().ok_or(CustodyError::Unsupported(
            "it does not report when it was last restarted",
        ))?;
        let (mut state, found) = self.load(&keys, &boot_id)?;
        let now_ms = self.machine.now_ms();
        let retired = retire(&mut state, found, now_ms);
        state.seen_ms = now_ms;
        state.boot_id = boot_id;

        let mut setups = state.setups.clone();
        let mut tx = CustodyTransaction {
            setups: &mut setups,
            changed: false,
            found,
            now_ms,
        };
        let result = apply(&mut tx);
        let changed = tx.changed && result.is_ok();
        if changed {
            state.setups = setups;
        }
        if changed || retired {
            self.publish(&keys, &mut state)?;
        }
        result
    }

    // WHY: a crash before the rename leaves a staged file whose own marks are genuine, so it must not survive to be renamed into place later.
    fn sweep_staged(&self) -> Result<(), CustodyError> {
        let entries = match std::fs::read_dir(&self.shared.home) {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(CustodyError::Unavailable(error.to_string())),
        };
        for entry in entries {
            let entry = entry.map_err(|error| CustodyError::Unavailable(error.to_string()))?;
            let name = entry.file_name();
            let staged = name.to_str().is_some_and(|name| {
                name.starts_with(STAGED_PREFIX) && name.ends_with(STAGED_SUFFIX)
            });
            if staged {
                std::fs::remove_file(entry.path()).map_err(|error| {
                    CustodyError::Unavailable(format!(
                        "an unfinished box setup write cannot be removed: {error}"
                    ))
                })?;
            }
        }
        Ok(())
    }

    fn load(&self, keys: &Keys, boot_id: &str) -> Result<(State, Found), CustodyError> {
        let empty = |found| {
            let state = State {
                version: VERSION,
                boot_id: boot_id.to_owned(),
                marks: FileMarks {
                    inode: 0,
                    born_ns: 0,
                },
                seen_ms: 0,
                setups: BTreeMap::new(),
            };
            (state, found)
        };
        let unavailable = |error: std::io::Error| {
            CustodyError::Unavailable(format!("its record cannot be read: {error}"))
        };
        let path = self.path();
        let checked = match std::fs::symlink_metadata(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Ok(empty(Found::Missing));
            }
            Err(error) => return Err(unavailable(error)),
            Ok(meta) if !meta.file_type().is_file() => Err("it is not a regular file"),
            Ok(meta) if meta.len() > MAX_FILE_BYTES => Err("it is too large"),
            Ok(_) => {
                let mut file = std::fs::File::open(&path).map_err(unavailable)?;
                let mut sealed = Vec::new();
                file.read_to_end(&mut sealed).map_err(unavailable)?;
                self.verify(keys, &file, &sealed)
            }
        };
        match checked {
            Ok(state) if state.boot_id == boot_id => Ok((state, Found::Intact)),
            Ok(state) => Ok((state, Found::HostRestarted)),
            Err(why) => {
                std::fs::remove_file(&path).map_err(|error| {
                    CustodyError::Unavailable(format!(
                        "its record was refused because {why}, and cannot be removed: {error}"
                    ))
                })?;
                self.sync_home().map_err(CustodyError::Unavailable)?;
                Ok(empty(Found::Discarded(why)))
            }
        }
    }

    fn verify(
        &self,
        keys: &Keys,
        file: &std::fs::File,
        sealed: &[u8],
    ) -> Result<State, &'static str> {
        let state = std::str::from_utf8(sealed)
            .ok()
            .and_then(|sealed| keys.open_box_setup(sealed))
            .and_then(|plain| serde_json::from_slice::<State>(&plain).ok())
            .filter(|state| state.version == VERSION)
            .ok_or("it does not open under this installation's key")?;
        if self.machine.marks(file) != Some(state.marks) {
            return Err("it is a copy, not the file this machine wrote");
        }
        Ok(state)
    }

    fn publish(&self, keys: &Keys, state: &mut State) -> Result<(), CustodyError> {
        let failed = |what: &str, error: String| CustodyError::NotSaved(format!("{what}: {error}"));
        std::fs::create_dir_all(&self.shared.home)
            .map_err(|error| failed("cannot create the Cairn home", error.to_string()))?;
        let mut staged = tempfile::Builder::new()
            .prefix(STAGED_PREFIX)
            .suffix(STAGED_SUFFIX)
            .tempfile_in(&self.shared.home)
            .map_err(|error| failed("cannot stage the record", error.to_string()))?;
        restrict(staged.as_file()).map_err(|error| failed("cannot stage the record", error))?;
        state.marks = self
            .machine
            .marks(staged.as_file())
            .ok_or(CustodyError::Unsupported(
                "the disk holding the Cairn home does not record when files were created",
            ))?;
        let plain = Zeroizing::new(
            serde_json::to_vec(state)
                .map_err(|error| failed("cannot encode the record", error.to_string()))?,
        );
        staged
            .write_all(keys.seal_box_setup(&plain).as_bytes())
            .and_then(|()| staged.as_file().sync_all())
            .map_err(|error| failed("cannot write the record", error.to_string()))?;
        #[cfg(test)]
        if self.crashes_at(CrashPoint::BeforeRename) {
            staged.keep().unwrap();
            return Err(CustodyError::NotSaved("crash before rename".into()));
        }
        staged
            .persist(self.path())
            .map_err(|error| failed("cannot replace the record", error.error.to_string()))?;
        #[cfg(test)]
        if self.crashes_at(CrashPoint::AfterRename) {
            return Err(CustodyError::NotSaved("crash after rename".into()));
        }
        self.sync_home().map_err(CustodyError::NotSaved)
    }

    #[cfg(unix)]
    fn sync_home(&self) -> Result<(), String> {
        std::fs::File::open(&self.shared.home)
            .and_then(|home| home.sync_all())
            .map_err(|error| format!("cannot sync the Cairn home: {error}"))
    }

    #[cfg(not(unix))]
    fn sync_home(&self) -> Result<(), String> {
        Ok(())
    }

    #[cfg(test)]
    fn crashes_at(&self, point: CrashPoint) -> bool {
        let mut crash = crate::store::lock(&self.crash);
        let now = *crash == Some(point);
        if now {
            *crash = None;
        }
        now
    }
}

fn retire(state: &mut State, found: Found, now_ms: i64) -> bool {
    let went_back = now_ms < state.seen_ms;
    let mut retired = found == Found::HostRestarted;
    for custody in state.setups.values_mut() {
        let why = if found == Found::HostRestarted {
            Ended::HostRestarted
        } else if went_back {
            Ended::ClockWentBack
        } else if now_ms >= custody.expires_at_ms {
            Ended::Expired
        } else {
            continue;
        };
        retired |= custody.end(why);
    }
    retired
}
