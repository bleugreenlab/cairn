use std::path::{Path, PathBuf};

use cairn_common::owner_only;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::lease::CredentialLease;

pub const UNSAVED_RENEWALS_DIR: &str = "unsaved-renewals";
const VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnsavedRenewal {
    version: u32,
    pub scope: String,
    pub login: String,
    pub since: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outstanding {
    Login(UnsavedRenewal),
    Unreadable { path: PathBuf, reason: String },
}

impl std::fmt::Display for Outstanding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Login(renewal) => write!(f, "{}", renewal.login),
            Self::Unreadable { path, reason } => {
                write!(f, "an unreadable record at {} ({reason})", path.display())
            }
        }
    }
}

#[must_use = "dropping it leaves the renewal recorded as unsaved"]
#[derive(Debug)]
pub struct Spending {
    path: PathBuf,
    recorded_before: bool,
}

impl Spending {
    pub fn settled(self) {
        if let Err(error) = remove(&self.path) {
            log::warn!(
                "a settled renewal is still recorded as unsaved at {}: {error}",
                self.path.display()
            );
        }
    }

    // WHY: an older record still stands for an earlier request whose reply was lost, and a request
    // that never left says nothing about that one.
    pub fn never_sent(self) {
        if !self.recorded_before {
            self.settled();
        }
    }
}

pub fn record_path(home: &Path, scope: &str) -> PathBuf {
    let name = hex::encode(Sha256::digest(scope.as_bytes()));
    home.join(UNSAVED_RENEWALS_DIR).join(format!("{name}.json"))
}

fn remove(path: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

pub fn begin(lease: &CredentialLease, login: &str) -> std::io::Result<Spending> {
    let path = record_path(lease.home(), lease.scope());
    let recorded_before = is_recorded(lease);
    if !(recorded_before && read(&path).is_ok()) {
        let record = UnsavedRenewal {
            version: VERSION,
            scope: lease.scope().to_string(),
            login: login.to_string(),
            since: chrono::Utc::now().timestamp(),
        };
        let bytes = serde_json::to_vec_pretty(&record).map_err(std::io::Error::other)?;
        owner_only::replace(&path, &bytes)?;
    }
    Ok(Spending {
        path,
        recorded_before,
    })
}

pub fn is_recorded(lease: &CredentialLease) -> bool {
    is_recorded_for(lease.home(), lease.scope())
}

pub fn is_recorded_for(home: &Path, scope: &str) -> bool {
    record_path(home, scope).symlink_metadata().is_ok()
}

pub fn clear(lease: &CredentialLease) -> std::io::Result<()> {
    remove(&record_path(lease.home(), lease.scope()))
}

fn read(path: &Path) -> Result<UnsavedRenewal, String> {
    let bytes = owner_only::read(path)
        .map_err(|error| error.to_string())?
        .ok_or("it disappeared while it was read")?;
    let record: UnsavedRenewal =
        serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    if record.version != VERSION {
        return Err(format!("it is version {}", record.version));
    }
    Ok(record)
}

pub fn outstanding(home: &Path) -> Result<Vec<Outstanding>, String> {
    let dir = home.join(UNSAVED_RENEWALS_DIR);
    let unreadable = |error: std::io::Error| format!("{} cannot be read: {error}", dir.display());
    let entries = match std::fs::read_dir(&dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        entries => entries.map_err(unreadable)?,
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.map_err(unreadable)?;
        // WHY: a staged file was never renamed into place, so nothing was spent after it.
        if entry.file_name().to_string_lossy().starts_with('.') {
            continue;
        }
        let path = entry.path();
        found.push(match read(&path) {
            Ok(record) => Outstanding::Login(record),
            Err(reason) => Outstanding::Unreadable { path, reason },
        });
    }
    Ok(found)
}

pub fn refuse_outstanding(home: &Path) -> Result<(), String> {
    let unsaved = outstanding(home)?;
    if unsaved.is_empty() {
        return Ok(());
    }
    let names: Vec<_> = unsaved.iter().map(ToString::to_string).collect();
    Err(format!(
        "A renewed sign-in may not have been saved for: {}",
        names.join(", ")
    ))
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::lease::acquire_credential_lease;

    fn lease(home: &Path, scope: &str) -> CredentialLease {
        acquire_credential_lease(home, scope, Duration::ZERO).unwrap()
    }

    fn logins(home: &Path) -> Vec<String> {
        let mut names: Vec<_> = outstanding(home)
            .unwrap()
            .iter()
            .map(ToString::to_string)
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_spend_stays_recorded_until_it_is_settled() {
        let home = tempfile::tempdir().unwrap();
        let held = lease(home.path(), "a/b");
        let other = lease(home.path(), "other");
        assert!(logins(home.path()).is_empty());
        drop(begin(&held, "linear").unwrap());
        begin(&other, "github").unwrap().settled();
        assert_eq!(logins(home.path()), ["linear"]);
        begin(&held, "linear").unwrap().settled();
        assert!(logins(home.path()).is_empty());
    }

    #[test]
    fn a_request_never_sent_clears_only_its_own_record() {
        let home = tempfile::tempdir().unwrap();
        let held = lease(home.path(), "linear");
        begin(&held, "linear").unwrap().never_sent();
        assert!(logins(home.path()).is_empty());
        drop(begin(&held, "linear").unwrap());
        begin(&held, "linear").unwrap().never_sent();
        assert_eq!(logins(home.path()), ["linear"]);
        clear(&held).unwrap();
        clear(&held).unwrap();
        assert!(logins(home.path()).is_empty());
    }

    #[test]
    fn an_unreadable_record_counts_as_present_and_never_blocks_a_renewal() {
        let home = tempfile::tempdir().unwrap();
        let held = lease(home.path(), "linear");
        drop(begin(&held, "linear").unwrap());
        let path = record_path(home.path(), "linear");
        std::fs::write(&path, "{ not json").unwrap();
        assert!(logins(home.path())[0].contains("unreadable record"));
        begin(&held, "linear").unwrap().never_sent();
        assert_eq!(logins(home.path()), ["linear"]);
    }

    #[test]
    fn a_record_that_cannot_be_written_refuses_the_spend() {
        let home = tempfile::tempdir().unwrap();
        std::fs::write(home.path().join(UNSAVED_RENEWALS_DIR), "").unwrap();
        let held = lease(home.path(), "linear");
        assert!(begin(&held, "linear").is_err());
        assert!(outstanding(home.path()).is_err());
    }
}
