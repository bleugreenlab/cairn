use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const DEFAULT_LEASE_WAIT: Duration = Duration::from_secs(45);

const POLL_INTERVAL: Duration = Duration::from_millis(50);

pub struct CredentialLease {
    file: File,
    home: PathBuf,
    scope: String,
}

impl CredentialLease {
    pub(crate) fn home(&self) -> &Path {
        &self.home
    }

    pub(crate) fn scope(&self) -> &str {
        &self.scope
    }
}

impl std::fmt::Debug for CredentialLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CredentialLease")
            .field("scope", &self.scope)
            .finish()
    }
}

// WHY: fork duplicates the descriptor into children until exec, so close alone
// can leave the lock held; LOCK_UN releases it for every copy.
impl Drop for CredentialLease {
    fn drop(&mut self) {
        #[cfg(unix)]
        {
            use std::os::unix::io::AsRawFd;
            // SAFETY: `self.file` owns the descriptor for the duration of the
            // call, and `flock` only reads it.
            unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            use windows_sys::Win32::Storage::FileSystem::UnlockFile;
            // SAFETY: `self.file` owns the handle for the duration of the call,
            // over the same whole-file range `try_lock_exclusive` took.
            unsafe {
                UnlockFile(self.file.as_raw_handle() as _, 0, 0, u32::MAX, u32::MAX);
            }
        }
    }
}

#[derive(Debug)]
pub enum LeaseError {
    Busy { scope: String, waited: Duration },
    Unusable { scope: String, reason: String },
}

impl std::fmt::Display for LeaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LeaseError::Busy { scope, waited } => write!(
                f,
                "another Cairn process has been refreshing {scope} for {}s",
                waited.as_secs()
            ),
            LeaseError::Unusable { scope, reason } => {
                write!(f, "credential lease for {scope} is unusable: {reason}")
            }
        }
    }
}

fn lease_path(config_dir: &Path, scope: &str) -> PathBuf {
    config_dir
        .join("credential-leases")
        .join(format!("{}.lock", sanitize_scope(scope)))
}

fn sanitize_scope(scope: &str) -> String {
    scope
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.' {
                c
            } else {
                '_'
            }
        })
        .collect()
}

pub fn acquire_credential_lease(
    config_dir: &Path,
    scope: &str,
    wait: Duration,
) -> Result<CredentialLease, LeaseError> {
    let path = lease_path(config_dir, scope);
    if let Some(parent) = path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            return Err(LeaseError::Unusable {
                scope: scope.to_string(),
                reason: format!("create {}: {e}", parent.display()),
            });
        }
    }
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|e| LeaseError::Unusable {
            scope: scope.to_string(),
            reason: format!("open {}: {e}", path.display()),
        })?;

    let started = Instant::now();
    loop {
        if try_lock_exclusive(&file) {
            return Ok(CredentialLease {
                file,
                home: config_dir.to_path_buf(),
                scope: scope.to_string(),
            });
        }
        if started.elapsed() >= wait {
            return Err(LeaseError::Busy {
                scope: scope.to_string(),
                waited: started.elapsed(),
            });
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

#[cfg(unix)]
fn try_lock_exclusive(file: &File) -> bool {
    use std::os::unix::io::AsRawFd;
    // SAFETY: `file` owns the descriptor for the duration of the call, and
    // `flock` only reads it. `LOCK_NB` keeps this a try-lock so the caller owns
    // its own deadline.
    unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) == 0 }
}

#[cfg(windows)]
fn try_lock_exclusive(file: &File) -> bool {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    use windows_sys::Win32::System::IO::OVERLAPPED;

    // SAFETY: `file` owns the handle for the duration of the call. The zeroed
    // OVERLAPPED requests a lock from offset 0; the maximum byte range covers
    // the whole file, matching what `Drop` unlocks.
    unsafe {
        let mut overlapped: OVERLAPPED = std::mem::zeroed();
        LockFileEx(
            file.as_raw_handle() as _,
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            u32::MAX,
            u32::MAX,
            &mut overlapped,
        ) != 0
    }
}

// WHY: no advisory lock exists on this target; the caller proceeds unserialized,
// and says so, rather than leaving the account unusable.
#[cfg(not(any(unix, windows)))]
fn try_lock_exclusive(_file: &File) -> bool {
    log::warn!("credential leases are not enforced on this platform");
    true
}

#[cfg(all(test, any(unix, windows)))]
mod tests {
    use super::*;

    #[test]
    fn a_second_holder_waits_and_then_reports_busy() {
        let dir = tempfile::tempdir().unwrap();
        let held = acquire_credential_lease(dir.path(), "openai/acct-1", DEFAULT_LEASE_WAIT)
            .expect("first acquire succeeds");

        let started = Instant::now();
        let contended =
            acquire_credential_lease(dir.path(), "openai/acct-1", Duration::from_millis(200));

        match contended {
            Err(LeaseError::Busy { scope, .. }) => assert_eq!(scope, "openai/acct-1"),
            other => panic!("expected Busy while held, got {other:?}"),
        }
        assert!(
            started.elapsed() >= Duration::from_millis(200),
            "a contended acquire must wait out its bound rather than fail immediately"
        );
        drop(held);
    }

    #[test]
    fn different_accounts_do_not_contend() {
        let dir = tempfile::tempdir().unwrap();
        let first = acquire_credential_lease(dir.path(), "openai/acct-1", DEFAULT_LEASE_WAIT)
            .expect("first account");
        let second =
            acquire_credential_lease(dir.path(), "openai/acct-2", Duration::from_millis(0))
                .expect("a different account is uncontended");
        assert_eq!(first.scope, "openai/acct-1");
        assert_eq!(second.scope, "openai/acct-2");
    }

    #[test]
    fn releasing_hands_the_lease_to_the_next_caller() {
        let dir = tempfile::tempdir().unwrap();
        let held =
            acquire_credential_lease(dir.path(), "openai/acct-1", DEFAULT_LEASE_WAIT).unwrap();
        drop(held);
        acquire_credential_lease(dir.path(), "openai/acct-1", Duration::from_millis(0))
            .expect("a released lease is immediately reusable");
    }

    #[test]
    fn scopes_are_flattened_into_one_path_component() {
        let dir = tempfile::tempdir().unwrap();
        let path = lease_path(dir.path(), "openai/../../acct");
        assert_eq!(path.parent().unwrap(), dir.path().join("credential-leases"));
    }
}
