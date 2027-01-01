use std::path::Path;
use std::time::Duration;

#[cfg(target_os = "macos")]
mod libproc;
#[cfg(target_os = "linux")]
mod procfs;
#[cfg(target_os = "macos")]
mod unless_open;

// WHY: longer than any index or packed-refs rewrite holds its lock, far shorter than the 600 s
// managed-store lease.
pub const LOCK_WAIT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockHolder {
    pub pid: String,
    pub command: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LockIdentity {
    dev: u64,
    ino: u64,
}

#[cfg(unix)]
impl LockIdentity {
    fn of(metadata: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Removal {
    Removed,
    Held,
    TooRecent,
    Replaced,
    Missing,
}

#[derive(Debug, thiserror::Error)]
pub enum LockProofError {
    // WHY: this machine cannot answer for any lock, so a caller may fall back to the lock's age;
    // `Withheld` means a process that may hold this one went unseen, so a caller must not.
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Withheld(String),
    #[error("{0}")]
    Failed(String),
}

#[cfg(target_os = "linux")]
pub fn lock_holder(lock: &Path) -> Result<Option<LockHolder>, LockProofError> {
    procfs::ProcessTable::host().holder(lock)
}

#[cfg(target_os = "macos")]
pub fn lock_holder(lock: &Path) -> Result<Option<LockHolder>, LockProofError> {
    libproc::holder(lock)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn lock_holder(_lock: &Path) -> Result<Option<LockHolder>, LockProofError> {
    Err(LockProofError::Unavailable(
        "no way on this platform to prove the lock unheld".to_string(),
    ))
}

pub fn lock_age(metadata: &std::fs::Metadata, lock: &Path) -> Result<Duration, String> {
    metadata
        .modified()
        .and_then(|modified| modified.elapsed().map_err(std::io::Error::other))
        .map_err(|error| format!("inspect {}: {error}", lock.display()))
}

pub fn remove_abandoned(lock: &Path, stale_after: Duration) -> Result<Removal, LockProofError> {
    let metadata = match lock.symlink_metadata() {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Removal::Missing),
        Err(error) => {
            return Err(LockProofError::Failed(format!(
                "inspect {}: {error}",
                lock.display()
            )));
        }
    };
    if !metadata.is_file() {
        return Err(LockProofError::Failed(format!(
            "inspect {}: a lock is a regular file",
            lock.display()
        )));
    }
    if lock_age(&metadata, lock).map_err(LockProofError::Failed)? < stale_after {
        return Ok(Removal::TooRecent);
    }
    #[cfg(target_os = "macos")]
    let removal = unless_open::remove(lock, LockIdentity::of(&metadata));
    #[cfg(not(target_os = "macos"))]
    let removal = prove_then_remove(lock, stale_after);
    removal
}

#[cfg(not(target_os = "macos"))]
fn prove_then_remove(lock: &Path, stale_after: Duration) -> Result<Removal, LockProofError> {
    let removal = prove_abandoned(lock, stale_after).and_then(|proof| match proof {
        None => Ok(Removal::Held),
        Some(identity) => remove_proven(lock, identity)
            .map(|removed| {
                if removed {
                    Removal::Removed
                } else {
                    Removal::Replaced
                }
            })
            .map_err(LockProofError::Failed),
    });
    let missing = || {
        lock.symlink_metadata()
            .is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
    };
    match removal {
        Err(LockProofError::Failed(_)) if missing() => Ok(Removal::Missing),
        removal => removal,
    }
}

#[cfg(all(unix, not(target_os = "macos")))]
fn prove_abandoned(
    lock: &Path,
    stale_after: Duration,
) -> Result<Option<LockIdentity>, LockProofError> {
    prove_abandoned_with(lock, stale_after, lock_holder)
}

#[cfg(all(unix, not(target_os = "macos")))]
fn prove_abandoned_with(
    lock: &Path,
    stale_after: Duration,
    probe: impl FnOnce(&Path) -> Result<Option<LockHolder>, LockProofError>,
) -> Result<Option<LockIdentity>, LockProofError> {
    let metadata = lock
        .metadata()
        .map_err(|error| LockProofError::Failed(format!("inspect {}: {error}", lock.display())))?;
    if lock_age(&metadata, lock).map_err(LockProofError::Failed)? < stale_after {
        return Ok(None);
    }
    match probe(lock)? {
        Some(_) => Ok(None),
        None => Ok(Some(LockIdentity::of(&metadata))),
    }
}

#[cfg(not(unix))]
fn prove_abandoned(
    lock: &Path,
    _stale_after: Duration,
) -> Result<Option<LockIdentity>, LockProofError> {
    lock_holder(lock).map(|_| None)
}

#[cfg(all(unix, not(target_os = "macos")))]
fn lock_identity_matches(lock: &Path, identity: LockIdentity) -> Result<bool, String> {
    let current = lock
        .metadata()
        .map_err(|error| format!("revalidate {} before removal: {error}", lock.display()))?;
    Ok(LockIdentity::of(&current) == identity)
}

#[cfg(not(unix))]
fn lock_identity_matches(lock: &Path, _identity: LockIdentity) -> Result<bool, String> {
    Err(format!(
        "cannot revalidate {} before removal on this platform",
        lock.display()
    ))
}

#[cfg(not(target_os = "macos"))]
fn remove_proven(lock: &Path, identity: LockIdentity) -> Result<bool, String> {
    if !lock_identity_matches(lock, identity)? {
        return Ok(false);
    }
    std::fs::remove_file(lock)
        .map_err(|error| format!("remove proven-stale {}: {error}", lock.display()))?;
    Ok(true)
}

// WHY: narrow on purpose: gix's phrasings (surfaced by jj) and git's own; anything broader would
// retry genuine failures for thirty seconds.
pub fn packed_refs_lock_error(error: &str) -> bool {
    error.contains("packed-refs.lock")
        || error.contains("packed-ref file could not be obtained")
        || error.contains("lock for the packed-ref")
}

// WHY: the same `Unable to create` and `cannot lock ref` prefixes also open permanent failures
// (permission denied, read-only file system, ref conflicts), deliberately not matched.
pub fn git_lock_contention(error: &str) -> bool {
    error.contains(".lock': File exists")
        || (error.contains("could not be obtained")
            && (error.contains(".lock") || error.contains("lock for the packed-ref")))
}

pub fn contended_lock_path(error: &str) -> Option<std::path::PathBuf> {
    ["Unable to create '", "The lock for '"]
        .into_iter()
        .find_map(|open| {
            let rest = &error[error.find(open)? + open.len()..];
            let path = &rest[..rest.find('\'')?];
            path.ends_with(".lock")
                .then(|| std::path::PathBuf::from(path))
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    // WHY: a child another test is starting in this process holds a copy of the lock until it
    // executes its program.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub(super) fn once_released(remove: impl Fn() -> Removal) -> Removal {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let removal = remove();
            if removal != Removal::Held || std::time::Instant::now() >= deadline {
                return removal;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn a_lock_younger_than_the_wait_or_already_gone_is_not_removed() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("packed-refs.lock");
        assert_eq!(
            remove_abandoned(&lock, Duration::ZERO).unwrap(),
            Removal::Missing
        );
        std::fs::write(&lock, "fresh\n").unwrap();
        assert_eq!(
            remove_abandoned(&lock, LOCK_WAIT).unwrap(),
            Removal::TooRecent
        );
        assert!(lock.exists());
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn an_old_lock_is_removed_only_once_nothing_has_it_open() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("packed-refs.lock");
        let held = std::fs::File::create(&lock).unwrap();
        assert_eq!(
            remove_abandoned(&lock, Duration::ZERO).unwrap(),
            Removal::Held
        );
        assert!(lock.exists());
        drop(held);
        assert_eq!(
            once_released(|| remove_abandoned(&lock, Duration::ZERO).unwrap()),
            Removal::Removed
        );
        assert!(!lock.exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_link_in_the_locks_place_is_left_alone() {
        let temp = TempDir::new().unwrap();
        let (target, lock) = (temp.path().join("index"), temp.path().join("index.lock"));
        std::fs::write(&target, "index\n").unwrap();
        std::os::unix::fs::symlink(&target, &lock).unwrap();
        assert!(remove_abandoned(&lock, Duration::ZERO).is_err());
        assert!(lock.symlink_metadata().is_ok() && target.exists());
    }

    #[cfg(all(unix, not(target_os = "macos")))]
    #[test]
    fn replacement_after_stale_proof_is_not_the_proven_lock() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("packed-refs.lock");
        std::fs::write(&lock, "old\n").unwrap();
        let identity = prove_abandoned_with(&lock, Duration::ZERO, |_| Ok(None))
            .unwrap()
            .unwrap();
        // WHY: holding the original inode open stops the filesystem from handing its number to the
        // replacement.
        let _original = std::fs::File::open(&lock).unwrap();
        std::fs::remove_file(&lock).unwrap();
        std::fs::write(&lock, "new live writer\n").unwrap();
        assert!(!lock_identity_matches(&lock, identity).unwrap());
        assert!(
            !remove_proven(&lock, identity).unwrap(),
            "a replacement is never removed on the strength of its predecessor's proof"
        );
        assert!(lock.exists());
    }

    #[cfg(not(unix))]
    #[test]
    fn a_platform_without_a_holder_probe_never_proves_a_lock_abandoned() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("index.lock");
        std::fs::write(&lock, "orphaned\n").unwrap();
        assert!(remove_abandoned(&lock, Duration::ZERO).is_err());
        assert!(lock.exists());
    }

    // WHY: verbatim git 2.50 diagnostics.
    #[test]
    fn git_lock_contention_is_the_lock_already_existing() {
        for contended in [
            "discard tracked claim residue: fatal: Unable to create '/r/.git/worktrees/s/index.lock': \
             File exists.\n\nAnother git process seems to be running in this repository",
            "fatal: update_ref failed for ref 'refs/heads/x': cannot lock ref 'refs/heads/x': Unable \
             to create '/r/.git/refs/heads/x.lock': File exists.",
            "error: Unable to create '/r/.git/packed-refs.lock': File exists.",
            "The lock for '/r/.git/packed-refs.lock' could not be obtained",
            "The lock for the packed-ref file could not be obtained",
        ] {
            assert!(git_lock_contention(contended), "{contended}");
        }
        for permanent in [
            "discard tracked claim residue: fatal: Unable to create '/r/.git/index.lock': Permission \
             denied",
            "fatal: Unable to create '/r/.git/worktrees/s/index.lock': Read-only file system",
            "fatal: update_ref failed for ref 'refs/cairn/p': cannot lock ref 'refs/cairn/p': Unable \
             to create '/r/.git/refs/cairn/p.lock': Permission denied",
            "fatal: update_ref failed for ref 'refs/heads/a/b': cannot lock ref 'refs/heads/a/b': \
             'refs/heads/a' exists; cannot create 'refs/heads/a/b'",
            "fatal: update_ref failed for ref 'refs/heads/broken': cannot lock ref \
             'refs/heads/broken': unable to resolve reference 'refs/heads/broken': reference broken",
            "read claim index: fatal: index file corrupt",
            "fatal: Unable to create temporary file: No space left on device",
        ] {
            assert!(!git_lock_contention(permanent), "{permanent}");
        }
    }

    #[test]
    fn the_contended_lock_is_named_from_the_diagnostic() {
        assert_eq!(
            contended_lock_path(
                "fatal: Unable to create '/r/.git/worktrees/s/index.lock': File exists."
            ),
            Some(std::path::PathBuf::from("/r/.git/worktrees/s/index.lock"))
        );
        assert_eq!(
            contended_lock_path("The lock for '/r/.git/packed-refs.lock' could not be obtained"),
            Some(std::path::PathBuf::from("/r/.git/packed-refs.lock"))
        );
        assert_eq!(
            contended_lock_path("The lock for the packed-ref file could not be obtained"),
            None
        );
    }
}
