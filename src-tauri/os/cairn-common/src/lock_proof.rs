use std::path::Path;
#[cfg(unix)]
use std::process::Stdio;
use std::time::Duration;

// WHY: longer than any index or packed-refs rewrite holds its lock, far shorter than the 600 s
// managed-store lease.
pub const LOCK_WAIT: Duration = Duration::from_secs(30);

// WHY: a service manager's minimal PATH must not hide lsof, so the system directories always come
// first.
#[cfg(unix)]
const LSOF_SEARCH_PATH: &str = "/usr/sbin:/usr/bin:/sbin:/bin";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LockHolder {
    pub pid: String,
    pub command: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockIdentity {
    dev: u64,
    ino: u64,
}

#[cfg(unix)]
pub fn lock_holder(lock: &Path) -> Result<Option<LockHolder>, String> {
    let inherited = std::env::var("PATH").unwrap_or_default();
    let search_path = if inherited.is_empty() {
        LSOF_SEARCH_PATH.to_string()
    } else {
        format!("{LSOF_SEARCH_PATH}:{inherited}")
    };
    let output = crate::toolchain_path::command_on_path("lsof", &search_path)
        .args(["-F", "pc", "--"])
        .arg(lock)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .map_err(|error| format!("ask lsof who holds {}: {error}", lock.display()))?;
    match output.status.code() {
        Some(0) => Ok(Some(parse_lsof_holder(&String::from_utf8_lossy(
            &output.stdout,
        )))),
        Some(1) => Ok(None),
        code => Err(format!(
            "ask lsof who holds {}: unexpected exit {code:?}",
            lock.display()
        )),
    }
}

#[cfg(not(unix))]
pub fn lock_holder(_lock: &Path) -> Result<Option<LockHolder>, String> {
    Err("no lsof on this platform to prove the lock unheld".to_string())
}

pub fn parse_lsof_holder(output: &str) -> LockHolder {
    let field = |tag: char| {
        output
            .lines()
            .find_map(|line| line.strip_prefix(tag))
            .map(str::to_string)
            .unwrap_or_else(|| "?".to_string())
    };
    LockHolder {
        pid: field('p'),
        command: field('c'),
    }
}

pub fn lock_age(metadata: &std::fs::Metadata, lock: &Path) -> Result<Duration, String> {
    metadata
        .modified()
        .and_then(|modified| modified.elapsed().map_err(std::io::Error::other))
        .map_err(|error| format!("inspect {}: {error}", lock.display()))
}

#[cfg(unix)]
pub fn prove_abandoned(lock: &Path, stale_after: Duration) -> Result<Option<LockIdentity>, String> {
    use std::os::unix::fs::MetadataExt;

    let metadata = lock
        .metadata()
        .map_err(|error| format!("inspect {}: {error}", lock.display()))?;
    if lock_age(&metadata, lock)? < stale_after {
        return Ok(None);
    }
    match lock_holder(lock)? {
        Some(_) => Ok(None),
        None => Ok(Some(LockIdentity {
            dev: metadata.dev(),
            ino: metadata.ino(),
        })),
    }
}

#[cfg(not(unix))]
pub fn prove_abandoned(
    lock: &Path,
    _stale_after: Duration,
) -> Result<Option<LockIdentity>, String> {
    lock_holder(lock).map(|_| None)
}

#[cfg(unix)]
pub fn lock_identity_matches(lock: &Path, identity: LockIdentity) -> Result<bool, String> {
    use std::os::unix::fs::MetadataExt;
    let current = lock
        .metadata()
        .map_err(|error| format!("revalidate {} before removal: {error}", lock.display()))?;
    Ok(current.dev() == identity.dev && current.ino() == identity.ino)
}

#[cfg(not(unix))]
pub fn lock_identity_matches(lock: &Path, _identity: LockIdentity) -> Result<bool, String> {
    Err(format!(
        "cannot revalidate {} before removal on this platform",
        lock.display()
    ))
}

pub fn remove_proven(lock: &Path, identity: LockIdentity) -> Result<bool, String> {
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

    #[cfg(unix)]
    #[test]
    fn a_lock_younger_than_the_wait_is_not_stale() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("packed-refs.lock");
        std::fs::write(&lock, "fresh\n").unwrap();
        assert!(prove_abandoned(&lock, LOCK_WAIT).unwrap().is_none());
    }

    #[cfg(unix)]
    #[test]
    fn an_old_lock_a_live_process_holds_open_is_never_removed() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("packed-refs.lock");
        std::fs::write(&lock, "held by a live writer\n").unwrap();

        let held = std::fs::File::open(&lock).unwrap();
        assert!(
            prove_abandoned(&lock, Duration::ZERO).unwrap().is_none(),
            "a lock a live process holds open must never be proven stale, however old it looks"
        );
        assert_eq!(
            lock_holder(&lock).unwrap().map(|holder| holder.pid),
            Some(std::process::id().to_string()),
            "names the live holder"
        );

        drop(held);
        let identity = prove_abandoned(&lock, Duration::ZERO).unwrap().unwrap();
        assert!(remove_proven(&lock, identity).unwrap());
        assert!(!lock.exists(), "a proven-abandoned lock is removed");
    }

    #[cfg(unix)]
    #[test]
    fn replacement_after_stale_proof_is_not_the_proven_lock() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("packed-refs.lock");
        std::fs::write(&lock, "old\n").unwrap();
        let identity = prove_abandoned(&lock, Duration::ZERO).unwrap().unwrap();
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

    #[test]
    fn lsof_field_output_names_the_first_holder() {
        assert_eq!(
            parse_lsof_holder("p4242\ncgit\nf3\np99\ncjj\n"),
            LockHolder {
                pid: "4242".to_string(),
                command: "git".to_string()
            }
        );
        assert_eq!(parse_lsof_holder("").pid, "?");
    }

    #[cfg(not(unix))]
    #[test]
    fn a_platform_without_lsof_never_proves_a_lock_abandoned() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("index.lock");
        std::fs::write(&lock, "orphaned\n").unwrap();
        assert!(prove_abandoned(&lock, Duration::ZERO).is_err());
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
