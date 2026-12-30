use std::path::{Path, PathBuf};
#[cfg(all(unix, not(target_os = "linux")))]
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;
#[cfg(all(unix, not(target_os = "linux")))]
use std::time::Instant;

#[cfg(target_os = "linux")]
mod procfs;

// WHY: longer than any index or packed-refs rewrite holds its lock, far shorter than the 600 s
// managed-store lease.
pub const LOCK_WAIT: Duration = Duration::from_secs(30);

// WHY: a service manager's minimal PATH must not hide lsof, so the system directories always come
// first.
#[cfg(all(unix, not(target_os = "linux")))]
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

#[derive(Debug, thiserror::Error)]
pub enum LockProofError {
    #[error("ask lsof who holds {}: lsof timed out", .0.display())]
    TimedOut(PathBuf),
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

#[cfg(all(unix, not(target_os = "linux")))]
pub fn lock_holder(lock: &Path) -> Result<Option<LockHolder>, LockProofError> {
    probe_holder(lsof_command(), lock, Duration::from_secs(5))
}

#[cfg(all(unix, not(target_os = "linux")))]
fn lsof_command() -> Command {
    let inherited = std::env::var("PATH").unwrap_or_default();
    let search_path = if inherited.is_empty() {
        LSOF_SEARCH_PATH.to_string()
    } else {
        format!("{LSOF_SEARCH_PATH}:{inherited}")
    };
    crate::toolchain_path::command_on_path("lsof", &search_path)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn probe_holder(
    command: Command,
    lock: &Path,
    timeout: Duration,
) -> Result<Option<LockHolder>, LockProofError> {
    probe_holder_with(command, lock, timeout, Command::spawn)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn probe_holder_with(
    mut command: Command,
    lock: &Path,
    timeout: Duration,
    spawn: impl FnOnce(&mut Command) -> std::io::Result<Child>,
) -> Result<Option<LockHolder>, LockProofError> {
    let diagnostic =
        |error: std::io::Error| format!("ask lsof who holds {}: {error}", lock.display());
    let child = spawn(
        command
            .args(["-n", "-P", "-F", "pc", "--"])
            .arg(lock)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped()),
    )
    .map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            LockProofError::Unavailable(diagnostic(error))
        } else {
            LockProofError::Failed(diagnostic(error))
        }
    })?;
    let (status, stdout) = lsof_output(child, timeout).map_err(|error| {
        if error.kind() == std::io::ErrorKind::TimedOut {
            LockProofError::TimedOut(lock.to_path_buf())
        } else {
            LockProofError::Failed(diagnostic(error))
        }
    })?;
    match status.code() {
        Some(0) => Ok(Some(parse_lsof_holder(&String::from_utf8_lossy(&stdout)))),
        Some(1) => Ok(None),
        code => Err(LockProofError::Failed(format!(
            "ask lsof who holds {}: unexpected exit {code:?}",
            lock.display()
        ))),
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
fn lsof_output(mut child: Child, timeout: Duration) -> std::io::Result<(ExitStatus, Vec<u8>)> {
    use std::io::{self, Read};

    let deadline = Instant::now() + timeout;
    let timed_out = || io::Error::new(io::ErrorKind::TimedOut, "lsof timed out");
    let mut pipe = child.stdout.take().expect("piped stdout");
    let (send, receive) = std::sync::mpsc::channel();
    let result = (|| {
        std::thread::Builder::new().spawn(move || {
            let mut stdout = Vec::new();
            let read = pipe.read_to_end(&mut stdout).map(|_| stdout);
            let _ = send.send(read);
        })?;
        let status = wait_until(&mut child, deadline)?.ok_or_else(timed_out)?;
        let stdout = receive
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|error| match error {
                std::sync::mpsc::RecvTimeoutError::Timeout => timed_out(),
                std::sync::mpsc::RecvTimeoutError::Disconnected => {
                    io::Error::other("lsof stdout reader stopped")
                }
            })??;
        Ok((status, stdout))
    })();
    if result.is_err() {
        let _ = child.kill();
        // WHY: a kernel-blocked child may not process SIGKILL immediately.
        if !matches!(
            wait_until(&mut child, Instant::now() + Duration::from_millis(100)),
            Ok(Some(_))
        ) {
            std::thread::spawn(move || {
                let _ = child.wait();
            });
        }
    }
    result
}

#[cfg(all(unix, not(target_os = "linux")))]
fn wait_until(child: &mut Child, deadline: Instant) -> std::io::Result<Option<ExitStatus>> {
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(Some(status));
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Ok(None);
        }
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

#[cfg(not(unix))]
pub fn lock_holder(_lock: &Path) -> Result<Option<LockHolder>, LockProofError> {
    Err(LockProofError::Unavailable(
        "no way on this platform to prove the lock unheld".to_string(),
    ))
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
pub fn prove_abandoned(
    lock: &Path,
    stale_after: Duration,
) -> Result<Option<LockIdentity>, LockProofError> {
    prove_abandoned_with(lock, stale_after, lock_holder)
}

#[cfg(unix)]
fn prove_abandoned_with(
    lock: &Path,
    stale_after: Duration,
    probe: impl FnOnce(&Path) -> Result<Option<LockHolder>, LockProofError>,
) -> Result<Option<LockIdentity>, LockProofError> {
    use std::os::unix::fs::MetadataExt;

    let metadata = lock
        .metadata()
        .map_err(|error| LockProofError::Failed(format!("inspect {}: {error}", lock.display())))?;
    if lock_age(&metadata, lock).map_err(LockProofError::Failed)? < stale_after {
        return Ok(None);
    }
    match probe(lock)? {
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
) -> Result<Option<LockIdentity>, LockProofError> {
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

    #[cfg(all(unix, not(target_os = "linux")))]
    #[test]
    fn an_old_lock_a_live_process_holds_open_is_never_removed() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("packed-refs.lock");
        std::fs::write(&lock, "held by a live writer\n").unwrap();

        let held = std::fs::File::open(&lock).unwrap();
        assert!(
            prove_abandoned_with(&lock, Duration::ZERO, |path| {
                probe_holder(
                    fake_lsof("printf 'p4242\\ncgit\\n'"),
                    path,
                    Duration::from_secs(5),
                )
            })
            .unwrap()
            .is_none(),
            "a lock a live process holds open must never be proven stale, however old it looks"
        );
        drop(held);
        let identity = prove_abandoned_with(&lock, Duration::ZERO, no_holder)
            .unwrap()
            .unwrap();
        assert!(remove_proven(&lock, identity).unwrap());
        assert!(!lock.exists(), "a proven-abandoned lock is removed");
    }

    #[cfg(unix)]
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

    #[cfg(all(unix, not(target_os = "linux")))]
    fn fake_lsof(script: &str) -> Command {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", script, "fake-lsof"]);
        command
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    fn no_holder(lock: &Path) -> Result<Option<LockHolder>, LockProofError> {
        probe_holder(fake_lsof("exit 1"), lock, Duration::from_secs(5))
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    #[test]
    fn stalled_lsof_is_killed_and_reaped_without_proving_abandonment() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("index.lock");
        std::fs::write(&lock, "").unwrap();
        let mut pid = None;
        let started = Instant::now();
        let error = prove_abandoned_with(&lock, Duration::ZERO, |path| {
            probe_holder_with(
                fake_lsof("exec /bin/sleep 30"),
                path,
                Duration::from_millis(500),
                |command| {
                    let child = command.spawn()?;
                    pid = Some(child.id() as libc::pid_t);
                    Ok(child)
                },
            )
        })
        .unwrap_err();
        assert!(matches!(error, LockProofError::TimedOut(_)), "{error}");
        assert!(started.elapsed() < Duration::from_secs(3));
        let pid = pid.unwrap();
        assert_eq!(
            unsafe { libc::waitpid(pid, std::ptr::null_mut(), libc::WNOHANG) },
            -1
        );
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ECHILD)
        );
        assert!(lock.exists());
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    #[test]
    fn real_lsof_names_a_lock_held_by_this_process() {
        let temp = TempDir::new().unwrap();
        let lock = temp.path().join("index.lock");
        let _held = std::fs::File::create(&lock).unwrap();
        let pid = std::process::id().to_string();
        let mut command = lsof_command();
        command.args(["-a", "-p", &pid]);
        let holder = probe_holder(command, &lock, Duration::from_secs(5))
            .unwrap()
            .unwrap();
        assert_eq!(holder.pid, pid);
        assert_ne!(holder.command, "?");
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
    fn a_platform_without_a_holder_probe_never_proves_a_lock_abandoned() {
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
