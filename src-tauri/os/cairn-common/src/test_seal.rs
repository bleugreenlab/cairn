//! The test-process seal: a Rust test binary is structurally unable to reach a
//! live Cairn home.
//!
//! An unsealed test process reaches live state two ways:
//!
//! - **Home inheritance.** `HOME` and `CAIRN_HOME` name the live home, so a test
//!   that saves settings, an agent, or a workflow commits into the workspace
//!   repository there, and the workspace save path pushes that commit to the
//!   repository's real origin.
//! - **Repository discovery.** A build slot's scratch, which an agent shell
//!   exports as `TMPDIR`, lives under `<home>/build-slots`, and so may a jj-only
//!   checkout the tests run from. Git run in a directory that is not itself a
//!   repository walks upward until it finds one, and the first one above a slot
//!   is the home's own `.git`: a remote set or a commit made "in a temp repo"
//!   lands in the live workspace repository instead.
//!
//! [`seal_process`] closes both before any test runs. It moves `HOME`,
//! `CAIRN_HOME`, and the temp directory into a fresh root outside every live
//! home, and puts that root and every live home on `GIT_CEILING_DIRECTORIES`, so
//! no git command in the process tree can discover a repository at or above
//! either. The Rust test runner (`scripts/lib/rust-test-scratch.ts`) applies the
//! same seal to every child it starts and marks it with [`SEALED_ENV`]; a test
//! binary started any other way, such as a bare `cargo test` from an agent
//! shell, seals itself. Each test binary calls [`seal_process`] from a
//! constructor that runs before `main`, because a test that resolved a home
//! before the seal moved it would keep the live one.
//!
//! The seal is also what test processes share: [`shared_cache_root`] names the
//! run-wide directory where [`publish_shared`] keeps immutable entries (a
//! pinned jj snapshot, a git and jj fixture template) that every process of
//! the run reuses and the runner deletes with the seal.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

/// Names the seal root of an already-sealed process. A process that inherits it
/// leaves its environment alone, so a runner-sealed test, and every child a
/// sealed test spawns, keeps the one seal it was given.
pub const SEALED_ENV: &str = "CAIRN_TEST_SEALED";

/// Set by the executor to a command's directory under the cell's own scratch.
/// When it is set, the inherited `TMPDIR` is a node's travelling scratch and is
/// never used for test leftovers.
const CELL_TMPDIR_ENV: &str = "CAIRN_CELL_TMPDIR";

/// The executor's tool cache, sealed out for the reason the runner gives: a test
/// that builds a fence policy in-process would otherwise grant the machine's
/// real cache to the sandboxes it spawns.
const TOOL_CACHE_ENV: &str = "CAIRN_TOOL_CACHE";

/// One sealed process's layout. `home` serves as both `HOME` and `CAIRN_HOME`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seal {
    pub root: PathBuf,
    pub home: PathBuf,
    pub temp: PathBuf,
}

impl Seal {
    fn at(root: PathBuf) -> Self {
        Self {
            home: root.join("home"),
            temp: root.join("tmp"),
            root,
        }
    }
}

/// Every Cairn home this process could treat as live: an explicit `CAIRN_HOME`,
/// and both default homes under `HOME`. Which default
/// [`cairn_home`](crate::paths::cairn_home) picks depends on the build mode, so
/// both are protected whether or not `CAIRN_HOME` is set.
pub fn live_homes(cairn_home: Option<&Path>, home: Option<&Path>) -> Vec<PathBuf> {
    let mut homes = Vec::new();
    if let Some(explicit) = cairn_home.filter(|path| !path.as_os_str().is_empty()) {
        homes.push(explicit.to_path_buf());
    }
    if let Some(home) = home {
        homes.push(home.join(".cairn"));
        homes.push(home.join(".cairn-dev"));
    }
    homes
}

/// Whether `child` is `parent` or lies beneath it, judged both as written and
/// with symlinks resolved, so neither macOS's `/var` -> `/private/var` nor a
/// symlinked home lets a path inside a live home pass as outside it.
pub fn is_within(parent: &Path, child: &Path) -> bool {
    if child.starts_with(parent) {
        return true;
    }
    match (parent.canonicalize(), child.canonicalize()) {
        (Ok(parent), Ok(child)) => child.starts_with(parent),
        _ => false,
    }
}

/// The directory the seal root is created in: the first candidate outside every
/// live home. Candidates run nearest first, so a temp directory that is already
/// safe is used as is.
pub fn seal_base(candidates: &[PathBuf], live: &[PathBuf]) -> Option<PathBuf> {
    candidates
        .iter()
        .find(|candidate| live.iter().all(|home| !is_within(home, candidate)))
        .cloned()
}

/// `GIT_CEILING_DIRECTORIES` for a sealed process: whatever the caller already
/// set, then the seal root, then every live home. Git never climbs into a
/// ceiling while discovering a repository, so a live home's `.git` cannot be
/// found from anywhere beneath it, including a test's source checkout.
pub fn git_ceilings(
    existing: Option<&std::ffi::OsStr>,
    seal_root: &Path,
    live: &[PathBuf],
) -> OsString {
    let mut ceilings: Vec<PathBuf> = existing
        .map(|value| std::env::split_paths(value).collect())
        .unwrap_or_default();
    ceilings.push(seal_root.to_path_buf());
    ceilings.extend(live.iter().cloned());
    ceilings.retain(|path| !path.as_os_str().is_empty());
    std::env::join_paths(ceilings).unwrap_or_else(|_| seal_root.as_os_str().to_owned())
}

/// Where a test makes the directory it binds a unix socket fixture in: the
/// nearest directory, from this process's temp directory up to the base its
/// seal root was created in, beneath which a fixture path still fits
/// `sockaddr_un` (104 bytes on macOS, NUL included). See
/// [`socket_fixture_base_within`].
///
/// Panics when not even the seal's base fits: a fixture cannot be placed
/// anywhere this process is known to be allowed to write, and the remedy is a
/// shorter temp root from whoever started the process, not a wider fence.
pub fn socket_fixture_base() -> PathBuf {
    let temp = std::env::temp_dir();
    let seal_root = std::env::var_os(SEALED_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    socket_fixture_base_within(&temp, seal_root.as_deref()).unwrap_or_else(|| {
        panic!(
            "socket fixture: no directory between {} and its seal's base leaves room for a socket path",
            temp.display()
        )
    })
}

/// The pure rule behind [`socket_fixture_base`]: `temp` itself when a fixture
/// fits beneath it, otherwise its nearest ancestor that leaves room, but never
/// above the parent of `seal_root` (the directory the seal was created in).
///
/// The walk stays inside that tree because it is the one temp tree a fenced
/// process is known to write: under an executor cell it is the cell's own temp
/// directory, and a host-wide root such as `/tmp` is not granted on Linux or
/// macOS. A seal nested under a long temp directory therefore puts its socket
/// fixtures in the seal's base rather than leaving the fence's grant. A `temp`
/// outside the seal (or with no seal) is used only as is.
///
/// The reserve covers a fixture's own `/<prefix>XXXXXX/<name>` and the
/// `/private` that macOS canonicalization adds; a fixture longer than that
/// shortens its names rather than raising it.
pub fn socket_fixture_base_within(temp: &Path, seal_root: Option<&Path>) -> Option<PathBuf> {
    const FIXTURE_RESERVE: usize = 24;
    const SOCKET_PATH_MAX: usize = 103;
    let floor = seal_root
        .filter(|root| temp.starts_with(root))
        .and_then(Path::parent)
        .unwrap_or(temp);
    temp.ancestors()
        .take_while(|dir| dir.starts_with(floor))
        .find(|dir| dir.as_os_str().len() + FIXTURE_RESERVE <= SOCKET_PATH_MAX)
        .map(Path::to_path_buf)
}

/// The directory every test process of one run shares for immutable,
/// content-keyed caches, such as a pinned tool snapshot or a fixture template.
///
/// Under the Rust test runner that is the run's sealed temp directory, which
/// the runner hands every process it starts and deletes when the run ends, so
/// an entry is shared by the whole run and outlives none of it. A process that
/// sealed itself has a root of its own, removed when it exits. See
/// [`shared_cache_root_within`] for the rule.
pub fn shared_cache_root() -> PathBuf {
    let seal_root = std::env::var_os(SEALED_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from);
    shared_cache_root_within(&std::env::temp_dir(), seal_root.as_deref())
}

/// The pure rule behind [`shared_cache_root`]: `temp` when it lies inside the
/// seal, otherwise the seal's own temp directory, and `temp` only when there
/// is no seal at all.
///
/// Never `/tmp` or any other host-wide root. A confined Linux cell grants writes
/// only inside the tree its seal was created in, and a cache there would also
/// outlive the run that filled it.
pub fn shared_cache_root_within(temp: &Path, seal_root: Option<&Path>) -> PathBuf {
    match seal_root {
        Some(root) if temp.starts_with(root) => temp.to_path_buf(),
        Some(root) => Seal::at(root.to_path_buf()).temp,
        None => temp.to_path_buf(),
    }
}

/// A hex SHA-256 over `parts`, each length-prefixed so that no two different
/// part lists share a key. The name a [`publish_shared`] entry is keyed by.
pub fn cache_key<'a>(parts: impl IntoIterator<Item = &'a [u8]>) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    format!("{:x}", hasher.finalize())
}

/// Find the shared cache entry `root/name`, or publish it: `build` creates a
/// file or directory at the path it is given, which is then renamed into place
/// whole, so a reader that finds the entry always finds it complete.
///
/// Builders take an exclusive lock on `root/<name>.lock` first, so of the test
/// processes that need an entry at once, one builds it while the rest wait and
/// then use it. The lock is released when its holder exits, so a builder that
/// dies leaves the next one free to start; its partial staging path is left
/// for the run's scratch removal.
///
/// An entry is immutable once published and no test may delete one, because a
/// process beside it may be executing or copying it. Key `name` by everything
/// the entry's contents depend on ([`cache_key`]); the entry goes when the
/// run's seal root does.
pub fn publish_shared(
    root: &Path,
    name: &str,
    build: impl FnOnce(&Path) -> std::io::Result<()>,
) -> std::io::Result<PathBuf> {
    let published = root.join(name);
    if published.exists() {
        return Ok(published);
    }
    std::fs::create_dir_all(root)?;
    // Held until this function returns; dropping the file releases the lock.
    let lock = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join(format!("{name}.lock")))?;
    lock.lock()?;
    if published.exists() {
        return Ok(published);
    }

    let staging = root.join(format!(".{name}.{}", unique_suffix()));
    let remove_staging = |path: &Path| {
        let _ = std::fs::remove_dir_all(path).or_else(|_| std::fs::remove_file(path));
    };
    if let Err(error) = build(&staging) {
        remove_staging(&staging);
        return Err(error);
    }
    match std::fs::rename(&staging, &published) {
        Ok(()) => Ok(published),
        // Someone published without the lock; theirs is complete, so it wins
        // and only this builder's private staging copy goes.
        Err(_) if published.exists() => {
            remove_staging(&staging);
            Ok(published)
        }
        Err(error) => {
            remove_staging(&staging);
            Err(error)
        }
    }
}

/// Unique among this host's processes and this process's calls.
fn unique_suffix() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    format!(
        "building-{}-{nanos:x}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn temp_candidates() -> Vec<PathBuf> {
    let nearest = std::env::var_os(CELL_TMPDIR_ENV)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let mut candidates = vec![nearest];
    if cfg!(windows) {
        let system_root = std::env::var_os("SystemRoot").unwrap_or_else(|| "C:\\Windows".into());
        candidates.push(PathBuf::from(system_root).join("Temp"));
    } else {
        candidates.push(PathBuf::from("/tmp"));
        candidates.push(PathBuf::from("/var/tmp"));
    }
    candidates.retain(|candidate| candidate.is_dir());
    candidates
}

fn create_root(base: &Path) -> PathBuf {
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    for attempt in 0..64u32 {
        let candidate = base.join(format!(
            "cairn-rust-tests-process-{pid}-{nanos:x}-{attempt}"
        ));
        match std::fs::create_dir(&candidate) {
            Ok(()) => return candidate,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => panic!("test seal: cannot create {}: {error}", candidate.display()),
        }
    }
    panic!("test seal: no free seal root under {}", base.display())
}

fn set_if_unset(name: &str, value: PathBuf) {
    if std::env::var_os(name).is_none_or(|current| current.is_empty()) {
        std::env::set_var(name, value);
    }
}

/// Seal this process away from every live Cairn home, unless it is already
/// sealed. Returns the seal it applied, or `None` when it inherited one.
///
/// Mutates the process environment, so it must run before any other thread
/// exists: call it from a constructor that runs before `main`.
pub fn seal_process() -> Option<Seal> {
    if std::env::var_os(SEALED_ENV).is_some_and(|value| !value.is_empty()) {
        return None;
    }
    let inherited_home = dirs::home_dir();
    let explicit_home = std::env::var_os("CAIRN_HOME").map(PathBuf::from);
    let live = live_homes(explicit_home.as_deref(), inherited_home.as_deref());
    let base = seal_base(&temp_candidates(), &live).unwrap_or_else(|| {
        panic!(
            "test seal: no temp directory outside the live Cairn homes {}",
            live.iter()
                .map(|home| home.display().to_string())
                .collect::<Vec<_>>()
                .join(", "),
        )
    });
    let seal = Seal::at(create_root(&base));
    for dir in [&seal.home, &seal.temp] {
        std::fs::create_dir_all(dir)
            .unwrap_or_else(|error| panic!("test seal: cannot create {}: {error}", dir.display()));
    }

    // Toolchains stay where the inherited home keeps them, so a test that runs
    // cargo still finds it once HOME has moved.
    if let Some(home) = &inherited_home {
        set_if_unset("CARGO_HOME", home.join(".cargo"));
        set_if_unset("RUSTUP_HOME", home.join(".rustup"));
    }
    let ceilings = git_ceilings(
        std::env::var_os("GIT_CEILING_DIRECTORIES").as_deref(),
        &seal.root,
        &live,
    );
    std::env::remove_var(TOOL_CACHE_ENV);
    std::env::set_var("HOME", &seal.home);
    std::env::set_var("CAIRN_HOME", &seal.home);
    if cfg!(windows) {
        std::env::set_var("USERPROFILE", &seal.home);
    }
    for name in ["TMPDIR", "TMP", "TEMP"] {
        std::env::set_var(name, &seal.temp);
    }
    std::env::set_var("GIT_CEILING_DIRECTORIES", ceilings);
    std::env::set_var(SEALED_ENV, &seal.root);
    remove_at_exit(&seal.root);
    Some(seal)
}

/// Remove the seal root when the process exits. Best effort: a test killed
/// mid-run never reaches exit, and its root is ordinary temp-directory litter
/// outside every live home.
#[cfg(unix)]
fn remove_at_exit(root: &Path) {
    static ROOT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    extern "C" fn remove_root() {
        if let Some(root) = ROOT.get() {
            let _ = std::fs::remove_dir_all(root);
        }
    }
    if ROOT.set(root.to_path_buf()).is_ok() {
        // SAFETY: `remove_root` is a plain `extern "C" fn()` that touches only a
        // `OnceLock` that was set before registration.
        unsafe {
            libc::atexit(remove_root);
        }
    }
}

#[cfg(not(unix))]
fn remove_at_exit(_root: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn live_homes_protect_an_explicit_home_and_both_defaults() {
        let homes = live_homes(Some(Path::new("/srv/cairn")), Some(Path::new("/home/op")));
        assert_eq!(
            homes,
            ["/srv/cairn", "/home/op/.cairn", "/home/op/.cairn-dev"].map(PathBuf::from)
        );
        assert_eq!(
            live_homes(Some(Path::new("")), Some(Path::new("/home/op"))),
            ["/home/op/.cairn", "/home/op/.cairn-dev"].map(PathBuf::from)
        );
    }

    /// A build slot's scratch is inside the live home, so a temp directory
    /// there must give way to the system temp roots.
    #[test]
    fn a_temp_directory_inside_a_live_home_gives_way() {
        let live = live_homes(None, Some(Path::new("/home/op")));
        let slot_scratch =
            PathBuf::from("/home/op/.cairn/build-slots/CAIRN/.authority/slot-446/scratch");
        let base = seal_base(&[slot_scratch, PathBuf::from("/tmp")], &live);
        assert_eq!(base, Some(PathBuf::from("/tmp")));

        let safe = PathBuf::from("/var/folders/xy/T");
        assert_eq!(seal_base(std::slice::from_ref(&safe), &live), Some(safe));
        assert_eq!(
            seal_base(&[PathBuf::from("/home/op/.cairn-dev/tmp")], &live),
            None
        );
    }

    #[test]
    fn containment_sees_through_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        std::fs::create_dir_all(home.join("scratch")).unwrap();
        let alias = dir.path().join("alias");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&home, &alias).unwrap();
        #[cfg(unix)]
        assert!(is_within(&home, &alias.join("scratch")));
        assert!(is_within(&home, &home));
        assert!(!is_within(&home.join("scratch"), &home));
    }

    /// A seal nested under a cell's temp directory leaves no room for a socket
    /// beneath its own temp, so fixtures climb to the seal's base, which the
    /// fence grants, and never past it to a host root such as `/tmp`.
    #[test]
    fn socket_fixtures_climb_to_the_seal_base_and_no_further() {
        let cell = PathBuf::from("/home/dev/.cairn-exec/tmp/c0123456789a/t0123456789ab");
        let root = cell.join("cairn-rust-tests-nextest-AbC123");
        let temp = root.join("tmp");
        assert!(
            temp.as_os_str().len() + 24 > 103,
            "the fixture must force the climb"
        );
        assert_eq!(socket_fixture_base_within(&temp, Some(&root)), Some(cell));

        let short_root = PathBuf::from("/tmp/seal");
        let short_temp = short_root.join("tmp");
        assert_eq!(
            socket_fixture_base_within(&short_temp, Some(&short_root)),
            Some(short_temp.clone()),
            "a temp directory with room is used as is"
        );

        let deep_cell = PathBuf::from("/home/dev/.cairn-exec/tmp/c0123456789a")
            .join("cairn-cell-tmp-ab6d7cde-b8c6-4ddc-a94f-857104dfea05");
        let deep_root = deep_cell.join("cairn-rust-tests-nextest-AbC123");
        assert_eq!(
            socket_fixture_base_within(&deep_root.join("tmp"), Some(&deep_root)),
            None,
            "a seal base with no room is refused, not escaped"
        );
        assert_eq!(
            socket_fixture_base_within(&deep_root.join("tmp"), None),
            None,
            "without a seal only the temp directory itself is known writable"
        );
    }

    /// The cache is shared through the sealed temp directory, never a host root.
    #[test]
    fn the_shared_cache_stays_inside_the_seal() {
        let root = PathBuf::from("/cell/cairn-rust-tests-nextest-AbC123");
        assert_eq!(
            shared_cache_root_within(&root.join("tmp"), Some(&root)),
            root.join("tmp")
        );
        assert_eq!(
            shared_cache_root_within(Path::new("/tmp"), Some(&root)),
            root.join("tmp"),
            "a temp directory moved outside the seal gives way to the seal's own"
        );
        assert_eq!(
            shared_cache_root_within(Path::new("/var/folders/T"), None),
            PathBuf::from("/var/folders/T")
        );
    }

    #[test]
    fn cache_keys_separate_part_boundaries() {
        let key = |parts: &[&str]| cache_key(parts.iter().map(|part| part.as_bytes()));
        assert_eq!(key(&["a", "bc"]), key(&["a", "bc"]));
        assert_ne!(key(&["a", "bc"]), key(&["ab", "c"]));
        assert_eq!(key(&[]).len(), 64);
    }

    #[test]
    fn concurrent_publishers_build_one_entry_and_leave_no_staging() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let root = tempfile::tempdir().unwrap();
        let builds = AtomicUsize::new(0);
        let entries: Vec<PathBuf> = std::thread::scope(|scope| {
            let callers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        publish_shared(root.path(), "entry", |staging| {
                            builds.fetch_add(1, Ordering::SeqCst);
                            // Long enough that every caller arrives mid-build.
                            std::thread::sleep(std::time::Duration::from_millis(200));
                            std::fs::create_dir(staging)?;
                            std::fs::write(staging.join("file"), b"built")
                        })
                        .unwrap()
                    })
                })
                .collect();
            callers
                .into_iter()
                .map(|caller| caller.join().unwrap())
                .collect()
        });
        for entry in &entries {
            assert_eq!(entry, &root.path().join("entry"));
            assert_eq!(std::fs::read(entry.join("file")).unwrap(), b"built");
        }
        assert_eq!(builds.load(Ordering::SeqCst), 1);
        let mut names: Vec<String> = std::fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, ["entry", "entry.lock"], "no staging path is left");
    }

    #[test]
    fn a_failed_build_publishes_nothing() {
        let root = tempfile::tempdir().unwrap();
        let error = publish_shared(root.path(), "entry", |staging| {
            std::fs::create_dir(staging)?;
            Err(std::io::Error::other("builder failed"))
        })
        .unwrap_err();
        assert_eq!(error.to_string(), "builder failed");
        assert!(!root.path().join("entry").exists());
        let built = publish_shared(root.path(), "entry", |staging| {
            std::fs::write(staging, b"second try")
        })
        .unwrap();
        assert_eq!(std::fs::read(built).unwrap(), b"second try");
    }

    #[test]
    fn ceilings_keep_the_callers_and_add_the_root_and_every_live_home() {
        let live = [PathBuf::from("/home/op/.cairn")];
        let existing = std::env::join_paths(["/work/slot"]).unwrap();
        let ceilings = git_ceilings(Some(&existing), Path::new("/tmp/seal"), &live);
        assert_eq!(
            std::env::split_paths(&ceilings).collect::<Vec<_>>(),
            ["/work/slot", "/tmp/seal", "/home/op/.cairn"].map(PathBuf::from)
        );
    }
}
