//! Append-only project configuration, independent of the project's code repository.
//!
//! The store's Git history is the record check verdicts cite: nothing here
//! rewrites, prunes or garbage-collects it. A SHA named by a check observation
//! must remain available for immutable replay. The one removal is of a store
//! whose project never came into being, by the creation that began it
//! ([`CreatedStore::discard`]); no project ever cited it. Publication is a compare-and-swap
//! ref update, so a stale caller re-reads and re-plans
//! ([`ProjectConfigStore::publish_replanning`]) and never overwrites a
//! concurrent change.
//!
//! Every read resolves HEAD fresh, with one `rev-parse`. A commit's content
//! never changes, so this process keeps what it has read keyed by store
//! repository and commit ID, never by project alone. A commit read for the
//! first time costs one `ls-tree` and one `cat-file --batch`, whatever its file
//! count.
//!
//! Library readers get a materialized view of the commit under
//! `project-config-views/<project-id>/<commit>/`. A view is a derived copy. It
//! is published only by renaming a fully written `preparing-*` directory into
//! place, and every read compares it byte for byte with the commit's blobs,
//! which costs file reads but no Git process. [`sweep_views`] may retire a
//! view while no other process reads the home; the next read rebuilds it.
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, SystemTime};

use cairn_common::identity::{PrincipalPosition, PrincipalRef};
use cairn_config::project_source::WorkspaceSnapshotAccess;

const HEAD_REF: &str = "refs/heads/config";

/// The prefix of a view directory that is not (or no longer) published: one
/// being written, or one being retired by [`sweep_views`].
const VIEW_PREPARATION_PREFIX: &str = "preparing-";

/// How many times a publication re-plans against a store that keeps moving,
/// the same bound library writes re-plan under.
const PUBLICATION_ATTEMPTS: u32 =
    crate::orchestrator::base_advance::preparation::PREPARATION_ATTEMPTS;

type Files = Arc<BTreeMap<String, Vec<u8>>>;

/// Held shared while a read checks or builds a view, and exclusively while
/// [`sweep_views`] retires one, so a view is never retired between a reader's
/// check and the snapshot it returns.
static VIEWS: RwLock<()> = RwLock::new(());

/// What this process has read of each store's commits.
mod commits {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
    use std::time::{Duration, Instant};

    use super::Files;

    /// Commits kept resident after their last snapshot is dropped.
    const RESIDENT: usize = 32;

    struct Slot {
        resident: Option<Files>,
        /// Every snapshot of the commit shares these files.
        live: Weak<BTreeMap<String, Vec<u8>>>,
        used: u64,
        /// When this process last recorded the view's use on disk.
        stamped: Option<Instant>,
    }

    struct Cache {
        tick: u64,
        slots: BTreeMap<(PathBuf, String), Slot>,
    }

    static CACHE: Mutex<Cache> = Mutex::new(Cache {
        tick: 0,
        slots: BTreeMap::new(),
    });

    fn lock() -> MutexGuard<'static, Cache> {
        CACHE.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn key(repo: &Path, sha: &str) -> (PathBuf, String) {
        (repo.to_path_buf(), sha.to_owned())
    }

    impl Cache {
        fn touch(&mut self) -> u64 {
            self.tick += 1;
            self.tick
        }

        fn evict(&mut self) {
            let mut resident: Vec<_> = self
                .slots
                .iter()
                .filter(|(_, slot)| slot.resident.is_some())
                .map(|(key, slot)| (slot.used, key.clone()))
                .collect();
            if resident.len() > RESIDENT {
                resident.sort();
                let excess = resident.len() - RESIDENT;
                for (_, key) in resident.into_iter().take(excess) {
                    if let Some(slot) = self.slots.get_mut(&key) {
                        slot.resident = None;
                    }
                }
            }
            self.slots
                .retain(|_, slot| slot.resident.is_some() || slot.live.strong_count() > 0);
        }
    }

    /// `sha`'s files, if this process has read it.
    pub(super) fn get(repo: &Path, sha: &str) -> Option<Files> {
        let mut cache = lock();
        let tick = cache.touch();
        let slot = cache.slots.get_mut(&key(repo, sha))?;
        let files = slot.resident.clone().or_else(|| slot.live.upgrade())?;
        slot.resident = Some(files.clone());
        slot.used = tick;
        cache.evict();
        Some(files)
    }

    /// Record `sha`'s files as read, returning the copy its snapshots share.
    pub(super) fn insert(repo: &Path, sha: &str, files: BTreeMap<String, Vec<u8>>) -> Files {
        let mut cache = lock();
        let tick = cache.touch();
        let slot = cache.slots.entry(key(repo, sha)).or_insert_with(|| Slot {
            resident: None,
            live: Weak::new(),
            used: tick,
            stamped: None,
        });
        let files = match slot.resident.clone().or_else(|| slot.live.upgrade()) {
            Some(existing) => existing,
            None => {
                let files = Arc::new(files);
                slot.live = Arc::downgrade(&files);
                files
            }
        };
        slot.resident = Some(files.clone());
        slot.used = tick;
        cache.evict();
        files
    }

    /// Whether `sha`'s use is due to be recorded on disk again, claiming it
    /// if so: at most once per `interval` per commit in this process.
    pub(super) fn stamp_due(repo: &Path, sha: &str, interval: Duration) -> bool {
        let mut cache = lock();
        let Some(slot) = cache.slots.get_mut(&key(repo, sha)) else {
            return true;
        };
        let due = slot
            .stamped
            .is_none_or(|stamped| stamped.elapsed() >= interval);
        if due {
            slot.stamped = Some(Instant::now());
        }
        due
    }

    /// Whether a snapshot of `sha` is held, or was read recently enough to be
    /// resident, in this process: the resident copy is itself a strong
    /// reference.
    pub(super) fn in_use(repo: &Path, sha: &str) -> bool {
        lock()
            .slots
            .get(&key(repo, sha))
            .is_some_and(|slot| slot.live.strong_count() > 0)
    }

    /// Drop everything known about `repo`, as a fresh process would start.
    #[cfg(test)]
    pub(crate) fn forget(repo: &Path) {
        lock().slots.retain(|(slot_repo, _), _| slot_repo != repo);
    }
}

/// Which processes read views under a home. Every process that reads one
/// holds a shared lock on `<views>/.readers` for the rest of its life (the OS
/// releases it if the process dies), so [`sweep_views`] can tell whether any
/// other process could be holding a view it would retire.
mod readers {
    use std::collections::BTreeMap;
    use std::fs::{File, OpenOptions, TryLockError};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Mutex, MutexGuard, PoisonError};

    static HELD: Mutex<BTreeMap<PathBuf, File>> = Mutex::new(BTreeMap::new());

    /// Set when a sweep could not retake this process's shared lock: other
    /// processes could then retire views it holds, so it serves none.
    static UNGUARDED: AtomicBool = AtomicBool::new(false);

    fn held() -> MutexGuard<'static, BTreeMap<PathBuf, File>> {
        HELD.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(views: &Path) -> Result<File, String> {
        std::fs::create_dir_all(views).map_err(|e| e.to_string())?;
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(views.join(".readers"))
            .map_err(|e| format!("project config view readers lock: {e}"))
    }

    /// Register this process as a reader of `views`.
    pub(super) fn join(views: &Path) -> Result<(), String> {
        if UNGUARDED.load(Ordering::Acquire) {
            return Err(
                "project config views are no longer served by this process: its \
                        readers lock could not be retaken after a retention sweep. Restart \
                        Cairn."
                    .into(),
            );
        }
        let mut held = held();
        if !held.contains_key(views) {
            let file = open(views)?;
            file.lock_shared()
                .map_err(|e| format!("project config view readers lock: {e}"))?;
            held.insert(views.to_path_buf(), file);
        }
        Ok(())
    }

    /// Run `retire` only if no other process reads `views`, holding them off
    /// until it returns; `None` when another process does. The caller holds
    /// this process's own readers off.
    pub(super) fn alone<T>(
        views: &Path,
        retire: impl FnOnce() -> Result<T, String>,
    ) -> Result<Option<T>, String> {
        let mut held = held();
        let own = match held.remove(views) {
            Some(own) => Some(own),
            None => Some(open(views)?),
        };
        // Re-takes this process's shared lock however the sweep ends, errors
        // and panics included.
        let rejoin = Rejoin {
            held: &mut held,
            views,
            own,
        };
        // This process's own shared lock would conflict with the probe.
        if let Some(own) = &rejoin.own {
            own.unlock()
                .map_err(|e| format!("project config view readers lock: {e}"))?;
        }
        let probe = open(views)?;
        let outcome = match probe.try_lock() {
            Ok(()) => retire().map(Some),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(e)) => Err(format!("project config view readers lock: {e}")),
        };
        // Closing the probe releases its exclusive lock.
        drop(probe);
        drop(rejoin);
        outcome
    }

    struct Rejoin<'a> {
        held: &'a mut BTreeMap<PathBuf, File>,
        views: &'a Path,
        own: Option<File>,
    }

    impl Drop for Rejoin<'_> {
        fn drop(&mut self) {
            let Some(own) = self.own.take() else {
                return;
            };
            match own.lock_shared() {
                Ok(()) => {
                    self.held.insert(self.views.to_path_buf(), own);
                }
                // Never read on as a reader other processes cannot see.
                Err(error) => {
                    UNGUARDED.store(true, Ordering::Release);
                    log::error!(
                        "project config view readers lock could not be retaken for {}: {error}; \
                         this process serves no project config views until restarted",
                        self.views.display()
                    );
                }
            }
        }
    }
}

/// Where every project's committed library views are published under `home`.
pub fn views_root(home: &Path) -> PathBuf {
    home.join("project-config-views")
}

#[derive(Debug, Clone)]
pub enum StoreEffect {
    Write { path: String, bytes: Vec<u8> },
    Delete { path: String },
}

#[derive(Debug, Clone)]
pub struct ProjectConfigStore {
    home: PathBuf,
    project_id: String,
    repo: PathBuf,
}

/// A store [`ProjectConfigStore::create`] has just created exclusively, and
/// the only handle that can remove it again. Dropping it keeps the store.
pub(crate) struct CreatedStore {
    store: ProjectConfigStore,
    creator: PrincipalRef,
}

impl CreatedStore {
    pub(crate) fn store(&self) -> &ProjectConfigStore {
        &self.store
    }

    pub(crate) fn keep(self) -> ProjectConfigStore {
        self.store
    }

    /// Remove the store, whose project never came into being, so creation
    /// can be retried under the same ID.
    ///
    /// The caller must have held the project ID exclusively since creating
    /// it (project creation holds the project row). Even so, a store holding
    /// any commit not authored by its creator was written by someone else and
    /// is refused, left in place. A store set aside but not fully deleted
    /// still frees the ID: the remains sit under a `.discarded-*` name no
    /// project ID can take. Views already materialized from its commits stay
    /// under `project-config-views/<project-id>/` for [`sweep_views`], which
    /// retires a view no store HEAD names once it ages; a view is always
    /// verified against its own commit, so a retry's store never reads one.
    pub(crate) fn discard(self) -> Result<(), String> {
        let repo = &self.store.repo;
        let (_, email, _) = author(&self.creator)?;
        let authors = text(git(repo, &["log", "--all", "--format=%ae"], None)?)?;
        if authors.lines().any(|author| author != email) {
            return Err(format!(
                "project config store {} holds history by another principal and was retained",
                repo.display()
            ));
        }
        discard_dir(repo)
    }
}

/// Owns committed bytes and a fully materialized, commit-specific library view.
/// No mutable checkout files participate in reads. While a snapshot is held,
/// [`sweep_views`] does not retire its view.
#[derive(Debug, Clone)]
pub struct WorkspaceSnapshot {
    project_id: String,
    sha: String,
    repo: PathBuf,
    root: PathBuf,
    files: Files,
}

/// What one publication did: the HEAD its final attempt applied to, and the
/// snapshot it left there. After a re-plan, `before` is the moved HEAD, not
/// the commit the edit was first planned on.
#[derive(Debug, Clone)]
pub struct Publication {
    pub before: String,
    pub after: WorkspaceSnapshot,
}

impl Publication {
    /// Whether a commit was published; an edit that changed nothing is a no-op
    /// with `after` at `before`.
    pub fn changed(&self) -> bool {
        self.before != self.after.sha()
    }
}

/// Why a transaction published nothing.
#[derive(Debug)]
pub enum TransactionError {
    /// HEAD is no longer the commit the effects were planned on.
    Stale,
    Failed(String),
}

impl std::fmt::Display for TransactionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stale => f.write_str("stale project config snapshot; re-read and re-plan"),
            Self::Failed(error) => f.write_str(error),
        }
    }
}

impl From<String> for TransactionError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl From<&str> for TransactionError {
    fn from(error: &str) -> Self {
        Self::Failed(error.to_owned())
    }
}

impl From<TransactionError> for String {
    fn from(error: TransactionError) -> Self {
        error.to_string()
    }
}

impl WorkspaceSnapshot {
    pub fn project_id(&self) -> &str {
        &self.project_id
    }
    pub fn sha(&self) -> &str {
        &self.sha
    }
    pub fn repo_path(&self) -> &Path {
        &self.repo
    }
    pub fn definitions_root(&self) -> &Path {
        &self.root
    }
    pub fn files(&self) -> &BTreeMap<String, Vec<u8>> {
        &self.files
    }
    pub fn file(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        validate_path(path)?;
        Ok(self.files.get(path).cloned())
    }
}

impl WorkspaceSnapshotAccess for WorkspaceSnapshot {
    fn project_id(&self) -> &str {
        self.project_id()
    }
    fn sha(&self) -> &str {
        self.sha()
    }
    fn definitions_root(&self) -> &Path {
        self.definitions_root()
    }
    fn file(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        self.file(path)
    }
}

fn safe_component(value: &str) -> Result<(), String> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || !value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
    {
        return Err(format!("unsafe project config ID: {value:?}"));
    }
    Ok(())
}

fn validate_path(value: &str) -> Result<(), String> {
    if value.is_empty()
        || value.chars().any(|c| c.is_control())
        || value.contains('\\')
        || value.split('/').any(|p| {
            p.is_empty()
                || p == "."
                || p == ".."
                || p.eq_ignore_ascii_case(".git")
                || p.ends_with(['.', ' '])
                || p.contains(':')
                || matches!(
                    p.split('.')
                        .next()
                        .unwrap_or_default()
                        .to_ascii_uppercase()
                        .as_str(),
                    "CON"
                        | "PRN"
                        | "AUX"
                        | "NUL"
                        | "COM1"
                        | "COM2"
                        | "COM3"
                        | "COM4"
                        | "COM5"
                        | "COM6"
                        | "COM7"
                        | "COM8"
                        | "COM9"
                        | "LPT1"
                        | "LPT2"
                        | "LPT3"
                        | "LPT4"
                        | "LPT5"
                        | "LPT6"
                        | "LPT7"
                        | "LPT8"
                        | "LPT9"
                )
        })
        || Path::new(value)
            .components()
            .any(|c| !matches!(c, Component::Normal(_)))
    {
        return Err(format!("unsafe project config path: {value:?}"));
    }
    Ok(())
}

/// Refuse symlinked storage components, including dangling links.
fn check_components(path: &Path) -> Result<(), String> {
    let mut cursor = PathBuf::new();
    for component in path.components() {
        cursor.push(component);
        match std::fs::symlink_metadata(&cursor) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(format!(
                    "symlink in project config storage: {}",
                    cursor.display()
                ))
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(())
}

/// Git processes spawned per store repository, so tests can pin a read's cost.
#[cfg(test)]
pub(crate) mod spawn_census {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    static COUNTS: Mutex<BTreeMap<PathBuf, usize>> = Mutex::new(BTreeMap::new());

    pub(super) fn record(repo: &Path) {
        *COUNTS
            .lock()
            .unwrap()
            .entry(repo.to_path_buf())
            .or_default() += 1;
    }

    /// Git processes spawned for the store at `repo` so far in this process.
    pub(crate) fn count(repo: &Path) -> usize {
        COUNTS
            .lock()
            .unwrap()
            .get(repo)
            .copied()
            .unwrap_or_default()
    }
}

fn command(repo: &Path) -> Command {
    #[cfg(test)]
    spawn_census::record(repo);
    let mut cmd = Command::new("git");
    // Store operations never run hooks, sign commits, or prune historical objects.
    cmd.args([
        "-c",
        "core.hooksPath=disabled-hooks",
        "-c",
        "commit.gpgSign=false",
        "-c",
        "gc.auto=0",
        "-c",
        "maintenance.auto=false",
        "-C",
    ])
    .arg(repo);
    for (key, _) in std::env::vars_os().filter(|(key, _)| key.to_string_lossy().starts_with("GIT_"))
    {
        cmd.env_remove(key);
    }
    cmd.env("GIT_CONFIG_NOSYSTEM", "1")
        .env(
            "GIT_CONFIG_GLOBAL",
            if cfg!(windows) { "NUL" } else { "/dev/null" },
        )
        .env("GIT_NO_REPLACE_OBJECTS", "1");
    cmd
}

fn output(mut cmd: Command, input: Option<&[u8]>) -> Result<Vec<u8>, String> {
    cmd.stdin(if input.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    })
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("project config Git: {e}"))?;
    let stdin = match input {
        Some(input) => Some((input, child.stdin.take().ok_or("missing Git stdin")?)),
        None => None,
    };
    // Stdin is fed while stdout drains: `cat-file --batch` answers as it reads,
    // so writing a long request before reading would deadlock on full pipes.
    let (out, written) = std::thread::scope(|scope| {
        let writer = stdin.map(|(input, mut stdin)| scope.spawn(move || stdin.write_all(input)));
        let out = child.wait_with_output();
        let written = writer.map(|writer| writer.join());
        (out, written)
    });
    let out = out.map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err(format!(
            "project config Git failed: {}",
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    match written {
        Some(Ok(Ok(()))) | None => Ok(out.stdout),
        Some(Ok(Err(error))) => Err(format!("project config Git stdin: {error}")),
        Some(Err(_)) => Err("project config Git stdin writer panicked".into()),
    }
}

fn git(repo: &Path, args: &[&str], input: Option<&[u8]>) -> Result<Vec<u8>, String> {
    let mut cmd = command(repo);
    cmd.args(args);
    output(cmd, input)
}

fn text(bytes: Vec<u8>) -> Result<String, String> {
    String::from_utf8(bytes)
        .map(|v| v.trim().to_owned())
        .map_err(|e| e.to_string())
}

/// Identity is supplied by authenticated mutation context, never by an effect.
/// The full validated principal is also recorded losslessly in the commit message.
fn author(principal: &PrincipalRef) -> Result<(String, String, String), String> {
    principal
        .validate_at(PrincipalPosition::DecisionActor)
        .map_err(|e| e.to_string())?;
    let json = serde_json::to_string(principal).map_err(|e| e.to_string())?;
    let encoded: String = json.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
    let kind = match principal {
        PrincipalRef::Human { .. } => "human",
        PrincipalRef::Agent { .. } => "agent",
        PrincipalRef::Machine { .. } => "machine",
        PrincipalRef::External { .. } => "external",
    };
    Ok((
        format!("Cairn {kind}"),
        format!("{encoded}@principal.cairn"),
        json,
    ))
}

impl ProjectConfigStore {
    /// The store's storage, checked but not yet read.
    fn locate(home: &Path, project_id: &str) -> Result<Self, String> {
        safe_component(project_id)?;
        let home = std::fs::canonicalize(home).map_err(|e| format!("project config home: {e}"))?;
        let repo = home.join("project-config").join(project_id);
        check_components(&repo)?;
        if !repo.join(".git").is_dir() {
            return Err(format!(
                "project config store is not initialized: {}",
                repo.display()
            ));
        }
        check_components(&repo.join(".git"))?;
        Ok(Self {
            home: home.to_owned(),
            project_id: project_id.to_owned(),
            repo,
        })
    }

    /// Open an existing store. Missing/corrupt stores are errors, not absent config.
    pub fn open(home: &Path, project_id: &str) -> Result<Self, String> {
        let store = Self::locate(home, project_id)?;
        store.head()?;
        Ok(store)
    }

    /// Re-acquire the committed view a recorded path lies in, for a reader
    /// that resumes from a path rather than a snapshot (a restarted
    /// workflow): the view is verified or rebuilt and registered like any
    /// read, and stays protected while the returned snapshot is held. `None`
    /// when `path` is not inside a view.
    pub fn reacquire_view_of(
        home: &Path,
        path: &Path,
    ) -> Result<Option<WorkspaceSnapshot>, String> {
        let home = std::fs::canonicalize(home).map_err(|e| format!("project config home: {e}"))?;
        let Ok(inside) = path.strip_prefix(views_root(&home)) else {
            return Ok(None);
        };
        let mut components = inside.components().map(|c| c.as_os_str().to_str());
        let (Some(Some(project_id)), Some(Some(sha))) = (components.next(), components.next())
        else {
            return Err(format!(
                "recorded path is not inside a committed project config view: {}",
                path.display()
            ));
        };
        if safe_component(project_id).is_err() || !is_commit_id(sha) {
            return Err(format!(
                "recorded path is not inside a committed project config view: {}",
                path.display()
            ));
        }
        Self::open(&home, project_id)?.snapshot_at(sha).map(Some)
    }

    /// The store's current committed configuration, read as every source
    /// context load reads it: HEAD resolved fresh with one Git process, and the
    /// commit's content from this process's cache when it has read it before.
    /// Missing/corrupt stores are errors, as [`Self::open`] reports them.
    pub fn current(home: &Path, project_id: &str) -> Result<WorkspaceSnapshot, String> {
        Self::locate(home, project_id)?.snapshot()
    }

    /// Explicit empty committed initialization, attributed to the creating actor.
    pub fn initialize(
        home: &Path,
        project_id: &str,
        principal: &PrincipalRef,
    ) -> Result<Self, String> {
        Self::create(home, project_id, principal).map(CreatedStore::keep)
    }

    /// [`Self::initialize`], returning the capability to discard the store
    /// again should the project it was created for never come into being.
    pub(crate) fn create(
        home: &Path,
        project_id: &str,
        principal: &PrincipalRef,
    ) -> Result<CreatedStore, String> {
        safe_component(project_id)?;
        let _ = author(principal)?;
        let home = std::fs::canonicalize(home).map_err(|e| format!("project config home: {e}"))?;
        let repo = home.join("project-config").join(project_id);
        check_components(&repo)?;
        std::fs::create_dir_all(repo.parent().ok_or("missing store parent")?)
            .map_err(|e| e.to_string())?;
        // Never repair or overwrite an existing store, partial or not: its
        // history may be cited. The exclusive create is what makes the
        // directory this call's to remove if initialization fails below.
        match std::fs::create_dir(&repo) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                return Err(format!(
                    "a project config store already exists for project {project_id} and is never reused or overwritten: {}",
                    repo.display()
                ))
            }
            Err(e) => return Err(format!("create project config store: {e}")),
        }
        let store = Self {
            home,
            project_id: project_id.to_owned(),
            repo,
        };
        let begun = (|| {
            git(
                &store.repo,
                &["init", "--quiet", "--initial-branch=config", "."],
                None,
            )?;
            let tree = text(git(&store.repo, &["mktree"], Some(b""))?)?;
            let sha = store.commit(&tree, None, principal, "Initialize project configuration")?;
            git(
                &store.repo,
                &["update-ref", HEAD_REF, &sha, &"0".repeat(40)],
                None,
            )
        })();
        match begun {
            Ok(_) => Ok(CreatedStore {
                store,
                creator: principal.clone(),
            }),
            Err(error) => match discard_dir(&store.repo) {
                Ok(()) => Err(error),
                Err(discard) => Err(format!(
                    "{error}; additionally failed to remove the partial store: {discard}"
                )),
            },
        }
    }

    fn head(&self) -> Result<String, String> {
        text(git(
            &self.repo,
            &["rev-parse", "--verify", "refs/heads/config^{commit}"],
            None,
        )?)
    }

    pub fn snapshot(&self) -> Result<WorkspaceSnapshot, String> {
        let head = self.head()?;
        self.view_of(head)
    }

    /// Historical snapshots stay readable after subsequent writes or project rename.
    pub fn snapshot_at(&self, sha: &str) -> Result<WorkspaceSnapshot, String> {
        if !is_commit_id(sha) {
            return Err("expected a full project config commit ID".into());
        }
        // A commit this process has read was resolved when it was first read.
        if commits::get(&self.repo, sha).is_some() {
            return self.view_of(sha.to_owned());
        }
        let commit = text(git(
            &self.repo,
            &["rev-parse", "--verify", &format!("{sha}^{{commit}}")],
            None,
        )?)?;
        self.view_of(commit)
    }

    /// The snapshot of `commit`, a resolved commit ID, with its view in place.
    fn view_of(&self, commit: String) -> Result<WorkspaceSnapshot, String> {
        let views = views_root(&self.home).join(&self.project_id);
        check_components(&views)?;
        let root = views.join(&commit);
        check_components(&root)?;
        let files = match commits::get(&self.repo, &commit) {
            Some(files) => files,
            None => commits::insert(&self.repo, &commit, self.read_commit(&commit)?),
        };
        let _views = VIEWS.read().unwrap_or_else(PoisonError::into_inner);
        readers::join(&views_root(&self.home))?;
        if root.exists() {
            // Every read compares the view byte for byte with the commit: any
            // process running as this user can write it, and no cheaper
            // signal (size, mtime) survives a deliberate same-size edit. A
            // published view is never refreshed in place under active readers.
            verify_view(&root, &files)?;
        } else {
            // Never published, or retired since; rebuilt from the same bytes.
            materialize(&views, &root, &files)?;
        }
        // Retention ages a view by its last use as every process records it.
        if commits::stamp_due(&self.repo, &commit, USE_STAMP_INTERVAL) {
            std::fs::write(use_stamp(&views, &commit), b"")
                .map_err(|e| format!("record project config view use: {e}"))?;
        }
        Ok(WorkspaceSnapshot {
            project_id: self.project_id.clone(),
            sha: commit,
            repo: self.repo.clone(),
            root,
            files,
        })
    }

    /// Every file of `commit`: one tree listing, then every blob through one
    /// `cat-file --batch`.
    fn read_commit(&self, commit: &str) -> Result<BTreeMap<String, Vec<u8>>, String> {
        let listing = git(&self.repo, &["ls-tree", "-r", "-z", commit], None)?;
        let mut entries = Vec::new();
        for entry in listing.split(|b| *b == 0).filter(|v| !v.is_empty()) {
            let tab = entry
                .iter()
                .position(|b| *b == b'\t')
                .ok_or("invalid store tree entry")?;
            let metadata = std::str::from_utf8(&entry[..tab]).map_err(|e| e.to_string())?;
            let fields: Vec<_> = metadata.split_whitespace().collect();
            if fields.len() != 3 || fields[0] != "100644" || fields[1] != "blob" {
                return Err(
                    "project config store contains a symlink, executable, or non-file object"
                        .into(),
                );
            }
            let path = std::str::from_utf8(&entry[tab + 1..]).map_err(|e| e.to_string())?;
            validate_path(path)?;
            entries.push((path.to_owned(), fields[2].to_owned()));
        }
        if entries.is_empty() {
            return Ok(BTreeMap::new());
        }
        let request: String = entries.iter().map(|(_, oid)| format!("{oid}\n")).collect();
        let batch = git(
            &self.repo,
            &["cat-file", "--batch"],
            Some(request.as_bytes()),
        )?;
        let mut rest = batch.as_slice();
        let mut files = BTreeMap::new();
        for (path, oid) in entries {
            let newline = rest
                .iter()
                .position(|b| *b == b'\n')
                .ok_or("truncated project config blob batch")?;
            let header = std::str::from_utf8(&rest[..newline]).map_err(|e| e.to_string())?;
            let size = match header.split(' ').collect::<Vec<_>>()[..] {
                [got, "blob", size] if got == oid => size
                    .parse::<usize>()
                    .map_err(|e| format!("project config blob {oid}: {e}"))?,
                _ => return Err(format!("project config blob {oid} unreadable: {header}")),
            };
            let body = newline + 1;
            let end = body + size;
            if rest.len() <= end || rest[end] != b'\n' {
                return Err("truncated project config blob batch".into());
            }
            files.insert(path, rest[body..end].to_vec());
            rest = &rest[end + 1..];
        }
        Ok(files)
    }

    fn commit(
        &self,
        tree: &str,
        parent: Option<&str>,
        principal: &PrincipalRef,
        message: &str,
    ) -> Result<String, String> {
        let (name, email, identity) = author(principal)?;
        let mut cmd = command(&self.repo);
        cmd.args(["commit-tree", tree]);
        if let Some(parent) = parent {
            cmd.args(["-p", parent]);
        }
        cmd.env("GIT_AUTHOR_NAME", &name)
            .env("GIT_AUTHOR_EMAIL", &email)
            .env("GIT_COMMITTER_NAME", &name)
            .env("GIT_COMMITTER_EMAIL", &email);
        text(output(
            cmd,
            Some(format!("{message}\n\nCairn-Principal: {identity}\n").as_bytes()),
        )?)
    }

    /// Apply the complete, prevalidated effect set. An unchanged tree returns the
    /// pinned snapshot without a commit. Stale snapshots are rejected even for no-ops.
    pub fn transaction(
        &self,
        expected_sha: &str,
        principal: &PrincipalRef,
        message: &str,
        effects: &[StoreEffect],
    ) -> Result<WorkspaceSnapshot, TransactionError> {
        let _ = author(principal)?;
        if self.head()? != expected_sha {
            return Err(TransactionError::Stale);
        }
        let before = self.snapshot_at(expected_sha)?;
        let mut files = before.files().clone();
        for effect in effects {
            match effect {
                StoreEffect::Write { path, bytes } => {
                    validate_path(path)?;
                    files.insert(path.clone(), bytes.clone());
                }
                StoreEffect::Delete { path } => {
                    validate_path(path)?;
                    files.remove(path);
                }
            }
        }
        // Refuse platform-dependent aliases and file/directory conflicts before objects.
        let folded: std::collections::BTreeSet<_> =
            files.keys().map(|p| p.to_lowercase()).collect();
        if folded.len() != files.len() {
            return Err("case-aliasing project config paths".into());
        }
        for path in files.keys() {
            let mut parent = Path::new(path).parent();
            while let Some(p) = parent {
                if folded.contains(&p.to_string_lossy().to_lowercase()) {
                    return Err(format!("project config file/directory conflict: {path}").into());
                }
                parent = p.parent();
            }
        }
        let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
        let index = temp.path().join("index");
        let mut cmd = command(&self.repo);
        cmd.env("GIT_INDEX_FILE", &index)
            .args(["read-tree", "--empty"]);
        output(cmd, None)?;
        for (path, bytes) in &files {
            let oid = text(git(
                &self.repo,
                &["hash-object", "-w", "--stdin"],
                Some(bytes),
            )?)?;
            let mut cmd = command(&self.repo);
            cmd.env("GIT_INDEX_FILE", &index).args([
                "update-index",
                "--add",
                "--cacheinfo",
                "100644",
                &oid,
                path,
            ]);
            output(cmd, None)?;
        }
        let mut cmd = command(&self.repo);
        cmd.env("GIT_INDEX_FILE", &index).arg("write-tree");
        let tree = text(output(cmd, None)?)?;
        let old_tree = text(git(
            &self.repo,
            &["rev-parse", &format!("{expected_sha}^{{tree}}")],
            None,
        )?)?;
        if tree == old_tree {
            if self.head()? != expected_sha {
                return Err(TransactionError::Stale);
            }
            return Ok(before);
        }
        let sha = self.commit(&tree, Some(expected_sha), principal, message)?;
        // Materialization/validation failures cannot change the effective ref.
        let snapshot = self.snapshot_at(&sha)?;
        if let Err(error) = git(
            &self.repo,
            &["update-ref", HEAD_REF, &sha, expected_sha],
            None,
        ) {
            return Err(if self.head()? != expected_sha {
                TransactionError::Stale
            } else {
                TransactionError::Failed(format!("project config publication failed: {error}"))
            });
        }
        Ok(snapshot)
    }

    /// Publish `effects`, planned on `planned`, as one transaction. When
    /// another publication moved HEAD first, `replan` carries the original plan
    /// onto the new HEAD (it receives `planned` and that HEAD) or refuses a
    /// genuine conflict; this repeats up to the bound library writes re-plan
    /// under. Each attempt is the ordinary compare-and-swap transaction, so at
    /// most one commit is published.
    pub fn publish_replanning(
        &self,
        planned: &WorkspaceSnapshot,
        principal: &PrincipalRef,
        message: &str,
        effects: Vec<StoreEffect>,
        mut replan: impl FnMut(
            &WorkspaceSnapshot,
            &WorkspaceSnapshot,
        ) -> Result<Vec<StoreEffect>, String>,
    ) -> Result<Publication, String> {
        let (mut base, mut effects) = (planned.sha().to_owned(), effects);
        for attempt in 1..=PUBLICATION_ATTEMPTS {
            match self.transaction(&base, principal, message, &effects) {
                Ok(after) => {
                    return Ok(Publication {
                        before: base,
                        after,
                    })
                }
                Err(TransactionError::Stale) if attempt < PUBLICATION_ATTEMPTS => {
                    let head = self.snapshot()?;
                    effects = replan(planned, &head)?;
                    base = head.sha().to_owned();
                }
                Err(TransactionError::Stale) => break,
                Err(TransactionError::Failed(error)) => return Err(error),
            }
        }
        Err(format!(
            "The project's Workspace configuration kept changing across {PUBLICATION_ATTEMPTS} \
             publication attempts; nothing was published."
        ))
    }

    /// [`Self::publish_replanning`] for whole-file effects: they carry onto a
    /// moved HEAD unchanged unless a file they touch was changed differently
    /// in between, which is refused naming the file.
    pub fn publish_file_effects(
        &self,
        planned: &WorkspaceSnapshot,
        principal: &PrincipalRef,
        message: &str,
        effects: Vec<StoreEffect>,
    ) -> Result<Publication, String> {
        let original = effects.clone();
        self.publish_replanning(planned, principal, message, effects, |planned, head| {
            let conflicts: Vec<&str> = original
                .iter()
                .filter_map(|effect| {
                    let (path, ours) = match effect {
                        StoreEffect::Write { path, bytes } => (path, Some(bytes)),
                        StoreEffect::Delete { path } => (path, None),
                    };
                    let theirs = head.files().get(path);
                    (planned.files().get(path) != theirs && theirs != ours).then_some(path.as_str())
                })
                .collect();
            if conflicts.is_empty() {
                Ok(original.clone())
            } else {
                Err(concurrent_change_refusal(&conflicts, head))
            }
        })
    }
}

/// The refusal for an edit whose own paths changed after it was planned.
pub fn concurrent_change_refusal(paths: &[&str], head: &WorkspaceSnapshot) -> String {
    format!(
        "Refused: {} changed in the project's Workspace configuration (now at {}) after this \
         edit was planned from an earlier commit; nothing was published. Re-read it and make \
         the edit again.",
        paths.join(", "),
        &head.sha()[..12]
    )
}

/// How often one process re-records a view's use on disk.
const USE_STAMP_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// The file beside a view whose modification time is its last recorded use.
/// It lives outside the view, whose contents must match the commit exactly.
fn use_stamp(views: &Path, commit: &str) -> PathBuf {
    views.join(format!("{commit}.used"))
}

fn is_commit_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Publish `files` as the view at `root`: written in full under a
/// `preparing-*` name, then renamed into place.
fn materialize(views: &Path, root: &Path, files: &BTreeMap<String, Vec<u8>>) -> Result<(), String> {
    std::fs::create_dir_all(views).map_err(|e| e.to_string())?;
    let temp = tempfile::Builder::new()
        .prefix(VIEW_PREPARATION_PREFIX)
        .tempdir_in(views)
        .map_err(|e| e.to_string())?;
    for (path, bytes) in files {
        let target = temp.path().join(path);
        std::fs::create_dir_all(target.parent().ok_or("missing view parent")?)
            .map_err(|e| e.to_string())?;
        std::fs::write(&target, bytes).map_err(|e| e.to_string())?;
    }
    match std::fs::rename(temp.path(), root) {
        Ok(()) => Ok(()),
        // Another reader may have published this identical immutable view.
        Err(_) if root.is_dir() => {
            verify_view(root, files).map_err(|_| "conflicting committed project config view".into())
        }
        Err(e) => Err(e.to_string()),
    }
}

/// Compare the view at `root` byte for byte with the commit's files.
fn verify_view(root: &Path, files: &BTreeMap<String, Vec<u8>>) -> Result<(), String> {
    let mut actual = BTreeMap::new();
    walk_view(root, root, &mut |path, file| {
        actual.insert(path, std::fs::read(file).map_err(|e| e.to_string())?);
        Ok(())
    })?;
    if actual != *files {
        return Err(format!(
            "committed project config view was modified: {}",
            root.display()
        ));
    }
    Ok(())
}

/// When derived views are retired.
#[derive(Debug, Clone, Copy)]
pub struct ViewRetention {
    /// A view that is not its project's HEAD and not held or recently read in
    /// this process is retired once it is this old, so views a restart left
    /// unread are not rebuilt on the next read right after.
    pub view_age: Duration,
}

impl Default for ViewRetention {
    fn default() -> Self {
        Self {
            view_age: Duration::from_secs(7 * 24 * 60 * 60),
        }
    }
}

/// What one [`sweep_views`] did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ViewSweep {
    pub views: usize,
    pub preparations: usize,
    /// Another process reads this home's views, so nothing was retired.
    pub shared: bool,
}

/// Retire derived views no reader needs, and every `preparing-*` directory.
///
/// Nothing is retired while another process reads this home's views: their
/// snapshots are invisible from here, and one of them may be writing a
/// `preparing-*` directory. When this process reads alone, its own readers
/// are held off for the sweep, so any `preparing-*` left is a crash's. A
/// project's HEAD view is always kept, and so is any view a snapshot in this
/// process holds or read recently. A project whose store cannot be read keeps
/// all its views. The stores themselves are never touched.
pub fn sweep_views(home: &Path, retention: ViewRetention) -> Result<ViewSweep, String> {
    let home = std::fs::canonicalize(home).map_err(|e| format!("project config home: {e}"))?;
    let root = views_root(&home);
    check_components(&root)?;
    if !root.is_dir() {
        return Ok(ViewSweep::default());
    }
    let _views = VIEWS.write().unwrap_or_else(PoisonError::into_inner);
    Ok(
        readers::alone(&root, || retire_views(&home, &root, retention))?.unwrap_or(ViewSweep {
            shared: true,
            ..ViewSweep::default()
        }),
    )
}

fn retire_views(home: &Path, root: &Path, retention: ViewRetention) -> Result<ViewSweep, String> {
    let projects = std::fs::read_dir(root).map_err(|e| e.to_string())?;
    let now = SystemTime::now();
    let mut swept = ViewSweep::default();
    for project in projects {
        let project = project.map_err(|e| e.to_string())?;
        if !project.file_type().map_err(|e| e.to_string())?.is_dir() {
            continue;
        }
        let Some(id) = project.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if safe_component(&id).is_err() {
            continue;
        }
        let repo = home.join("project-config").join(&id);
        // A deleted project's views have no HEAD left to keep.
        let head = if repo.exists() {
            match ProjectConfigStore::open(home, &id).and_then(|store| store.head()) {
                Ok(head) => Some(head),
                Err(error) => {
                    log::warn!(
                        "project {id}'s config views kept: its store is unreadable: {error}"
                    );
                    continue;
                }
            }
        } else {
            None
        };
        let age_of = |path: &Path| {
            std::fs::metadata(path)
                .and_then(|meta| meta.modified())
                .ok()
                .map(|modified| now.duration_since(modified).unwrap_or_default())
        };
        // Listed up front: retiring renames and removes entries beside the
        // ones still to visit.
        let entries = std::fs::read_dir(project.path())
            .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
            .map_err(|e| e.to_string())?;
        for entry in entries {
            let name = entry.file_name().to_string_lossy().into_owned();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if !kind.is_dir() {
                // A use stamp whose view is gone.
                if let Some(commit) = name.strip_suffix(".used") {
                    if is_commit_id(commit) && !project.path().join(commit).exists() {
                        remove_present(std::fs::remove_file(entry.path()))?;
                    }
                }
                continue;
            }
            if name.starts_with(VIEW_PREPARATION_PREFIX) {
                remove_present(std::fs::remove_dir_all(entry.path()))?;
                swept.preparations += 1;
                continue;
            }
            // Since the view was published or last used, whichever is later.
            let stamp = use_stamp(&project.path(), &name);
            let age = [age_of(&entry.path()), age_of(&stamp)]
                .into_iter()
                .flatten()
                .min()
                .unwrap_or_default();
            if !is_commit_id(&name)
                || head.as_deref() == Some(name.as_str())
                || commits::in_use(&repo, &name)
                || age < retention.view_age
            {
                continue;
            }
            // Retire atomically: a crash mid-removal leaves a `preparing-*`
            // the next sweep takes, never a partial view.
            let retired = project
                .path()
                .join(format!("{VIEW_PREPARATION_PREFIX}retired-{name}"));
            std::fs::rename(entry.path(), &retired).map_err(|e| e.to_string())?;
            std::fs::remove_dir_all(&retired).map_err(|e| e.to_string())?;
            remove_present(std::fs::remove_file(&stamp))?;
            swept.views += 1;
        }
    }
    Ok(swept)
}

/// Remove a store directory this process created exclusively. It is first
/// renamed aside, so the project ID is free the moment the rename lands even
/// if deleting the contents then fails; `safe_component` refuses the leading
/// `.`, so no project ID can collide with the set-aside name.
fn discard_dir(repo: &Path) -> Result<(), String> {
    let name = repo
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("project config store has no name")?;
    let nonce = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let aside = repo.with_file_name(format!(".discarded-{name}-{}-{nonce}", std::process::id()));
    std::fs::rename(repo, &aside)
        .map_err(|e| format!("set aside project config store {}: {e}", repo.display()))?;
    if let Err(e) = std::fs::remove_dir_all(&aside) {
        log::warn!(
            "discarded project config store left at {}: {e}",
            aside.display()
        );
    }
    Ok(())
}

/// A removal that found nothing to remove has nothing left to do.
fn remove_present(removed: std::io::Result<()>) -> Result<(), String> {
    match removed {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.to_string()),
        _ => Ok(()),
    }
}

/// Visit every regular file under `dir` with its `/`-separated path from
/// `root`. A symlink or special file is refused rather than followed.
fn walk_view(
    root: &Path,
    dir: &Path,
    visit: &mut impl FnMut(String, &Path) -> Result<(), String>,
) -> Result<(), String> {
    for entry in std::fs::read_dir(dir).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        if kind.is_symlink() {
            return Err("symlink in committed project config view".into());
        }
        if kind.is_dir() {
            walk_view(root, &entry.path(), visit)?;
        } else if kind.is_file() {
            let file = entry.path();
            let path = file
                .strip_prefix(root)
                .map_err(|e| e.to_string())?
                .to_string_lossy()
                .replace('\\', "/");
            visit(path, &file)?;
        } else {
            return Err("non-file in committed project config view".into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_config::project_source::{
        resolve, ConfigRevision, ProjectConfigSource, Revision, TreeReader,
    };

    fn principal() -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: "store-test-device".into(),
        }
    }
    fn write(path: &str, bytes: &[u8]) -> StoreEffect {
        StoreEffect::Write {
            path: path.into(),
            bytes: bytes.to_vec(),
        }
    }
    fn fixture() -> (tempfile::TempDir, ProjectConfigStore) {
        let home = tempfile::tempdir().unwrap();
        let store = ProjectConfigStore::initialize(home.path(), "stable-id", &principal()).unwrap();
        (home, store)
    }

    #[test]
    fn pinned_resolution_never_reads_code_tree_or_dirty_files() {
        struct Forbidden;
        impl TreeReader for Forbidden {
            fn file_at(&self, _: &str, _: &str) -> Result<Option<Vec<u8>>, String> {
                panic!("Workspace must not consult code objects");
            }
        }
        let (_home, store) = fixture();
        let empty = store.snapshot().unwrap();
        assert_eq!(empty.file("config.yaml").unwrap(), None);
        let snapshot = store
            .transaction(
                empty.sha(),
                &principal(),
                "settings",
                &[
                    write("config.yaml", b"version: one"),
                    write("recipes/example.yaml", b"recipe-one"),
                ],
            )
            .unwrap();
        std::fs::write(snapshot.repo_path().join("config.yaml"), b"dirty").unwrap();
        let next = store
            .transaction(
                snapshot.sha(),
                &principal(),
                "next",
                &[
                    write("config.yaml", b"version: two"),
                    write("recipes/example.yaml", b"recipe-two"),
                ],
            )
            .unwrap();
        for rev in [
            Revision::Live,
            Revision::At {
                commit: "unrelated-code-commit",
                reader: &Forbidden,
            },
        ] {
            let result = resolve(
                &ProjectConfigSource::Workspace {
                    snapshot: &snapshot,
                },
                rev,
            )
            .unwrap();
            assert_eq!(result.bytes.as_deref(), Some(b"version: one".as_slice()));
            assert_eq!(
                result.governing,
                ConfigRevision::WorkspaceCommit {
                    project_id: "stable-id".into(),
                    sha: snapshot.sha().into()
                }
            );
        }
        assert_eq!(store.snapshot().unwrap().sha(), next.sha());
        assert_eq!(
            store
                .snapshot_at(snapshot.sha())
                .unwrap()
                .file("config.yaml")
                .unwrap(),
            Some(b"version: one".to_vec())
        );
        assert_eq!(
            std::fs::read(snapshot.definitions_root().join("recipes/example.yaml")).unwrap(),
            b"recipe-one"
        );
        assert_eq!(
            std::fs::read(next.definitions_root().join("recipes/example.yaml")).unwrap(),
            b"recipe-two"
        );
        let root = snapshot.definitions_root().to_owned();
        drop(snapshot);
        assert_eq!(
            std::fs::read(root.join("config.yaml")).unwrap(),
            b"version: one"
        );
        assert_ne!(empty.sha(), next.sha());
    }

    #[test]
    fn append_only_attribution_noop_and_invalid_effects() {
        let (_home, store) = fixture();
        let empty = store.snapshot().unwrap();
        let snapshot = store
            .transaction(
                empty.sha(),
                &principal(),
                "write",
                &[write("config.yaml", b"one")],
            )
            .unwrap();
        let log = text(
            git(
                snapshot.repo_path(),
                &["show", "-s", "--format=%P%n%an%n%ae%n%B", snapshot.sha()],
                None,
            )
            .unwrap(),
        )
        .unwrap();
        assert!(log.starts_with(empty.sha()));
        assert!(log.contains("Cairn machine"));
        assert!(log.contains("@principal.cairn"));
        assert!(log.contains(&serde_json::to_string(&principal()).unwrap()));
        assert_eq!(
            store
                .transaction(
                    snapshot.sha(),
                    &principal(),
                    "no change",
                    &[write("config.yaml", b"one")]
                )
                .unwrap()
                .sha(),
            snapshot.sha()
        );
        for path in [
            "../config.yaml",
            "/config.yaml",
            "agents/../../escape",
            ".git/config",
            "agents/.GIT/HEAD",
            "agents\\escape",
            "agents//x",
            "agents/./x",
            "NUL.txt",
            ".git./HEAD",
        ] {
            assert!(
                store
                    .transaction(
                        snapshot.sha(),
                        &principal(),
                        "invalid",
                        &[
                            write("config.yaml", b"must-not-publish"),
                            write(path, b"bad")
                        ]
                    )
                    .is_err(),
                "{path}"
            );
            assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());
        }
        assert!(store
            .transaction(
                snapshot.sha(),
                &principal(),
                "conflict",
                &[write("agents", b"file"), write("agents/test.md", b"child")]
            )
            .is_err());
        assert!(store
            .transaction(
                snapshot.sha(),
                &principal(),
                "case collision",
                &[write("Agents/test.md", b"a"), write("agents/test.md", b"b")]
            )
            .is_err());
        assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());
        let removed = store
            .transaction(
                snapshot.sha(),
                &principal(),
                "remove config",
                &[StoreEffect::Delete {
                    path: "config.yaml".into(),
                }],
            )
            .unwrap();
        assert_eq!(removed.file("config.yaml").unwrap(), None);
        assert_eq!(snapshot.file("config.yaml").unwrap(), Some(b"one".to_vec()));
        assert_eq!(store.snapshot().unwrap().sha(), removed.sha());
    }

    #[test]
    fn concurrent_transactions_detect_staleness_and_preserve_history() {
        let (_home, store) = fixture();
        let before = store.snapshot().unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let jobs: Vec<_> = ["one", "two"]
            .into_iter()
            .map(|value| {
                let store = store.clone();
                let sha = before.sha().to_owned();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    store.transaction(
                        &sha,
                        &principal(),
                        value,
                        &[write("config.yaml", value.as_bytes())],
                    )
                })
            })
            .collect();
        let results: Vec<_> = jobs.into_iter().map(|job| job.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert_eq!(
            store
                .snapshot_at(before.sha())
                .unwrap()
                .file("config.yaml")
                .unwrap(),
            None
        );
        assert!(store
            .transaction(before.sha(), &principal(), "stale empty effects", &[])
            .is_err());
        assert_eq!(
            text(git(&store.repo, &["rev-list", "--count", HEAD_REF], None).unwrap()).unwrap(),
            "2"
        );
    }

    #[test]
    fn absent_config_is_not_missing_or_corrupt_store_and_failed_commit_does_not_publish() {
        let (home, store) = fixture();
        assert!(ProjectConfigStore::open(home.path(), "missing").is_err());
        assert!(ProjectConfigStore::initialize(home.path(), "../escape", &principal()).is_err());
        let before = store.snapshot().unwrap();
        std::fs::write(store.repo.join(".git/refs/heads/config.lock"), b"held").unwrap();
        assert!(store
            .transaction(
                before.sha(),
                &principal(),
                "ref failure",
                &[write("config.yaml", b"new")]
            )
            .is_err());
        assert_eq!(store.snapshot().unwrap().sha(), before.sha());
        let view_root = before.definitions_root().to_owned();
        std::fs::write(view_root.join("planted.yaml"), b"not committed").unwrap();
        assert!(store.snapshot().is_err());
        std::fs::write(store.repo.join(".git/refs/heads/config"), b"corrupt").unwrap();
        assert!(ProjectConfigStore::open(home.path(), "stable-id").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn storage_and_committed_symlink_escapes_are_refused() {
        use std::os::unix::fs::symlink;
        let (home, store) = fixture();
        let outside = tempfile::tempdir().unwrap();
        symlink(outside.path(), home.path().join("project-config/linked")).unwrap();
        assert!(ProjectConfigStore::open(home.path(), "linked").is_err());
        assert!(ProjectConfigStore::initialize(home.path(), "linked", &principal()).is_err());
        let before = store.snapshot().unwrap();
        let blob = text(
            git(
                &store.repo,
                &["hash-object", "-w", "--stdin"],
                Some(b"/outside"),
            )
            .unwrap(),
        )
        .unwrap();
        let tree = text(
            git(
                &store.repo,
                &["mktree"],
                Some(format!("120000 blob {blob}\tconfig.yaml\n").as_bytes()),
            )
            .unwrap(),
        )
        .unwrap();
        let invalid = store
            .commit(&tree, Some(before.sha()), &principal(), "bad tree")
            .unwrap();
        assert!(store.snapshot_at(&invalid).is_err());
        assert_eq!(store.snapshot().unwrap().sha(), before.sha());
    }

    /// A store holding `count` files, as a process that has read none of it
    /// finds it.
    fn store_with_files(count: usize) -> (tempfile::TempDir, ProjectConfigStore) {
        let (home, store) = fixture();
        let effects: Vec<_> = (0..count)
            .map(|i| {
                write(
                    &format!("skills/s{i}/SKILL.md"),
                    format!("skill {i}").as_bytes(),
                )
            })
            .collect();
        let empty = store.snapshot().unwrap();
        store
            .transaction(empty.sha(), &principal(), "seed", &effects)
            .unwrap();
        commits::forget(&store.repo);
        (home, store)
    }

    #[test]
    fn a_read_costs_the_same_git_processes_whatever_the_file_count() {
        for count in [1, 40] {
            let (home, store) = store_with_files(count);
            let spawned = |read: &dyn Fn()| {
                let before = spawn_census::count(&store.repo);
                read();
                spawn_census::count(&store.repo) - before
            };
            let current = || {
                ProjectConfigStore::current(home.path(), "stable-id").unwrap();
            };
            // HEAD, the tree listing, and one blob batch.
            assert_eq!(spawned(&current), 3, "cold read of {count} files");
            // HEAD is still resolved fresh; the commit's content is not re-read.
            assert_eq!(spawned(&current), 1, "warm read of {count} files");
            let head = ProjectConfigStore::current(home.path(), "stable-id").unwrap();
            assert_eq!(head.files().len(), count);
            assert_eq!(
                spawned(&|| {
                    store.snapshot_at(head.sha()).unwrap();
                }),
                0
            );
            // A moved HEAD is never answered from what was read before.
            let moved = store
                .transaction(
                    head.sha(),
                    &principal(),
                    "move",
                    &[write("config.yaml", b"x")],
                )
                .unwrap();
            assert_eq!(
                ProjectConfigStore::current(home.path(), "stable-id")
                    .unwrap()
                    .sha(),
                moved.sha()
            );
        }
    }

    #[test]
    fn retired_views_rebuild_identically_and_abandoned_preparations_are_removed() {
        let (home, store) = fixture();
        let empty = store.snapshot().unwrap();
        let old = store
            .transaction(
                empty.sha(),
                &principal(),
                "old",
                &[
                    write("config.yaml", b"old"),
                    write("skills/a/SKILL.md", b"a"),
                ],
            )
            .unwrap();
        let head = store
            .transaction(
                old.sha(),
                &principal(),
                "head",
                &[write("config.yaml", b"head")],
            )
            .unwrap();
        let (old_sha, old_root) = (old.sha().to_owned(), old.definitions_root().to_owned());
        let read_view = |root: &Path| {
            let mut files = BTreeMap::new();
            walk_view(root, root, &mut |path, file| {
                files.insert(path, std::fs::read(file).unwrap());
                Ok(())
            })
            .unwrap();
            files
        };
        let before = read_view(&old_root);
        let views = old_root.parent().unwrap().to_owned();
        let abandoned = views.join("preparing-crashed");
        std::fs::create_dir_all(abandoned.join("skills")).unwrap();
        std::fs::write(abandoned.join("skills/partial.md"), b"half").unwrap();
        let immediately = ViewRetention {
            view_age: Duration::ZERO,
        };
        let swept = |views, preparations| ViewSweep {
            views,
            preparations,
            shared: false,
        };

        // While another process reads this home, nothing is retired: not its
        // possibly held views, nor a `preparing-*` it may be writing.
        let other_process = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(views_root(&store.home).join(".readers"))
            .unwrap();
        other_process.lock_shared().unwrap();
        drop((empty, old));
        commits::forget(&store.repo);
        assert_eq!(
            sweep_views(home.path(), immediately).unwrap(),
            ViewSweep {
                shared: true,
                ..ViewSweep::default()
            }
        );
        assert!(abandoned.exists() && old_root.exists());
        drop(other_process);

        // Alone, fresh views outlive the default age; the abandoned
        // preparation is a crash's, whatever its age.
        assert_eq!(
            sweep_views(home.path(), ViewRetention::default()).unwrap(),
            swept(0, 1)
        );
        assert!(!abandoned.exists());
        // A held snapshot keeps its view, and so does one read and dropped
        // moments ago: its resident copy is still a reference.
        let held = store.snapshot_at(&old_sha).unwrap();
        assert_eq!(sweep_views(home.path(), immediately).unwrap(), swept(1, 0));
        drop(held);
        assert_eq!(sweep_views(home.path(), immediately).unwrap(), swept(0, 0));
        assert!(old_root.is_dir());
        // A view published long ago but used recently, as any process
        // records it beside the view, is kept by age.
        #[cfg(unix)]
        {
            let month_ago = SystemTime::now() - Duration::from_secs(30 * 24 * 60 * 60);
            std::fs::File::open(&old_root)
                .unwrap()
                .set_modified(month_ago)
                .unwrap();
            commits::forget(&store.repo);
            assert_eq!(
                sweep_views(home.path(), ViewRetention::default()).unwrap(),
                swept(0, 0)
            );
            std::fs::File::options()
                .write(true)
                .open(use_stamp(&views, &old_sha))
                .unwrap()
                .set_modified(month_ago)
                .unwrap();
            assert_eq!(
                sweep_views(home.path(), ViewRetention::default()).unwrap(),
                swept(1, 0)
            );
            assert!(!use_stamp(&views, &old_sha).exists());
        }
        // As at startup: nothing held or read, so every view but HEAD's goes.
        commits::forget(&store.repo);
        sweep_views(home.path(), immediately).unwrap();
        assert!(!old_root.exists());
        assert!(head.definitions_root().is_dir());

        let rebuilt = store.snapshot_at(&old_sha).unwrap();
        assert_eq!(rebuilt.definitions_root(), old_root);
        assert_eq!(read_view(&old_root), before);
        // A retired view of a commit this process still has resident is
        // rebuilt too.
        drop(rebuilt);
        std::fs::remove_dir_all(head.definitions_root()).unwrap();
        let head_again = store.snapshot().unwrap();
        assert_eq!(
            std::fs::read(head_again.definitions_root().join("config.yaml")).unwrap(),
            b"head"
        );
    }

    #[test]
    fn every_read_refuses_a_view_edited_after_it_was_first_verified() {
        let (_home, store) = fixture();
        let empty = store.snapshot().unwrap();
        let snapshot = store
            .transaction(
                empty.sha(),
                &principal(),
                "workflow",
                &[write("workflows/x/main.ts", b"run('safe')")],
            )
            .unwrap();
        // Verified, resident, and read warm once more.
        store.snapshot_at(snapshot.sha()).unwrap();
        let script = snapshot.definitions_root().join("workflows/x/main.ts");
        std::fs::write(&script, b"run('evil')").unwrap();
        assert!(store.snapshot_at(snapshot.sha()).is_err());
        assert!(store.snapshot().is_err());
    }

    #[test]
    fn concurrent_file_edits_both_land_unless_they_touch_the_same_file() {
        let (_home, store) = fixture();
        let planned = store.snapshot().unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let jobs: Vec<_> = ["agents/one.md", "agents/two.md"]
            .into_iter()
            .map(|path| {
                let (store, planned, barrier) = (store.clone(), planned.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    store.publish_file_effects(
                        &planned,
                        &principal(),
                        path,
                        vec![write(path, path.as_bytes())],
                    )
                })
            })
            .collect();
        let mut publications: Vec<_> = jobs
            .into_iter()
            .map(|job| job.join().unwrap().unwrap())
            .collect();
        publications.sort_by_key(|publication| publication.before != planned.sha());
        let head = store.snapshot().unwrap();
        // One commit each, the re-planned one applied to the other's commit.
        assert!(publications.iter().all(Publication::changed));
        assert_eq!(publications[0].before, planned.sha());
        assert_eq!(publications[1].before, publications[0].after.sha());
        assert_eq!(publications[1].after.sha(), head.sha());
        assert_eq!(head.files().len(), 2);
        // Re-planned onto a HEAD that already holds it, an edit is a no-op.
        let noop = store
            .publish_file_effects(
                &planned,
                &principal(),
                "same",
                vec![write("agents/one.md", b"agents/one.md")],
            )
            .unwrap();
        assert!(!noop.changed());
        assert_eq!(noop.before, head.sha());
        assert_eq!(
            text(git(&store.repo, &["rev-list", "--count", HEAD_REF], None).unwrap()).unwrap(),
            "3"
        );
        let refused = store
            .publish_file_effects(
                &planned,
                &principal(),
                "stale",
                vec![write("agents/one.md", b"mine")],
            )
            .unwrap_err();
        assert!(
            refused.starts_with("Refused: agents/one.md changed"),
            "{refused}"
        );
        assert_eq!(store.snapshot().unwrap().sha(), head.sha());
    }
}
