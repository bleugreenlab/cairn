use cairn_common::git_command::GitCommand;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, SystemTime};

use cairn_common::identity::{PrincipalPosition, PrincipalRef};
use cairn_config::project_source::WorkspaceSnapshotAccess;

const HEAD_REF: &str = "refs/heads/config";

const VIEW_PREPARATION_PREFIX: &str = "preparing-";

pub const PUBLICATION_ATTEMPTS: u32 = 3;

type Files = Arc<BTreeMap<String, Vec<u8>>>;

// WHY: Sweep must not retire a view between validation and registration of its snapshot.
static VIEWS: RwLock<()> = RwLock::new(());

mod commits {
    use std::collections::BTreeMap;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
    use std::time::{Duration, Instant};

    use super::Files;

    const RESIDENT: usize = 32;

    struct Slot {
        resident: Option<Files>,
        live: Weak<BTreeMap<String, Vec<u8>>>,
        used: u64,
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

    pub(super) fn in_use(repo: &Path, sha: &str) -> bool {
        lock()
            .slots
            .get(&key(repo, sha))
            .is_some_and(|slot| slot.live.strong_count() > 0)
    }

    #[cfg(test)]
    pub(crate) fn forget(repo: &Path) {
        lock().slots.retain(|(slot_repo, _), _| slot_repo != repo);
    }
}

mod readers {
    use std::collections::BTreeMap;
    use std::fs::{File, OpenOptions, TryLockError};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Mutex, MutexGuard, PoisonError};

    static HELD: Mutex<BTreeMap<PathBuf, File>> = Mutex::new(BTreeMap::new());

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

    // WHY: Temporarily release this process's shared lock to probe for other readers, then reacquire it even on unwind.
    pub(super) fn alone<T>(
        views: &Path,
        retire: impl FnOnce() -> Result<T, String>,
    ) -> Result<Option<T>, String> {
        let mut held = held();
        let own = match held.remove(views) {
            Some(own) => Some(own),
            None => Some(open(views)?),
        };
        let rejoin = Rejoin {
            held: &mut held,
            views,
            own,
        };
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

pub struct CreatedStore {
    store: ProjectConfigStore,
    creator: PrincipalRef,
}

impl CreatedStore {
    pub fn store(&self) -> &ProjectConfigStore {
        &self.store
    }

    pub fn keep(self) -> ProjectConfigStore {
        self.store
    }

    // WHY: Only creation holding the project row exclusively may discard the store.
    pub fn discard(self) -> Result<(), String> {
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

#[derive(Debug, Clone)]
pub struct WorkspaceSnapshot {
    project_id: String,
    sha: String,
    repo: PathBuf,
    root: PathBuf,
    files: Files,
}

#[derive(Debug, Clone)]
pub struct Publication {
    pub before: String,
    pub after: WorkspaceSnapshot,
}

impl Publication {
    pub fn changed(&self) -> bool {
        self.before != self.after.sha()
    }
}

#[derive(Debug)]
pub enum TransactionError {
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

#[cfg(any(test, feature = "test-utils"))]
pub mod spawn_census {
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

    pub fn count(repo: &Path) -> usize {
        COUNTS
            .lock()
            .unwrap()
            .get(repo)
            .copied()
            .unwrap_or_default()
    }
}

fn command(repo: &Path) -> GitCommand {
    #[cfg(any(test, feature = "test-utils"))]
    spawn_census::record(repo);
    let mut cmd = cairn_common::git_command::git();
    // WHY: Check replay depends on retaining historical objects, even when user Git configuration enables maintenance.
    cmd.args([
        "-c",
        "core.hooksPath=/dev/null",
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

fn output(mut cmd: GitCommand, input: Option<&[u8]>) -> Result<Vec<u8>, String> {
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
    // WHY: Drain stdout while feeding stdin: cat-file answers as it reads and both pipes can fill.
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

    pub fn open(home: &Path, project_id: &str) -> Result<Self, String> {
        let store = Self::locate(home, project_id)?;
        store.head()?;
        Ok(store)
    }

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

    pub fn current(home: &Path, project_id: &str) -> Result<WorkspaceSnapshot, String> {
        Self::locate(home, project_id)?.snapshot()
    }

    pub fn initialize(
        home: &Path,
        project_id: &str,
        principal: &PrincipalRef,
    ) -> Result<Self, String> {
        Self::create(home, project_id, principal).map(CreatedStore::keep)
    }

    pub fn create(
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
        // WHY: An existing directory may hold cited history; only the exclusive creator may clean up a failed initialization.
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

    pub fn snapshot_at(&self, sha: &str) -> Result<WorkspaceSnapshot, String> {
        if !is_commit_id(sha) {
            return Err("expected a full project config commit ID".into());
        }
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
            // WHY: A same-size edit can preserve metadata; only comparing bytes verifies a published view.
            verify_view(&root, &files)?;
        } else {
            materialize(&views, &root, &files)?;
        }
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

pub fn concurrent_change_refusal(paths: &[&str], head: &WorkspaceSnapshot) -> String {
    format!(
        "Refused: {} changed in the project's Workspace configuration (now at {}) after this \
         edit was planned from an earlier commit; nothing was published. Re-read it and make \
         the edit again.",
        paths.join(", "),
        &head.sha()[..12]
    )
}

const USE_STAMP_INTERVAL: Duration = Duration::from_secs(60 * 60);

fn use_stamp(views: &Path, commit: &str) -> PathBuf {
    views.join(format!("{commit}.used"))
}

fn is_commit_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.bytes().all(|b| b.is_ascii_hexdigit())
}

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
        Err(_) if root.is_dir() => {
            verify_view(root, files).map_err(|_| "conflicting committed project config view".into())
        }
        Err(e) => Err(e.to_string()),
    }
}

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

#[derive(Debug, Clone, Copy)]
pub struct ViewRetention {
    pub view_age: Duration,
}

impl Default for ViewRetention {
    fn default() -> Self {
        Self {
            view_age: Duration::from_secs(7 * 24 * 60 * 60),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ViewSweep {
    pub views: usize,
    pub preparations: usize,
    pub shared: bool,
}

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
        let entries = std::fs::read_dir(project.path())
            .and_then(|entries| entries.collect::<Result<Vec<_>, _>>())
            .map_err(|e| e.to_string())?;
        for entry in entries {
            let name = entry.file_name().to_string_lossy().into_owned();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if !kind.is_dir() {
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
            // WHY: Rename before deletion so a crash leaves sweepable staging, not a partially published view.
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

fn remove_present(removed: std::io::Result<()>) -> Result<(), String> {
    match removed {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.to_string()),
        _ => Ok(()),
    }
}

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
            assert_eq!(spawned(&current), 3, "cold read of {count} files");
            assert_eq!(spawned(&current), 1, "warm read of {count} files");
            let head = ProjectConfigStore::current(home.path(), "stable-id").unwrap();
            assert_eq!(head.files().len(), count);
            assert_eq!(
                spawned(&|| {
                    store.snapshot_at(head.sha()).unwrap();
                }),
                0
            );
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

        assert_eq!(
            sweep_views(home.path(), ViewRetention::default()).unwrap(),
            swept(0, 1)
        );
        assert!(!abandoned.exists());
        let held = store.snapshot_at(&old_sha).unwrap();
        assert_eq!(sweep_views(home.path(), immediately).unwrap(), swept(1, 0));
        drop(held);
        assert_eq!(sweep_views(home.path(), immediately).unwrap(), swept(0, 0));
        assert!(old_root.is_dir());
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
        commits::forget(&store.repo);
        sweep_views(home.path(), immediately).unwrap();
        assert!(!old_root.exists());
        assert!(head.definitions_root().is_dir());

        let rebuilt = store.snapshot_at(&old_sha).unwrap();
        assert_eq!(rebuilt.definitions_root(), old_root);
        assert_eq!(read_view(&old_root), before);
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
        assert!(publications.iter().all(Publication::changed));
        assert_eq!(publications[0].before, planned.sha());
        assert_eq!(publications[1].before, publications[0].after.sha());
        assert_eq!(publications[1].after.sha(), head.sha());
        assert_eq!(head.files().len(), 2);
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
