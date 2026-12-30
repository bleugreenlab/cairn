use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::PublicationIdentity;

const JJ_DEFAULT_USER_NAME: &str = crate::MANAGED_IDENTITY_NAME;
const JJ_DEFAULT_USER_EMAIL: &str = crate::MANAGED_IDENTITY_EMAIL;
pub const BACKGROUND_RECONCILE_BUDGET: Duration = Duration::from_secs(10);
// WHY: measured: an `op restore` plus export takes 0.5 to 2 s each on a stalled disk; what still
// does not fit is fenced, not abandoned.
pub const RECONCILE_CLEANUP_BUDGET: Duration = Duration::from_secs(20);

pub const JJ_FORWARD_SUBPROCESS_MINIMUM: Duration = Duration::from_millis(100);

#[cfg(test)]
thread_local! {
    pub(crate) static COMMANDS_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Default)]
struct OperationPhase {
    context: String,
    duration: Duration,
    cleanup: bool,
    spawned: bool,
    outcome: String,
}

pub(crate) const JJ_DEFAULT_TIMEOUT: Duration = Duration::from_secs(300);

pub const READ_ONLY_REMOTE: &str = cairn_common::upstream_base::UPSTREAM_REMOTE;

// WHY: an empty matcher is a jj config syntax error that fails every command, so this names only
// the empty bookmark name, which no ref can carry.
pub(crate) const UPSTREAM_NEVER_AUTO_TRACKS: &str =
    "remotes.upstream.auto-track-bookmarks='exact:\"\"'";
pub(crate) use cairn_platform::process::{
    bounded_command_output, NETWORK_TIMEOUT as JJ_NETWORK_TIMEOUT,
};

#[derive(Clone)]
pub struct JjEnv {
    pub(super) operation_deadline: Option<Instant>,
    unbounded_compute: bool,
    cleanup_deadline: Arc<OnceLock<Instant>>,
    is_cleanup: bool,
    operation_phases: Option<Arc<Mutex<Vec<OperationPhase>>>>,
    ledger: Arc<Mutex<super::recovery::OperationLedger>>,
    preserved_import_bookmarks: std::collections::BTreeSet<String>,
    bin: String,
    config_path: PathBuf,
    pub(super) checkout_repair_policy: crate::checkout::CheckoutRepairPolicy,
    pinned_operation: Option<Arc<str>>,
}

#[cfg(test)]
fn jj_subprocess_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

impl JjEnv {
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn with_injected_operation_budget(&self) -> Self {
        let mut scoped = self.clone();
        scoped.operation_deadline = None;
        scoped.unbounded_compute = false;
        scoped
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn with_unbounded_compute(&self) -> Self {
        let mut scoped = self.clone();
        scoped.operation_deadline = None;
        scoped.unbounded_compute = true;
        scoped.cleanup_deadline = Default::default();
        scoped.is_cleanup = false;
        scoped
    }

    pub fn preserving_import_bookmarks(&self, names: Vec<String>) -> Self {
        let mut scoped = self.clone();
        scoped.preserved_import_bookmarks.extend(names);
        scoped
    }

    pub fn with_operation_budget(&self, budget: Duration) -> Self {
        let mut scoped = self.clone();
        scoped.operation_deadline = Some(Instant::now() + budget);
        scoped.unbounded_compute = false;
        scoped.cleanup_deadline = Default::default();
        scoped.is_cleanup = false;
        scoped.operation_phases = Some(Default::default());
        scoped.ledger = Default::default();
        scoped
    }

    // WHY: a mutating command at a fixed operation forks the operation log, so a pinned environment
    // is for reads only.
    pub fn at_operation(&self, operation: &str) -> Self {
        let mut pinned = self.clone();
        pinned.pinned_operation = Some(Arc::from(operation));
        pinned
    }

    pub fn pinned_operation(&self) -> Option<&str> {
        self.pinned_operation.as_deref()
    }

    pub fn pin_settled_read(&self, store: &Path) -> Result<Self, String> {
        match crate::settled_operation(store)? {
            crate::SettledOperation::Single(operation) => Ok(self.at_operation(&operation)),
            crate::SettledOperation::Split(heads) => Err(format!(
                "the store has {} concurrent operation heads; a read does not reconcile them, so \
                 its answer is unknown until a writer settles the store",
                heads.len()
            )),
        }
    }

    pub fn pin_immutable_read(&self, store: &Path, commits: &[&str]) -> Result<Self, String> {
        crate::operation_indexing(store, commits).map(|operation| self.at_operation(&operation))
    }

    pub fn merge_deadline(&self) -> super::MergeDeadline {
        self.operation_deadline
            .map_or(super::MergeDeadline::NONE, super::MergeDeadline::at)
    }

    pub fn is_budgeted(&self) -> bool {
        self.operation_deadline.is_some()
    }

    pub(super) fn ledger(&self) -> std::sync::MutexGuard<'_, super::recovery::OperationLedger> {
        self.ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn take_recoveries(&self) -> Vec<super::recovery::RecoveryCoordinates> {
        self.ledger().take_recoveries()
    }

    #[cfg(test)]
    pub(crate) fn expire_cleanup_for_test(&self) {
        let _ = self.cleanup_deadline.set(Instant::now());
    }

    #[cfg(test)]
    pub(crate) fn inject_survivor_for_test(
        &self,
        survivor: cairn_platform::process::SurvivingProcess,
    ) {
        self.ledger().survivors.push(survivor);
    }

    pub fn writer_may_survive(&self) -> bool {
        !self.ledger().survivors.is_empty()
    }

    pub fn next_transaction_after_restored_conflict(&self) -> Result<Self, String> {
        if self.is_cleanup {
            return Err(
                "cannot start a successor transaction from a cleanup environment".to_string(),
            );
        }
        let deadline = self
            .operation_deadline
            .ok_or_else(|| "a successor transaction requires an operation budget".to_string())?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining < JJ_FORWARD_SUBPROCESS_MINIMUM {
            return Err(format!(
                "next transaction timed out: operation budget exhausted before spawning; remaining {:.3}ms, minimum {:.3}ms",
                remaining.as_secs_f64() * 1000.0,
                JJ_FORWARD_SUBPROCESS_MINIMUM.as_secs_f64() * 1000.0,
            ));
        }
        if self.cleanup_deadline.get().is_none() {
            return Err("a successor transaction requires a prior conflict rollback".to_string());
        }
        {
            let ledger = self.ledger();
            if !ledger.survivors.is_empty() || !ledger.recoveries.is_empty() {
                return Err(
                    "a successor transaction requires a verified rollback; this one left a \
                     recovery fence or a writer not proven gone"
                        .to_string(),
                );
            }
        }
        let mut successor = self.clone();
        successor.cleanup_deadline = Default::default();
        Ok(successor)
    }

    pub fn operation_phase_summary(&self) -> String {
        let Some(phases) = &self.operation_phases else {
            return "no subprocess phases recorded".to_string();
        };
        let phases = phases
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if phases.is_empty() {
            return "no subprocess phases recorded".to_string();
        }
        phases
            .iter()
            .map(|phase| {
                format!(
                    "{} [{}; {}] {:.3}ms: {}",
                    phase.context,
                    if phase.cleanup { "cleanup" } else { "forward" },
                    if phase.spawned {
                        "spawn attempted"
                    } else {
                        "not spawned"
                    },
                    phase.duration.as_secs_f64() * 1000.0,
                    phase.outcome,
                )
            })
            .collect::<Vec<_>>()
            .join("; ")
    }

    pub(super) fn check_operation_budget(&self, ctx: &str) -> Result<(), String> {
        if let Some(deadline) = self.operation_deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            // WHY: classification must agree with subprocess admission, or a rewrite stays
            // committed merely because the absolute deadline has not passed.
            if !self.is_cleanup && remaining < JJ_FORWARD_SUBPROCESS_MINIMUM {
                return Err(format!(
                    "{ctx} timed out: operation budget exhausted; remaining {:.3}ms, minimum {:.3}ms",
                    remaining.as_secs_f64() * 1000.0,
                    JJ_FORWARD_SUBPROCESS_MINIMUM.as_secs_f64() * 1000.0,
                ));
            }
            if remaining.is_zero() {
                return Err(format!("{ctx} timed out: operation budget exhausted"));
            }
        }
        Ok(())
    }

    pub fn cleanup_env(&self) -> Self {
        let mut cleanup = self.clone();
        if self.operation_deadline.is_some() {
            cleanup.is_cleanup = true;
            cleanup.operation_deadline = Some(
                *self
                    .cleanup_deadline
                    .get_or_init(|| Instant::now() + RECONCILE_CLEANUP_BUDGET),
            );
        }
        cleanup
    }

    pub(super) fn command_output<C: cairn_common::git_command::ReadyCommand>(
        &self,
        command: &mut C,
        timeout: Duration,
        ctx: &str,
    ) -> Result<std::process::Output, String> {
        let started = Instant::now();
        let mut spawned = false;
        let result = (|| {
            let timeout = match self.operation_deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if !self.is_cleanup && remaining < JJ_FORWARD_SUBPROCESS_MINIMUM {
                        return Err(format!(
                            "{ctx} timed out: operation budget exhausted before spawning; insufficient remainder: remaining {:.3}ms, minimum {:.3}ms",
                            remaining.as_secs_f64() * 1000.0,
                            JJ_FORWARD_SUBPROCESS_MINIMUM.as_secs_f64() * 1000.0,
                        ));
                    }
                    if remaining.is_zero() {
                        return Err(format!(
                            "{ctx} timed out: operation budget exhausted before spawning"
                        ));
                    }
                    timeout.min(remaining)
                }
                None => timeout,
            };
            if !self.is_cleanup && self.cleanup_deadline.get().is_some() {
                return Err(format!(
                    "{ctx} timed out: operation budget exhausted; cleanup has started before spawning"
                ));
            }
            self.check_operation_budget(ctx)
                .map_err(|error| format!("{error} before spawning"))?;
            if let Some(survivor) = self.ledger().survivors.first() {
                return Err(format!(
                    "{ctx} refused before spawning: a timed-out jj writer (pid {}) was not \
                     proven gone, so nothing else may write this store until it is",
                    survivor.pid
                ));
            }
            spawned = true;
            self.ledger().spawns += 1;
            let output = if self.unbounded_compute {
                command
                    .ready()
                    .and_then(|command| command.output())
                    .map_err(|error| format!("{ctx}: {error}"))?
            } else if self.is_budgeted() {
                // WHY: the reap spends the cleanup allowance started at the kill: proving the
                // writer gone is the first step of the undo, not an unbounded extra phase.
                let cleanup_deadline = Arc::clone(&self.cleanup_deadline);
                let reap_by =
                    || *cleanup_deadline.get_or_init(|| Instant::now() + RECONCILE_CLEANUP_BUDGET);
                match cairn_platform::process::bounded_command_output_reaped(
                    command, timeout, ctx, &reap_by,
                ) {
                    Ok(output) => output,
                    Err(cairn_platform::process::BoundedCommandError::Failed(error)) => {
                        return Err(error)
                    }
                    Err(cairn_platform::process::BoundedCommandError::TerminationUnproven {
                        message,
                        survivor,
                    }) => {
                        log::error!("{message}");
                        self.ledger().survivors.push(survivor);
                        return Err(message);
                    }
                }
            } else {
                bounded_command_output(command, timeout, ctx)?
            };
            self.check_operation_budget(ctx)?;
            Ok(output)
        })();
        if let Some(phases) = &self.operation_phases {
            phases
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(OperationPhase {
                    context: ctx.to_string(),
                    duration: started.elapsed(),
                    cleanup: self.is_cleanup,
                    spawned,
                    outcome: match &result {
                        Ok(output) => format!("exit {}", output.status),
                        Err(error) => error.clone(),
                    },
                });
        }
        result
    }

    pub fn with_checkout_repair_policy(
        mut self,
        policy: crate::checkout::CheckoutRepairPolicy,
    ) -> Self {
        self.checkout_repair_policy = policy;
        self
    }

    pub fn with_binary(bin: impl Into<String>, config_dir: &Path) -> Self {
        Self {
            bin: bin.into(),
            config_path: config_dir.join("jj").join("config.toml"),
            operation_deadline: None,
            unbounded_compute: false,
            cleanup_deadline: Default::default(),
            is_cleanup: false,
            operation_phases: None,
            ledger: Default::default(),
            preserved_import_bookmarks: Default::default(),
            checkout_repair_policy: Default::default(),
            pinned_operation: None,
        }
    }

    pub fn resolve(bundled_bin: &str, config_dir: &Path) -> Self {
        let bin = std::env::var("CAIRN_JJ_BIN")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| Self::resolve_bundled_or_path(bundled_bin));
        Self {
            bin,
            config_path: config_dir.join("jj").join("config.toml"),
            operation_deadline: None,
            unbounded_compute: false,
            cleanup_deadline: Default::default(),
            is_cleanup: false,
            operation_phases: None,
            ledger: Default::default(),
            preserved_import_bookmarks: Default::default(),
            checkout_repair_policy: Default::default(),
            pinned_operation: None,
        }
    }

    fn resolve_bundled_or_path(bundled_bin: &str) -> String {
        let bundled_bin = bundled_bin.trim();
        if bundled_bin.is_empty() {
            return "jj".to_string();
        }

        type BinaryKey = (String, u64, std::time::SystemTime);
        static VERIFIED_BINARIES: OnceLock<Mutex<HashMap<BinaryKey, String>>> = OnceLock::new();
        let verified = VERIFIED_BINARIES.get_or_init(Default::default);
        let key = std::fs::metadata(bundled_bin).ok().and_then(|metadata| {
            metadata
                .modified()
                .ok()
                .map(|mtime| (bundled_bin.to_string(), metadata.len(), mtime))
        });
        if let Some(bin) = key
            .as_ref()
            .and_then(|key| verified.lock().unwrap().get(key).cloned())
        {
            return bin;
        }

        match bounded_command_output(
            cairn_platform::env::command(bundled_bin).arg("--version"),
            JJ_DEFAULT_TIMEOUT,
            "bundled jj --version",
        ) {
            Ok(output) if output.status.success() => {
                let bin = bundled_bin.to_string();
                if let Some(key) = key {
                    verified.lock().unwrap().insert(key, bin.clone());
                }
                bin
            }
            Ok(output) => {
                log::warn!(
                    "Bundled jj at `{bundled_bin}` failed --version with status {}; falling back to PATH jj",
                    output.status
                );
                "jj".to_string()
            }
            Err(error) => {
                log::warn!(
                    "Bundled jj at `{bundled_bin}` could not be spawned ({error}); falling back to PATH jj"
                );
                "jj".to_string()
            }
        }
    }

    fn ensure_config(&self) {
        if self.config_path.exists() {
            return;
        }
        if let Some(parent) = self.config_path.parent() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                log::warn!("Failed to create jj config dir {:?}: {e}", parent);
                return;
            }
        }
        let body = format!(
            "ui.paginate = \"never\"\n[user]\nname = \"{JJ_DEFAULT_USER_NAME}\"\nemail = \"{JJ_DEFAULT_USER_EMAIL}\"\n"
        );
        if let Err(e) = std::fs::write(&self.config_path, body) {
            log::warn!("Failed to write jj config {:?}: {e}", self.config_path);
        }
    }

    fn check_settings(&self, cwd: &Path, args: &[&str], ctx: &str) -> Result<(), String> {
        if !cairn_common::git_command::is_dedicated_host() {
            return Ok(());
        }
        self.ensure_config();
        super::settings::check(cwd, args, &self.config_path)
            .inspect_err(|reason| log::warn!("{ctx}: {reason}"))
            .map_err(|reason| format!("{ctx}: {reason}"))
    }

    fn cmd(&self, cwd: &Path) -> Command {
        #[cfg(test)]
        COMMANDS_BUILT.with(|built| built.set(built.get() + 1));
        self.ensure_config();
        let mut c = cairn_platform::env::command(&self.bin);
        c.current_dir(cwd)
            .env("JJ_CONFIG", &self.config_path)
            .env("EDITOR", "true")
            .env("JJ_EDITOR", "true")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "true");
        if let Some(operation) = self.pinned_operation.as_deref() {
            c.args(["--at-op", operation]);
        }
        c
    }

    pub fn shell_env(&self) -> Vec<(String, String)> {
        self.ensure_config();
        vec![
            (
                "JJ_CONFIG".into(),
                self.config_path.to_string_lossy().into_owned(),
            ),
            ("EDITOR".into(), "true".into()),
            ("JJ_EDITOR".into(), "true".into()),
            ("GIT_TERMINAL_PROMPT".into(), "0".into()),
            ("GIT_ASKPASS".into(), "true".into()),
        ]
    }

    pub fn binary_path(&self) -> &str {
        &self.bin
    }

    pub(crate) fn author_args(author: Option<&PublicationIdentity>) -> Vec<String> {
        match author {
            Some(a) => vec![
                "--config".into(),
                format!("user.name={}", a.name),
                "--config".into(),
                format!("user.email={}", a.email),
            ],
            None => Vec::new(),
        }
    }

    pub(crate) fn run_bytes(
        &self,
        cwd: &Path,
        args: &[&str],
        ctx: &str,
    ) -> Result<Vec<u8>, String> {
        self.run_bytes_with_timeout(cwd, args, ctx, JJ_DEFAULT_TIMEOUT)
    }

    fn run_bytes_with_timeout(
        &self,
        cwd: &Path,
        args: &[&str],
        ctx: &str,
        timeout: Duration,
    ) -> Result<Vec<u8>, String> {
        #[cfg(test)]
        let _guard = jj_subprocess_lock()
            .lock()
            .expect("jj subprocess test lock poisoned");

        self.check_settings(cwd, args, ctx)?;
        let out = self.command_output(self.cmd(cwd).args(args), timeout, ctx)?;
        if !out.status.success() {
            return Err(format!(
                "{ctx} failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        Ok(out.stdout)
    }

    pub fn run(&self, cwd: &Path, args: &[&str], ctx: &str) -> Result<String, String> {
        let out = self.run_bytes(cwd, args, ctx)?;
        Ok(String::from_utf8_lossy(&out).trim().to_string())
    }

    // WHY: `jj git export` reports a refused ref only on stderr and exits 0.
    pub(crate) fn run_capturing_stderr(
        &self,
        cwd: &Path,
        args: &[&str],
        ctx: &str,
    ) -> Result<(String, String), String> {
        #[cfg(test)]
        let _guard = jj_subprocess_lock()
            .lock()
            .expect("jj subprocess test lock poisoned");

        self.check_settings(cwd, args, ctx)?;
        let out = self.command_output(self.cmd(cwd).args(args), JJ_DEFAULT_TIMEOUT, ctx)?;
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_string();
        if !out.status.success() {
            return Err(format!("{ctx} failed: {stderr}"));
        }
        Ok((
            String::from_utf8_lossy(&out.stdout).trim().to_string(),
            stderr,
        ))
    }

    pub(crate) fn run_with_timeout(
        &self,
        cwd: &Path,
        args: &[&str],
        ctx: &str,
        timeout: Duration,
    ) -> Result<String, String> {
        let out = self.run_bytes_with_timeout(cwd, args, ctx, timeout)?;
        Ok(String::from_utf8_lossy(&out).trim().to_string())
    }
}

pub fn is_jj_dir(dir: &Path) -> bool {
    dir.join(".jj").is_dir()
}

pub fn file_show(jj: &JjEnv, cwd: &Path, rev: &str, path: &str) -> Result<Vec<u8>, String> {
    jj.run_bytes(
        cwd,
        &["file", "show", "-r", rev, "--ignore-working-copy", path],
        "jj file show",
    )
}

pub fn file_list(jj: &JjEnv, cwd: &Path, rev: &str, path: &str) -> Result<Vec<String>, String> {
    let mut args = vec!["file", "list", "-r", rev, "--ignore-working-copy"];
    if !path.is_empty() {
        args.push(path);
    }
    Ok(jj
        .run(cwd, &args, "jj file list")?
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

pub fn project_store_dir(config_dir: &Path, repo_path: &Path) -> PathBuf {
    use std::hash::{Hash, Hasher};
    let base = repo_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("project");
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    repo_path.to_string_lossy().hash(&mut hasher);
    config_dir
        .join("jj-stores")
        .join(format!("{base}-{:016x}", hasher.finish()))
}

pub fn workspace_store_loads(store: &Path) -> bool {
    crate::load_workspace(store).is_ok()
}

pub async fn bootstrap_workspace_store(
    jj: &JjEnv,
    store: &Path,
    backing: &Path,
    default_branch: &str,
    durable_heads: &[(String, Option<String>)],
) -> Result<(), String> {
    let existing = path_present(store)?;
    let backup = store.with_extension("workspace-recovery");
    let retained = if existing {
        let coordinate = match crate::load_workspace(store) {
            Ok(_) => crate::resolve_coordinate(store, default_branch).await,
            Err(error) => Err(crate::CoordinateResolutionError::Repository(error)),
        };
        match coordinate {
            Ok(_) => return Ok(()),
            Err(error @ crate::CoordinateResolutionError::Repository(_)) => {
                if path_present(&backup)? {
                    return Err(format!(
                        "{error}; recovery backup already exists at {}",
                        backup.display()
                    ));
                }
                Some(
                    recovery_bookmarks(store)
                        .await
                        .map_err(|cause| format!("{error}; {cause}"))?,
                )
            }
            Err(error) => return Err(error.to_string()),
        }
    } else if path_present(&backup)? {
        Some(recovery_bookmarks(&backup).await?)
    } else {
        None
    };

    let backing_git = backing.join(".git");
    if !path_present(&backing_git)? {
        if retained.is_some() || !durable_heads.is_empty() {
            return Err("workspace history exists but its backing repository is missing".into());
        }
        let staged = tempfile::tempdir_in(backing)
            .map_err(|error| format!("stage workspace backing repository: {error}"))?;
        crate::init::ensure_repository(staged.path())?;
        crate::init::ensure_empty_initial_commit(staged.path(), default_branch)?;
        publish_workspace_directory(&staged.path().join(".git"), &backing_git)?;
    }

    let heads = super::export::read_branch_heads(backing)?;
    if !heads.contains_key(default_branch) {
        return Err(format!(
            "backing repository has no default branch `{default_branch}`"
        ));
    }
    for (branch, expected) in durable_heads {
        match heads.get(branch) {
            Some(actual) if expected.as_ref().is_none_or(|expected| expected == actual) => {}
            _ => {
                return Err(format!(
                    "backing history cannot verify durable head `{branch}`"
                ))
            }
        }
    }
    for (branch, target) in retained.into_iter().flatten() {
        if heads.get(&branch).map(String::as_str) != target.commit() || target.is_conflicted() {
            return Err(format!(
                "backing history cannot verify recorded head `{branch}`"
            ));
        }
    }
    let parent = store
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", store.display()))?;
    std::fs::create_dir_all(parent)
        .map_err(|error| format!("create workspace store parent: {error}"))?;
    let staged = tempfile::tempdir_in(parent)
        .map_err(|error| format!("stage workspace coordinate store: {error}"))?;
    ensure_store_initialized(jj, staged.path(), backing)?;
    for (branch, expected) in heads {
        let actual = crate::resolve_coordinate(staged.path(), &branch)
            .await
            .map_err(|error| format!("validate staged workspace branch `{branch}`: {error}"))?;
        if actual != expected {
            return Err(format!(
                "staged workspace branch `{branch}` resolved to {actual}, expected {expected}"
            ));
        }
    }
    if existing {
        publish_workspace_directory(store, &backup)?;
    }
    publish_workspace_directory(staged.path(), store)?;
    crate::resolve_coordinate(store, default_branch)
        .await
        .map(|_| ())
        .map_err(|error| format!("resolve published workspace default: {error}"))
}

async fn recovery_bookmarks(
    store: &Path,
) -> Result<std::collections::BTreeMap<String, crate::BookmarkState>, String> {
    let metadata = std::fs::symlink_metadata(store)
        .map_err(|error| format!("inspect {}: {error}", store.display()))?;
    if !metadata.is_dir() {
        return Err(format!(
            "{} is not a workspace store directory",
            store.display()
        ));
    }
    if directory_empty(store)? {
        return Ok(Default::default());
    }
    let marker = store.join(".jj");
    if std::fs::symlink_metadata(&marker).is_ok_and(|metadata| metadata.is_dir())
        && directory_empty(&marker)?
    {
        return Ok(Default::default());
    }
    let working_copy_type = marker.join("working_copy/type");
    match std::fs::read_to_string(&working_copy_type) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("read {}: {error}", working_copy_type.display())),
    }
    let repo = marker.join("repo");
    let loader = jj_lib::repo::RepoLoader::init_from_file_system(
        &crate::jj_settings(None)?,
        &repo,
        &jj_lib::repo::StoreFactories::default(),
    )
    .map_err(|error| {
        format!(
            "cannot open retained workspace history at {}: {}",
            repo.display(),
            crate::error_chain(&error)
        )
    })?;
    let crate::OperationHeads::Settled(operation) =
        crate::settled_head_of(&repo, &loader, crate::AncestorHeads::Keep).await?
    else {
        return Err("retained workspace history has multiple operation heads".into());
    };
    let view = operation.view().await.map_err(|error| {
        format!(
            "cannot read the retained workspace operation: {}",
            crate::error_chain(&error)
        )
    })?;
    Ok(view
        .local_bookmarks()
        .map(|(name, target)| (name.as_str().to_string(), crate::BookmarkState::of(target)))
        .collect())
}

fn directory_empty(path: &Path) -> Result<bool, String> {
    let first = std::fs::read_dir(path)
        .and_then(|mut entries| entries.next().transpose())
        .map_err(|error| format!("inspect {}: {error}", path.display()))?;
    Ok(first.is_none())
}

fn path_present(path: &Path) -> Result<bool, String> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("inspect {}: {error}", path.display())),
    }
}

fn publish_workspace_directory(staged: &Path, target: &Path) -> Result<(), String> {
    if path_present(target)? {
        return Err(format!(
            "{} appeared during initialization",
            target.display()
        ));
    }
    std::fs::rename(staged, target)
        .map_err(|error| format!("publish {}: {error}", target.display()))
}

pub fn coordinate_repository(
    jj: &JjEnv,
    config_dir: &Path,
    project_repo: &Path,
) -> Result<PathBuf, String> {
    coordinate_repository_with_default(jj, config_dir, project_repo, None)
}

pub fn coordinate_repository_with_default(
    jj: &JjEnv,
    config_dir: &Path,
    project_repo: &Path,
    default_branch: Option<&str>,
) -> Result<PathBuf, String> {
    let store_dir = project_store_dir(config_dir, project_repo);
    ensure_store_initialized_with_default(jj, &store_dir, project_repo, default_branch)?;
    Ok(store_dir)
}

pub fn ensure_project_store(
    jj: &JjEnv,
    store_dir: &Path,
    project_repo: &Path,
) -> Result<(), String> {
    ensure_project_store_with_default(jj, store_dir, project_repo, None)
}

pub fn ensure_project_store_with_default(
    jj: &JjEnv,
    store_dir: &Path,
    project_repo: &Path,
    default_branch: Option<&str>,
) -> Result<(), String> {
    let existed = is_jj_dir(store_dir);
    ensure_store_initialized_with_default(jj, store_dir, project_repo, default_branch)?;
    // WHY: `jj git init` imports on creation; an existing store must import again so a base ref
    // advanced in the backing repository resolves.
    if existed {
        import_git(jj, store_dir)?;
    }
    Ok(())
}

pub fn ensure_store_initialized_with_default(
    jj: &JjEnv,
    store_dir: &Path,
    project_repo: &Path,
    default_branch: Option<&str>,
) -> Result<(), String> {
    ensure_store_initialized(jj, store_dir, project_repo)?;
    if let Some(branch) = default_branch {
        declare_origin_authority(store_dir, branch)?;
    }
    Ok(())
}

pub fn ensure_store_initialized(
    jj: &JjEnv,
    store_dir: &Path,
    project_repo: &Path,
) -> Result<(), String> {
    if !is_jj_dir(store_dir) {
        if let Some(parent) = store_dir.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("create jj store parent dir: {e}"))?;
        }
        let cwd = store_dir.parent().unwrap_or(store_dir);
        jj.run(
            cwd,
            &[
                "--config",
                UPSTREAM_NEVER_AUTO_TRACKS,
                "git",
                "init",
                "--git-repo",
                &project_repo.to_string_lossy(),
                &store_dir.to_string_lossy(),
            ],
            "jj git init --git-repo",
        )?;
        // WHY: `jj git init` imports every ref the checkout holds, the operator's upstream fetches
        // included, and cannot leave a remote out; the upstream poll's per-pass settle repairs a
        // failed forget.
        #[cfg(any(test, feature = "test-utils"))]
        if FAIL_NEXT_INIT_FORGET.with(|fail| fail.replace(false)) {
            return Err("injected forget failure after jj git init".to_string());
        }
        super::export::forget_remote_bookmarks(jj, store_dir, READ_ONLY_REMOTE, None)?;
    }
    Ok(())
}

pub fn import_git(jj: &JjEnv, store_dir: &Path) -> Result<(), String> {
    super::packed_refs::with_packed_refs_patience_for(
        jj,
        super::PackedRefs::JjStore(store_dir),
        "jj git import",
        || import_holding_tracking_refs(jj, store_dir, None),
    )
}

pub fn import_git_with_remote_authority(
    jj: &JjEnv,
    store_dir: &Path,
    branch: &str,
) -> Result<(), String> {
    declare_origin_authority(store_dir, branch)?;
    super::packed_refs::with_packed_refs_patience_for(
        jj,
        super::PackedRefs::JjStore(store_dir),
        "jj git import",
        || import_holding_tracking_refs(jj, store_dir, Some(branch)),
    )?;
    record_origin_observation_marker(store_dir, branch)
}

pub(crate) fn origin_authority_file(store_dir: &Path) -> PathBuf {
    store_dir
        .join(".jj")
        .join("cairn-origin-authoritative-branches")
}

fn origin_observed_file(store_dir: &Path) -> PathBuf {
    store_dir.join(".jj").join("cairn-origin-observed-branches")
}

pub(crate) fn branch_file_entries(body: &str) -> impl Iterator<Item = &str> {
    body.lines().map(str::trim).filter(|line| !line.is_empty())
}

fn read_branch_file(path: &Path) -> std::collections::BTreeSet<String> {
    branch_file_entries(&std::fs::read_to_string(path).unwrap_or_default())
        .map(ToOwned::to_owned)
        .collect()
}

fn write_branch_file(
    path: &Path,
    branches: &std::collections::BTreeSet<String>,
    context: &str,
) -> Result<(), String> {
    let staged = path.with_extension("tmp");
    let body = branches.iter().cloned().collect::<Vec<_>>().join("\n") + "\n";
    std::fs::write(&staged, body)
        .and_then(|()| std::fs::rename(&staged, path))
        .map_err(|error| format!("{context} in {}: {error}", path.display()))
}

fn open_backing_git(store_dir: &Path) -> Result<Option<gix::Repository>, String> {
    if !is_jj_dir(store_dir) {
        return Ok(None);
    }
    let git_dir = super::maintenance::store_git_dir(store_dir)
        .ok_or_else(|| format!("no backing checkout for {}", store_dir.display()))?;
    open_isolated_git(&git_dir).map(Some)
}

fn open_isolated_git(git_dir: &Path) -> Result<gix::Repository, String> {
    gix::open_opts(git_dir, gix::open::Options::isolated())
        .map_err(|error| format!("open backing git repo {}: {error}", git_dir.display()))
}

pub fn backing_has_origin(store_dir: &Path) -> Result<bool, String> {
    let Some(repo) = open_backing_git(store_dir)? else {
        return Ok(false);
    };
    Ok(git_has_origin(&repo))
}

pub(crate) fn git_dir_has_origin(git_dir: &Path) -> Result<bool, String> {
    open_isolated_git(git_dir).map(|repo| git_has_origin(&repo))
}

pub fn checkout_has_origin(checkout: &Path) -> Result<bool, String> {
    git_dir_has_origin(checkout)
}

fn git_has_origin(repo: &gix::Repository) -> bool {
    repo.remote_names()
        .iter()
        .any(|name| name.as_ref() == "origin")
}

pub fn has_recorded_origin_observation(store_dir: &Path, branch: &str) -> bool {
    if branch.is_empty() || !backing_has_origin(store_dir).unwrap_or(false) {
        return false;
    }
    read_branch_file(&origin_authority_file(store_dir)).contains(branch)
        && read_branch_file(&origin_observed_file(store_dir)).contains(branch)
}

pub fn declared_origin_authority(store_dir: &Path) -> std::collections::BTreeSet<String> {
    if !backing_has_origin(store_dir).unwrap_or(false) {
        return std::collections::BTreeSet::new();
    }
    read_branch_file(&origin_authority_file(store_dir))
}

pub fn declare_origin_authority(store_dir: &Path, branch: &str) -> Result<(), String> {
    if branch.is_empty() || !is_jj_dir(store_dir) {
        return Ok(());
    }
    let path = origin_authority_file(store_dir);
    let current = read_branch_file(&path);
    if current.len() == 1 && current.contains(branch) {
        return Ok(());
    }
    let mut next = std::collections::BTreeSet::new();
    next.insert(branch.to_string());
    write_branch_file(
        &path,
        &next,
        &format!("declare `{branch}` origin-authoritative"),
    )
}

pub(crate) fn record_origin_observation_marker(
    store_dir: &Path,
    branch: &str,
) -> Result<(), String> {
    if branch.is_empty() || !is_jj_dir(store_dir) {
        return Ok(());
    }
    let path = origin_observed_file(store_dir);
    let mut observed = read_branch_file(&path);
    if !observed.insert(branch.to_string()) {
        return Ok(());
    }
    write_branch_file(
        &path,
        &observed,
        &format!("record origin observation for `{branch}`"),
    )
}

#[cfg(test)]
static BETWEEN_GUARD_AND_IMPORT: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>> =
    std::sync::Mutex::new(None);

fn scoped_import_operation(jj: &JjEnv, store: &Path) -> Result<String, String> {
    jj.run(
        store,
        &[
            "op",
            "log",
            "--no-graph",
            "-n",
            "1",
            "-T",
            "id",
            "--ignore-working-copy",
        ],
        "read scoped import source operation",
    )
}

fn native_import_workers() -> &'static Mutex<std::collections::BTreeSet<PathBuf>> {
    static WORKERS: OnceLock<Mutex<std::collections::BTreeSet<PathBuf>>> = OnceLock::new();
    WORKERS.get_or_init(Default::default)
}

struct NativeImportPermit(PathBuf);

impl Drop for NativeImportPermit {
    fn drop(&mut self) {
        native_import_workers()
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.0);
    }
}

#[cfg(test)]
type NativeImportHook = (Box<dyn FnOnce() + Send>, Box<dyn FnOnce() + Send>);
#[cfg(test)]
static NATIVE_IMPORT_HOOK: Mutex<Option<NativeImportHook>> = Mutex::new(None);

#[cfg(test)]
pub(crate) fn during_next_native_import(
    before: impl FnOnce() + Send + 'static,
    after: impl FnOnce() + Send + 'static,
) {
    *NATIVE_IMPORT_HOOK.lock().unwrap() = Some((Box::new(before), Box::new(after)));
}

pub(super) fn publish_scoped_import_candidate(
    jj: &JjEnv,
    store: &Path,
    config: String,
    source: String,
    deadline: impl Into<Option<Instant>>,
) -> Result<(), String> {
    let deadline = deadline.into();
    if deadline.is_some_and(|end| end <= Instant::now()) {
        return Err(
            "scoped git import timed out: operation budget exhausted before starting candidate preparation".to_string(),
        );
    }
    {
        let mut workers = native_import_workers()
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !workers.insert(store.to_path_buf()) {
            return Err("scoped git import refused: a previous unpublished candidate is still preparing for this store".to_string());
        }
    }
    let permit = NativeImportPermit(store.to_path_buf());
    let preserved = jj.preserved_import_bookmarks.clone();
    let origin_authority = declared_origin_authority(store);
    let worker_source = source.clone();
    let (sender, receiver) = std::sync::mpsc::channel();
    #[cfg(test)]
    let hook = NATIVE_IMPORT_HOOK.lock().unwrap().take();
    std::thread::Builder::new()
        .name("jj-import-candidate".into())
        .spawn(move || {
            #[cfg(test)]
            let after = hook.map(|(before, after)| {
                before();
                after
            });
            let candidate = crate::prepare_git_import_preserving_bookmarks(
                &permit.0,
                &preserved,
                &origin_authority,
                &config,
                &worker_source,
            );
            drop(permit);
            let _ = sender.send(candidate);
            #[cfg(test)]
            if let Some(after) = after {
                after();
            }
        })
        .map_err(|error| format!("start scoped import candidate worker: {error}"))?;
    let received = match deadline {
        Some(end) => receiver.recv_timeout(end.saturating_duration_since(Instant::now())),
        None => receiver
            .recv()
            .map_err(|_| std::sync::mpsc::RecvTimeoutError::Disconnected),
    };
    let candidate = received
        .map_err(|error| match error {
            std::sync::mpsc::RecvTimeoutError::Timeout =>
                "scoped git import timed out: operation budget exhausted; unpublished candidate discarded; no view was published".to_string(),
            std::sync::mpsc::RecvTimeoutError::Disconnected =>
                "scoped git import candidate worker stopped without returning a candidate".to_string(),
        })??;
    jj.check_operation_budget("publish scoped git import")?;
    if deadline.is_some_and(|end| end <= Instant::now()) {
        return Err(
            "scoped git import timed out: operation budget exhausted before publishing candidate"
                .to_string(),
        );
    }
    if scoped_import_operation(jj, store)? != source {
        return Err(
            "scoped git import refused: source operation changed before candidate publication"
                .to_string(),
        );
    }
    let remaining = deadline.map(|end| end.saturating_duration_since(Instant::now()));
    if remaining.is_some_and(|remaining| remaining < JJ_FORWARD_SUBPROCESS_MINIMUM) {
        return Err(
            "scoped git import timed out: operation budget exhausted before publishing candidate"
                .to_string(),
        );
    }
    jj.run_with_timeout(
        store,
        &["op", "integrate", &candidate, "--ignore-working-copy"],
        "publish scoped git import",
        remaining.unwrap_or(JJ_DEFAULT_TIMEOUT),
    )
    .map(|_| ())
}

#[cfg(any(test, feature = "test-utils"))]
thread_local! {
    pub static FAIL_NEXT_RESTORE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    pub static FAIL_NEXT_INIT_FORGET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn import_holding_tracking_refs(
    jj: &JjEnv,
    store_dir: &Path,
    origin_authoritative: Option<&str>,
) -> Result<(), String> {
    let import = || {
        if !jj.preserved_import_bookmarks.is_empty()
            || !declared_origin_authority(store_dir).is_empty()
        {
            jj.check_operation_budget("scoped git import")?;
            let config = jj.run(
                store_dir,
                &[
                    "config",
                    "list",
                    "--include-defaults",
                    "--ignore-working-copy",
                ],
                "read effective import settings",
            )?;
            jj.check_operation_budget("scoped git import")?;
            let deadline = if jj.unbounded_compute {
                None
            } else {
                Some(
                    jj.operation_deadline
                        .unwrap_or_else(|| Instant::now() + JJ_DEFAULT_TIMEOUT),
                )
            };
            let source = scoped_import_operation(jj, store_dir)?;
            jj.check_operation_budget("scoped git import")?;
            return publish_scoped_import_candidate(jj, store_dir, config, source, deadline);
        }
        // WHY: `jj git import` cannot leave a remote out, and the operator's `git fetch upstream`
        // writes `refs/remotes/upstream/*` at any moment, so the read-only remote is snapshotted
        // and restored around the import. The keep-record is cleared only after a successful
        // restore, so the next general import completes a failed one against it.
        let upstream = super::export::snapshot_remote(store_dir, READ_ONLY_REMOTE)?;
        let allowed = super::export::pending_remote_names(store_dir, READ_ONLY_REMOTE)
            .unwrap_or_else(|| upstream.names());
        super::export::write_pending_remote_names(store_dir, READ_ONLY_REMOTE, &allowed)?;
        jj.run(
            store_dir,
            &[
                "--config",
                UPSTREAM_NEVER_AUTO_TRACKS,
                "git",
                "import",
                "--ignore-working-copy",
            ],
            "jj git import",
        )?;
        #[cfg(any(test, feature = "test-utils"))]
        if FAIL_NEXT_RESTORE.with(|fail| fail.replace(false)) {
            return Err("injected restore failure after jj git import".to_string());
        }
        super::export::restore_remote(store_dir, READ_ONLY_REMOTE, &upstream, &allowed)?;
        super::export::clear_pending_remote_names(store_dir, READ_ONLY_REMOTE)
    };
    let checkout = is_jj_dir(store_dir)
        .then(|| super::export::resolve_backing_checkout(store_dir))
        .flatten();
    let Some(checkout) = checkout else {
        log::debug!(
            "jj import guard: no backing checkout resolved for {}; importing unguarded",
            store_dir.display()
        );
        return import();
    };
    let mut exempt = declared_origin_authority(store_dir);
    exempt.extend(origin_authoritative.map(ToOwned::to_owned));
    let recorded = recorded_origin_tracking_targets(jj, store_dir)?
        .into_iter()
        .filter(|(branch, _)| {
            !exempt.contains(branch) && !jj.preserved_import_bookmarks.contains(branch)
        })
        .collect::<Vec<_>>();

    let observed = origin_tracking_refs(jj, &checkout)?;
    for (branch, recorded) in &recorded {
        if let Some(observed) = observed.get(branch) {
            if observed != recorded && git_is_ancestor(jj, &checkout, observed, recorded) {
                restore_tracking_ref(
                    jj,
                    &checkout,
                    branch,
                    recorded,
                    observed,
                    "before importing",
                )?;
            }
        }
    }
    #[cfg(test)]
    if let Some(write) = BETWEEN_GUARD_AND_IMPORT.lock().unwrap().take() {
        write();
    }
    import()?;

    // WHY: a fetch can write a ref between the check above and jj reading it. Re-importing a
    // restored ref is a forward move to jj, which brings back the commits the first import hid.
    for _ in 0..3 {
        let imported = recorded_origin_tracking_targets(jj, store_dir)?
            .into_iter()
            .collect::<std::collections::HashMap<_, _>>();
        let regressed = recorded
            .iter()
            .filter_map(|(branch, recorded)| {
                let now = imported.get(branch)?;
                (now != recorded && git_is_ancestor(jj, &checkout, now, recorded))
                    .then(|| (branch, recorded, now.clone()))
            })
            .collect::<Vec<_>>();
        if regressed.is_empty() {
            return Ok(());
        }
        for (branch, recorded, now) in regressed {
            restore_tracking_ref(
                jj,
                &checkout,
                branch,
                recorded,
                &now,
                "after an import took it",
            )?;
        }
        import()?;
    }
    Err(
        "jj import guard: origin tracking refs kept regressing while being restored; the last \
         import may have recorded a stale origin observation"
            .to_string(),
    )
}

fn restore_tracking_ref(
    jj: &JjEnv,
    checkout: &Path,
    branch: &str,
    recorded: &str,
    regressed: &str,
    when: &str,
) -> Result<(), String> {
    let refname = format!("refs/remotes/origin/{branch}");
    let output = jj.command_output(
        cairn_platform::env::git()
            .args(["update-ref", &refname, recorded, regressed])
            .current_dir(checkout),
        JJ_DEFAULT_TIMEOUT,
        "git update-ref (import guard)",
    )?;
    if !output.status.success() {
        return Err(format!(
            "jj import guard: {refname} regressed from {recorded} to {regressed} and moved again \
             before it could be restored: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    log::warn!(
        "jj import guard: `{branch}`'s origin tracking ref regressed from {recorded} to its \
         ancestor {regressed} ({when}): a stale origin observation; kept the value this store \
         last pushed or fetched"
    );
    Ok(())
}

fn recorded_origin_tracking_targets(
    jj: &JjEnv,
    store_dir: &Path,
) -> Result<Vec<(String, String)>, String> {
    let out = jj.run(
        store_dir,
        &[
            "bookmark",
            "list",
            "--all-remotes",
            "--ignore-working-copy",
            "-T",
            "if(remote == \"origin\" && tracked && normal_target, name ++ \"\\t\" ++ \
             normal_target.commit_id() ++ \"\\n\", \"\")",
        ],
        "jj bookmark list (recorded origin tracking targets)",
    )?;
    Ok(out
        .lines()
        .filter_map(|line| {
            let (name, commit) = line.trim().split_once('\t')?;
            Some((name.to_string(), commit.to_string()))
        })
        .collect())
}

fn origin_tracking_refs(
    jj: &JjEnv,
    checkout: &Path,
) -> Result<std::collections::HashMap<String, String>, String> {
    let output = jj.command_output(
        cairn_platform::env::git()
            .args([
                "for-each-ref",
                "--format=%(objectname) %(refname)",
                "refs/remotes/origin/",
            ])
            .current_dir(checkout),
        JJ_DEFAULT_TIMEOUT,
        "git for-each-ref (import guard)",
    )?;
    if !output.status.success() {
        return Err(format!(
            "jj import guard: list origin tracking refs: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| {
            let (commit, refname) = line.trim().split_once(' ')?;
            let branch = refname.strip_prefix("refs/remotes/origin/")?;
            Some((branch.to_string(), commit.to_string()))
        })
        .collect())
}

pub(crate) fn git_is_ancestor(
    jj: &JjEnv,
    checkout: &Path,
    ancestor: &str,
    descendant: &str,
) -> bool {
    jj.command_output(
        cairn_platform::env::git()
            .args(["merge-base", "--is-ancestor", ancestor, descendant])
            .current_dir(checkout),
        JJ_DEFAULT_TIMEOUT,
        "git merge-base --is-ancestor",
    )
    .is_ok_and(|output| output.status.success())
}

pub fn origin_observation_ref(branch: &str) -> String {
    format!("refs/cairn/origin-observed/{branch}")
}

pub fn fetch_origin_observation(store_dir: &Path, branch: &str) -> Result<Option<String>, String> {
    let checkout = super::export::resolve_backing_checkout(store_dir).ok_or_else(|| {
        format!(
            "git fetch origin branch `{branch}`: no backing checkout resolved for {}",
            store_dir.display()
        )
    })?;
    let observation = origin_observation_ref(branch);
    let refspec = format!("+refs/heads/{branch}:{observation}");
    // WHY: without an empty `--refmap` git also makes its opportunistic update of
    // `refs/remotes/origin/<branch>`, the exact write this fetch avoids.
    let output = bounded_command_output(
        cairn_platform::env::git()
            .args(["fetch", "--no-tags", "--refmap=", "origin", &refspec])
            .current_dir(&checkout),
        JJ_NETWORK_TIMEOUT,
        "git fetch origin",
    )?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr.contains("couldn't find remote ref") {
            let _ = cairn_platform::env::git()
                .args(["update-ref", "-d", &observation])
                .current_dir(&checkout)
                .output();
            return Ok(None);
        }
        return Err(format!(
            "git fetch origin branch `{branch}`: {}",
            stderr.trim()
        ));
    }
    let resolved = cairn_platform::env::git()
        .args(["rev-parse", "--verify", "--quiet", &observation])
        .current_dir(&checkout)
        .output()
        .map_err(|error| format!("read {observation}: {error}"))?;
    let commit = String::from_utf8_lossy(&resolved.stdout).trim().to_string();
    if !resolved.status.success() || commit.is_empty() {
        return Err(format!(
            "git fetch origin branch `{branch}` succeeded but {observation} does not resolve"
        ));
    }
    Ok(Some(commit))
}

pub fn contribution_observation_ref(contribution_id: &str) -> String {
    format!("refs/cairn/contribution-observed/{contribution_id}")
}

pub fn fetch_contribution_observation(
    store_dir: &Path,
    contribution_id: &str,
    head_branch: &str,
) -> Result<Option<String>, String> {
    let checkout = super::export::resolve_backing_checkout(store_dir).ok_or_else(|| {
        format!(
            "git fetch origin branch `{head_branch}`: no backing checkout resolved for {}",
            store_dir.display()
        )
    })?;
    let observation = contribution_observation_ref(contribution_id);
    let refspec = contribution_fetch_refspec(contribution_id, head_branch)?;
    let output = bounded_command_output(
        cairn_platform::env::git()
            .args(["fetch", "--no-tags", "--refmap=", "origin", &refspec])
            .env("GIT_TERMINAL_PROMPT", "0")
            .current_dir(&checkout),
        JJ_NETWORK_TIMEOUT,
        "git fetch origin",
    )?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr.contains("couldn't find remote ref") {
            delete_observation_ref(&checkout, &observation);
            return Ok(None);
        }
        return Err(format!(
            "git fetch origin branch `{head_branch}`: {}",
            stderr.trim()
        ));
    }
    let resolved = cairn_platform::env::git()
        .args(["rev-parse", "--verify", "--quiet", &observation])
        .current_dir(&checkout)
        .output()
        .map_err(|error| format!("read {observation}: {error}"))?;
    let commit = String::from_utf8_lossy(&resolved.stdout).trim().to_string();
    if !resolved.status.success() || commit.is_empty() {
        return Err(format!(
            "git fetch origin branch `{head_branch}` succeeded but {observation} does not resolve"
        ));
    }
    Ok(Some(commit))
}

pub fn contribution_fetch_refspec(
    contribution_id: &str,
    head_branch: &str,
) -> Result<String, String> {
    let plain = |part: &str| {
        !part.is_empty()
            && !part.starts_with('-')
            && !part.starts_with("refs/")
            && !part.contains([':', ' ', '*', '^', '~', '?', '[', '\\', '+'])
            && !part.contains("..")
    };
    if !plain(head_branch) {
        return Err(format!("`{head_branch}` is not a plain branch name"));
    }
    if !plain(contribution_id) || contribution_id.contains('/') {
        return Err(format!("`{contribution_id}` is not a contribution id"));
    }
    Ok(format!(
        "+refs/heads/{head_branch}:{}",
        contribution_observation_ref(contribution_id)
    ))
}

pub fn delete_contribution_observation(
    store_dir: &Path,
    contribution_id: &str,
) -> Result<(), String> {
    let checkout = super::export::resolve_backing_checkout(store_dir).ok_or_else(|| {
        format!(
            "delete the contribution observation: no backing checkout resolved for {}",
            store_dir.display()
        )
    })?;
    let observation = contribution_observation_ref(contribution_id);
    let output = cairn_platform::env::git()
        .args(["update-ref", "-d", &observation])
        .current_dir(&checkout)
        .output()
        .map_err(|error| format!("delete {observation}: {error}"))?;
    let still = cairn_platform::env::git()
        .args(["rev-parse", "--verify", "--quiet", &observation])
        .current_dir(&checkout)
        .output()
        .map_err(|error| format!("read {observation}: {error}"))?;
    if still.status.success() {
        return Err(format!(
            "delete {observation}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(())
}

fn delete_observation_ref(checkout: &Path, observation: &str) {
    let _ = cairn_platform::env::git()
        .args(["update-ref", "-d", observation])
        .current_dir(checkout)
        .output();
}

const FETCH_REAP_GRACE: Duration = Duration::from_secs(5);

// WHY: one named branch and never `--prune`: an advertisement lagging one of the store's own pushes
// would delete or conflict a branch on the next import.
pub fn fetch_remote_branch(
    store_dir: &Path,
    remote: &str,
    branch: &str,
    timeout: Duration,
) -> Result<Option<String>, String> {
    if remote == "origin" {
        return Err(
            "fetch_remote_branch refuses origin: fetch origin's copy of a branch with \
             fetch_origin_observation, which never writes refs/remotes/origin/"
                .to_string(),
        );
    }
    let checkout = super::export::resolve_backing_checkout(store_dir).ok_or_else(|| {
        format!(
            "git fetch {remote} branch `{branch}`: no backing checkout resolved for {}",
            store_dir.display()
        )
    })?;
    let tracking = format!("refs/remotes/{remote}/{branch}");
    let valid = cairn_platform::env::git()
        .args(["check-ref-format", &tracking])
        .output()
        .is_ok_and(|output| output.status.success());
    if !valid || remote.is_empty() || remote.starts_with('-') || branch.starts_with('-') {
        return Err(format!("refusing to fetch invalid ref `{tracking}`"));
    }
    let refspec = format!("+refs/heads/{branch}:{tracking}");
    // WHY: an empty `--refmap` stops git's opportunistic update of the remote's configured fetch
    // mapping.
    let output = cairn_platform::process::bounded_command_output_reaped(
        cairn_platform::env::git()
            .args(["fetch", "--no-tags", "--refmap=", remote, &refspec])
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "true")
            .current_dir(&checkout),
        timeout,
        &format!("git fetch {remote}"),
        &|| Instant::now() + FETCH_REAP_GRACE,
    )
    .map_err(|error| error.to_string())?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if stderr.contains("couldn't find remote ref") {
            return Ok(None);
        }
        return Err(format!(
            "git fetch {remote} branch `{branch}`: {}",
            stderr.trim()
        ));
    }
    let resolved = cairn_platform::env::git()
        .args(["rev-parse", "--verify", "--quiet", &tracking])
        .current_dir(&checkout)
        .output()
        .map_err(|error| format!("read {tracking}: {error}"))?;
    let commit = String::from_utf8_lossy(&resolved.stdout).trim().to_string();
    if !resolved.status.success() || commit.is_empty() {
        return Err(format!(
            "git fetch {remote} branch `{branch}` succeeded but {tracking} does not resolve"
        ));
    }
    Ok(Some(commit))
}

// WHY: jj reads positional paths as fileset expressions, so an unquoted `(app)` parses as a
// grouping operator.
pub(crate) fn quote_fileset(path: &str) -> String {
    let escaped = path.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;
    use tempfile::TempDir;

    #[cfg(unix)]
    #[test]
    #[serial_test::serial(jj)]
    fn managed_command_bounds_pipe_reader_shutdown() {
        use std::os::unix::fs::PermissionsExt;

        let home = TempDir::new().unwrap();
        let script = home.path().join("leaky-jj");
        std::fs::write(&script, "#!/bin/sh\n(sleep 30) &\nexit 0\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let jj = JjEnv {
            operation_deadline: None,
            unbounded_compute: false,
            cleanup_deadline: Default::default(),
            is_cleanup: false,
            operation_phases: None,
            ledger: Default::default(),
            preserved_import_bookmarks: Default::default(),
            checkout_repair_policy: Default::default(),
            bin: script.to_string_lossy().into_owned(),
            config_path: home.path().join("config.toml"),
            pinned_operation: None,
        };

        // WHY: measured: at 500ms a loaded machine fired the deadline before `exit 0` in 2 of 5
        // runs, so the error was the timeout rather than the pipe-shutdown bound this test covers.
        // Three seconds stays far below the script's 30s sleep.
        let started = Instant::now();
        jj.run_bytes_with_timeout(home.path(), &[], "leaky jj", Duration::from_secs(3))
            .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(15));
    }

    #[cfg(unix)]
    #[test]
    #[serial_test::serial(jj)]
    fn managed_command_disables_git_prompts() {
        use std::os::unix::fs::PermissionsExt;

        let home = TempDir::new().unwrap();
        let script = home.path().join("env-jj");
        std::fs::write(
            &script,
            "#!/bin/sh\nprintf '%s:%s' \"$GIT_TERMINAL_PROMPT\" \"$GIT_ASKPASS\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let jj = JjEnv {
            operation_deadline: None,
            unbounded_compute: false,
            cleanup_deadline: Default::default(),
            is_cleanup: false,
            operation_phases: None,
            ledger: Default::default(),
            preserved_import_bookmarks: Default::default(),
            checkout_repair_policy: Default::default(),
            bin: script.to_string_lossy().into_owned(),
            config_path: home.path().join("config.toml"),
            pinned_operation: None,
        };

        assert_eq!(jj.run(home.path(), &[], "env jj").unwrap(), "0:true");
    }

    #[test]
    #[serial_test::serial(jj)]
    fn resolve_falls_back_to_path_when_bundled_jj_is_unspawnable() {
        let original = std::env::var("CAIRN_JJ_BIN").ok();
        std::env::remove_var("CAIRN_JJ_BIN");

        let home = TempDir::new().unwrap();
        let jj = JjEnv::resolve("/definitely/not/a/spawnable/jj", home.path());

        if let Some(value) = original {
            std::env::set_var("CAIRN_JJ_BIN", value);
        }

        assert_eq!(jj.bin, "jj");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            let script = home.path().join("bundled-jj");
            let calls = home.path().join("version-calls");
            let write_script = |status: u8| {
                std::fs::write(
                    &script,
                    format!(
                        "#!/bin/sh\nprintf x >> '{}'\nexit {status}\n",
                        calls.display()
                    ),
                )
                .unwrap();
                std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
            };
            let bin = script.to_str().unwrap();
            assert_eq!(JjEnv::resolve_bundled_or_path(bin), "jj");
            write_script(0);
            assert_eq!(JjEnv::resolve_bundled_or_path(bin), bin);
            assert_eq!(JjEnv::resolve_bundled_or_path(bin), bin);
            assert_eq!(std::fs::read_to_string(&calls).unwrap(), "x");

            // WHY: a different length invalidates the positive entry without relying on filesystem
            // timestamp resolution.
            write_script(12);
            assert_eq!(JjEnv::resolve_bundled_or_path(bin), "jj");
            assert_eq!(JjEnv::resolve_bundled_or_path(bin), "jj");
            assert_eq!(std::fs::read_to_string(&calls).unwrap(), "xxx");
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn resolve_keeps_explicit_env_override() {
        let original = std::env::var("CAIRN_JJ_BIN").ok();
        std::env::set_var("CAIRN_JJ_BIN", "/explicit/jj");

        let home = TempDir::new().unwrap();
        let jj = JjEnv::resolve("/definitely/not/a/spawnable/jj", home.path());

        match original {
            Some(value) => std::env::set_var("CAIRN_JJ_BIN", value),
            None => std::env::remove_var("CAIRN_JJ_BIN"),
        }

        assert_eq!(jj.bin, "/explicit/jj");
    }
}

#[cfg(all(test, unix))]
mod operation_budget_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use tempfile::TempDir;

    #[test]
    #[serial_test::serial(jj)]
    fn operation_budget_stderr_and_shorter_command_timeout_are_bounded() {
        let _ = cairn_platform::env::get_user_path();
        let home = TempDir::new().unwrap();
        let script = home.path().join("slow");
        std::fs::write(&script, "#!/bin/sh\nsleep 30\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let original = JjEnv::with_binary(script.to_string_lossy(), home.path());
        let started = Instant::now();
        let error = original
            .with_operation_budget(Duration::from_millis(250))
            .run_capturing_stderr(home.path(), &[], "bounded stderr")
            .unwrap_err();
        assert!(crate::jj::is_jj_timeout_error(&error), "{error}");
        assert!(started.elapsed() < Duration::from_secs(5));
        let started = Instant::now();
        let error = original
            .with_operation_budget(Duration::from_secs(20))
            .run_with_timeout(
                home.path(),
                &[],
                "shorter command",
                Duration::from_millis(100),
            )
            .unwrap_err();
        assert!(crate::jj::is_jj_timeout_error(&error), "{error}");
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}

#[cfg(test)]
mod cleanup_budget_tests {
    use super::*;

    #[test]
    fn operation_budget_cleanup_clones_share_one_nonrenewable_deadline() {
        let temp = tempfile::tempdir().unwrap();
        let jj = JjEnv::with_binary("unused-jj", temp.path())
            .with_operation_budget(Duration::from_secs(10));
        let cleanup = jj.cleanup_env();
        assert_eq!(
            cleanup.operation_deadline,
            jj.clone().cleanup_env().operation_deadline
        );
        assert_eq!(
            cleanup.operation_deadline,
            cleanup.cleanup_env().operation_deadline
        );

        let expired = jj.with_operation_budget(Duration::from_secs(10));
        expired
            .cleanup_deadline
            .set(Instant::now() - Duration::from_secs(1))
            .unwrap();
        for env in [expired.cleanup_env(), expired.clone().cleanup_env()] {
            assert!(
                env.check_operation_budget("cleanup").is_err(),
                "cleanup must not renew an exhausted allowance"
            );
        }
        assert!(
            jj.with_operation_budget(Duration::from_secs(10))
                .cleanup_deadline
                .get()
                .is_none(),
            "a new locked operation gets an independent cleanup allowance"
        );
    }
}

#[cfg(test)]
mod cleanup_transition_tests {
    use super::*;

    #[test]
    fn operation_budget_cleanup_stops_forward_retries_on_existing_clones() {
        // WHY: the login-shell PATH is probed once per process; that cold probe must not consume
        // the cleanup window under test.
        let _ = cairn_platform::env::get_user_path();
        let temp = tempfile::tempdir().unwrap();
        let original = JjEnv::with_binary("unused-jj", temp.path());
        let forward = original.with_operation_budget(Duration::from_secs(30));
        let clone = forward.clone();
        let cleanup = forward.cleanup_env();
        assert!(
            forward
                .check_operation_budget("successful refusal classification")
                .is_ok(),
            "starting rollback must not retroactively expire the forward deadline"
        );
        let injected = forward.with_injected_operation_budget();
        for env in [&forward, &clone, &injected] {
            let error = env.run(temp.path(), &[], "forward retry").unwrap_err();
            assert!(crate::jj::is_jj_timeout_error(&error), "{error}");
        }
        assert!(cleanup.check_operation_budget("rollback").is_ok());
        assert!(cleanup
            .cleanup_env()
            .check_operation_budget("nested rollback")
            .is_ok());
        assert!(original.check_operation_budget("unbudgeted caller").is_ok());
        assert!(forward
            .with_operation_budget(Duration::from_secs(30))
            .check_operation_budget("next locked operation")
            .is_ok());
    }
}
