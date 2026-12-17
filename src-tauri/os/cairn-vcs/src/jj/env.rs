//! jj subprocess driver (`JjEnv`), repo/file probes, per-project store
//! store initialization and bounded command execution.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use crate::PublicationIdentity;

/// Fallback identity used when no per-call author is supplied. Per-commit author
/// is injected via `--config user.{name,email}=…` on each seal. Shared with the
/// embedded publication path so the CLI-driven and in-process jj drivers can
/// never fall back to different identities.
const JJ_DEFAULT_USER_NAME: &str = crate::MANAGED_IDENTITY_NAME;
const JJ_DEFAULT_USER_EMAIL: &str = crate::MANAGED_IDENTITY_EMAIL;
/// Total subprocess budget for one automatic reconcile phase under the store lock.
pub const BACKGROUND_RECONCILE_BUDGET: Duration = Duration::from_secs(10);
/// Rollback has its own allowance: an expired forward budget cannot prevent undo.
/// It covers the bounded reap of a killed writer, the operation restore, the
/// export, and their verification, all against one deadline. Twenty seconds
/// sits well above an `op restore` plus export on a stalled disk (observed at
/// 0.5 to 2 s each), and what still does not fit is fenced, not abandoned.
pub const RECONCILE_CLEANUP_BUDGET: Duration = Duration::from_secs(20);

/// Do not start another forward subprocess with only a scheduling sliver left.
/// Cleanup is deliberately exempt so this guard cannot prevent rollback.
pub const JJ_FORWARD_SUBPROCESS_MINIMUM: Duration = Duration::from_millis(100);

#[cfg(test)]
thread_local! {
    /// `jj` commands built on this thread, for tests that pin which phases may
    /// spawn the CLI at all. Per thread, so parallel tests never share a count.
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

/// The remote a fork's upstream is reached through. Read-only: no general
/// import brings its refs into the store (see `import_holding_tracking_refs`),
/// and only [`crate::jj::import_remote_bookmark`] imports one of its branches.
pub const READ_ONLY_REMOTE: &str = cairn_common::upstream_base::UPSTREAM_REMOTE;

/// Passed to the two `jj` commands that import every ref the checkout holds
/// (`jj git init` of a store and the general `jj git import`), outranking any
/// repository or user config. A tracked `main@upstream` would merge upstream's
/// tip into the store's own `main`; the in-process import drops the same
/// remote's matcher (`prepare_git_import_preserving_bookmarks`). jj 0.42 no
/// longer reads `git.auto-local-bookmark`.
/// The matcher names only the empty bookmark name, which no ref can carry; an
/// empty expression is a config syntax error that would fail every command.
pub(crate) const UPSTREAM_NEVER_AUTO_TRACKS: &str =
    "remotes.upstream.auto-track-bookmarks='exact:\"\"'";
pub(crate) use cairn_platform::process::{
    bounded_command_output, NETWORK_TIMEOUT as JJ_NETWORK_TIMEOUT,
};

/// Drives a bundled, non-interactive `jj` binary.
#[derive(Clone)]
pub struct JjEnv {
    pub(super) operation_deadline: Option<Instant>,
    unbounded_compute: bool,
    cleanup_deadline: Arc<OnceLock<Instant>>,
    is_cleanup: bool,
    operation_phases: Option<Arc<Mutex<Vec<OperationPhase>>>>,
    /// What this budgeted transaction has done that its rollback must know:
    /// shared by every clone, fresh for each [`JjEnv::with_operation_budget`].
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
    /// Let an injected replay clock govern admission without losing recovery state.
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

    /// Preserve recovery-fenced bookmark names through every nested import.
    /// Callers hold the store lock from fence admission through the mutation.
    pub fn preserving_import_bookmarks(&self, names: Vec<String>) -> Self {
        let mut scoped = self.clone();
        scoped.preserved_import_bookmarks.extend(names);
        scoped
    }

    /// Clone this environment with a deadline shared by every subsequent command.
    ///
    /// Create it after acquiring the store lock. Cloning the returned environment
    /// preserves the absolute monotonic deadline; commands do not renew it.
    /// The original environment remains unbudgeted (or retains its old deadline).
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

    /// Clone this environment with every command loaded at `operation`.
    ///
    /// jj merges divergent operation heads, and writes the merge as a new
    /// operation, whenever a command loads the repository at its head; a read
    /// loaded at a fixed operation sees exactly that view and writes nothing.
    /// An assessment that reads pinned commits outside the store lock runs
    /// through this, so it cannot settle the store behind the writer's back.
    ///
    /// Read-only use only: a mutating command at a fixed operation forks the
    /// operation log (`forked_op_rebase_diverges_but_reconcile_converges`). A
    /// caller that passes its own `--at-op` must not also pin.
    pub fn at_operation(&self, operation: &str) -> Self {
        let mut pinned = self.clone();
        pinned.pinned_operation = Some(Arc::from(operation));
        pinned
    }

    /// The operation every command of this environment loads at, if pinned.
    pub fn pinned_operation(&self) -> Option<&str> {
        self.pinned_operation.as_deref()
    }

    /// Pin every command to the store's one settled operation, for a read that
    /// resolves symbolic names: bookmarks, and revsets built over them.
    ///
    /// The operation comes from [`crate::settled_operation`], which reads jj's
    /// operation heads in process, so finding it settles nothing. A publication
    /// in flight, or a stale head left behind by an interrupted one, is not a
    /// split: the query waits it out or answers from the descendant. A split log is
    /// refused rather than pinned to one side: each side holds a different
    /// bookmark view, and either would describe a view the store may never
    /// take. Capture once per pass and reuse the returned environment, so every
    /// answer in the pass comes from the same view. Read-only use only; see
    /// [`Self::at_operation`].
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

    /// Pin every command to an operation whose index holds every commit in
    /// `commits`, for a read addressed only by immutable commit IDs.
    ///
    /// Immutable IDs alone do not make a CLI read safe: `jj file show -r <id>`
    /// still loads the repository at its head and so merges a split log. This
    /// pins instead, and because such a read needs no bookmark view, a split
    /// log is no reason to refuse it (see [`crate::operation_indexing`]).
    /// Read-only use only; see [`Self::at_operation`].
    pub fn pin_immutable_read(&self, store: &Path, commits: &[&str]) -> Result<Self, String> {
        crate::operation_indexing(store, commits).map(|operation| self.at_operation(&operation))
    }

    /// The operation deadline as the cooperative check in-process merge work
    /// observes; [`super::MergeDeadline::NONE`] on an unbudgeted environment.
    pub fn merge_deadline(&self) -> super::MergeDeadline {
        self.operation_deadline
            .map_or(super::MergeDeadline::NONE, super::MergeDeadline::at)
    }

    /// Whether this environment runs one budgeted transaction, whose rollback
    /// is verified and whose unverified rollback leaves recovery coordinates.
    pub fn is_budgeted(&self) -> bool {
        self.operation_deadline.is_some()
    }

    pub(super) fn ledger(&self) -> std::sync::MutexGuard<'_, super::recovery::OperationLedger> {
        self.ledger
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Drain what this transaction's rollbacks could not verify, including a
    /// timed-out writer no rollback was attempted for. The caller persists it
    /// before releasing the store lock; an empty answer means every rollback
    /// in this transaction was verified (or none ran).
    pub fn take_recoveries(&self) -> Vec<super::recovery::RecoveryCoordinates> {
        self.ledger().take_recoveries()
    }

    /// Expire this transaction's cleanup allowance now, as if it had been
    /// spent: the real command boundary then refuses to spawn.
    #[cfg(test)]
    pub(crate) fn expire_cleanup_for_test(&self) {
        let _ = self.cleanup_deadline.set(Instant::now());
    }

    /// Record a killed writer as not proven gone, as the bounded reap does.
    #[cfg(test)]
    pub(crate) fn inject_survivor_for_test(
        &self,
        survivor: cairn_platform::process::SurvivingProcess,
    ) {
        self.ledger().survivors.push(survivor);
    }

    /// Whether a writer this transaction killed was not proven gone. While so,
    /// nothing else is spawned against the store through this environment.
    pub fn writer_may_survive(&self) -> bool {
        !self.ledger().survivors.is_empty()
    }

    /// Start a distinct transaction after a conflict was successfully rolled back.
    /// The caller must prove rollback and export completed, not merely started;
    /// this environment cannot establish that store-level fact. Never use this
    /// after a failed or timed-out transaction or an incomplete rollback.
    ///
    /// The successor shares the original absolute forward deadline and trace,
    /// but owns a new cleanup scope. Old transaction clones remain barred.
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
        // A rollback this transaction could not verify, or a writer it could
        // not prove gone, is a recovery fence, never a restored conflict.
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

    /// Completed subprocess phases for this operation, including rejected admission
    /// and cleanup. Clones share the trace; a new operation budget starts a new one.
    /// Unbudgeted environments do not accumulate an unbounded lifetime trace.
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
            // Outer transaction checks must agree with subprocess admission:
            // classification cannot fail at the minimum and leave a rewrite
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

    /// Clone with the operation's separate cleanup allowance. The first cleanup
    /// starts one shared deadline and ends forward execution on every existing
    /// clone; repeated or nested cleanup never renews it.
    /// Keep the store lock held through kill/reap, inspection, and rollback.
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

    pub(super) fn command_output(
        &self,
        command: &mut Command,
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
                    .output()
                    .map_err(|error| format!("{ctx}: {error}"))?
            } else if self.is_budgeted() {
                // A budgeted transaction's timeout starts its cleanup at the
                // kill, and the reap spends that same allowance: proving the
                // writer gone is the first step of the undo, not an extra
                // unbounded phase.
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

    /// Set the host's policy for repairing a checkout detached by an export.
    pub fn with_checkout_repair_policy(
        mut self,
        policy: crate::checkout::CheckoutRepairPolicy,
    ) -> Self {
        self.checkout_repair_policy = policy;
        self
    }

    /// Build an environment around an already-resolved binary.
    ///
    /// Callers that snapshot an executable must not consult `CAIRN_JJ_BIN` or
    /// PATH again: doing so would discard the snapshot and reopen the race this
    /// constructor is meant to close.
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

    /// Resolve the jj binary and the managed config path. Binary precedence:
    /// `CAIRN_JJ_BIN` (test/override) → the bundled sidecar path → PATH `jj`.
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
        // Only a successful metadata probe can identify a reusable verification.
        // Missing paths and failed executions must remain eligible for retry.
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

    /// Write the managed jj config once if absent (never clobbers user edits).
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

    /// A `jj` command rooted at `cwd`, wired for non-interactive use.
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

    /// The env a bare `jj` shell command needs to behave like a managed
    /// [`JjEnv::cmd`] invocation: the Cairn-managed config path and a
    /// non-interactive editor. Exactly the env `cmd` injects, so a bare `jj` run
    /// through the run tool is byte-identical to managed jj (same managed
    /// fallback identity, same non-interactive editor) instead of writing
    /// unpushable empty-committer commits. Ensures the managed config file exists
    /// first, mirroring `cmd`, so `JJ_CONFIG` never points at a missing file.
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

    /// The resolved real jj binary path (bundled sidecar, `CAIRN_JJ_BIN`
    /// override, or PATH `jj`). Exposed so the agent-shell env can point the
    /// intercept shim's `CAIRN_JJ_BIN` at the same binary managed jj runs.
    pub fn binary_path(&self) -> &str {
        &self.bin
    }

    /// Per-call author override as repeated global `--config user.{name,email}=…`
    /// args (placed before the subcommand). jj fixes a commit's author when its
    /// working-copy commit is created, so passing this on every seal keeps a
    /// workspace's sealed commits authored consistently.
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

    /// Run a jj command, returning raw stdout bytes or a contextual error.
    ///
    /// The untrimmed form, exposed for `jj file show`: file content's leading
    /// and trailing bytes are part of the file, and a merge that quietly rewrote
    /// them would be worse than no merge at all.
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

        let out = self.command_output(self.cmd(cwd).args(args), timeout, ctx)?;
        if !out.status.success() {
            return Err(format!(
                "{ctx} failed: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            ));
        }
        Ok(out.stdout)
    }

    /// Run a jj command, returning trimmed stdout or a contextual error.
    pub fn run(&self, cwd: &Path, args: &[&str], ctx: &str) -> Result<String, String> {
        let out = self.run_bytes(cwd, args, ctx)?;
        Ok(String::from_utf8_lossy(&out).trim().to_string())
    }

    /// Run a jj command, returning trimmed stdout AND trimmed stderr on success.
    ///
    /// Every other runner drops stderr on a zero exit, which is correct for the
    /// commands whose failures are exit codes. `jj git export` is not one of
    /// them: when a `refs/heads/*` ref moved outside jj, the export refuses that
    /// ref, reports it as `Warning: Failed to export some bookmarks: …` on
    /// stderr, and **exits 0**. The bookmark advances, the git ref does not, and
    /// nothing downstream can tell. Verified against jj 0.42. The export
    /// verifier reads that stderr so a silent freeze becomes a named,
    /// diagnosable event instead of a stale push.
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

/// Whether `dir` is a jj repo/workspace root (carries a `.jj`). The ground-truth
/// signal the commit barrier dispatches on.
pub fn is_jj_dir(dir: &Path) -> bool {
    dir.join(".jj").is_dir()
}

/// Read a file's bytes from `rev` without consulting or snapshotting the working
/// copy. `path` is a repo-relative path (or fileset expression understood by jj).
pub fn file_show(jj: &JjEnv, cwd: &Path, rev: &str, path: &str) -> Result<Vec<u8>, String> {
    jj.run_bytes(
        cwd,
        &["file", "show", "-r", rev, "--ignore-working-copy", path],
        "jj file show",
    )
}

/// List repo-relative files visible at `rev`, optionally scoped to `path`.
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

/// The shared jj store directory for a project, under the Cairn home. One store
/// per project repo, named from the repo basename plus a short hash of its
/// absolute path so distinct repos that share a basename never collide.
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

/// The repository every coordinate resolves against: the Cairn-managed store,
/// created on first use. There is no second answer — the user's checkout is
/// never a jj repo, so falling back to it only produces a raw jj error.
pub fn coordinate_repository(
    jj: &JjEnv,
    config_dir: &Path,
    project_repo: &Path,
) -> Result<PathBuf, String> {
    let store_dir = project_store_dir(config_dir, project_repo);
    ensure_store_initialized(jj, &store_dir, project_repo)?;
    Ok(store_dir)
}

/// Create the shared per-project jj store if absent: a Cairn-managed jj repo
/// whose git backend is the project's existing `.git`. The user's checkout is
/// never touched and sealed commits land in the project's object database.
pub fn ensure_project_store(
    jj: &JjEnv,
    store_dir: &Path,
    project_repo: &Path,
) -> Result<(), String> {
    let existed = is_jj_dir(store_dir);
    ensure_store_initialized(jj, store_dir, project_repo)?;
    // `jj git init` already imports on creation. Existing stores must sync again
    // so a base ref advanced in the backing Git repo resolves for the next job.
    if existed {
        import_git(jj, store_dir)?;
    }
    Ok(())
}

/// Create the shared per-project jj store if absent, WITHOUT importing.
///
/// Split out of [`ensure_project_store`] so a caller that owns its own import —
/// [`crate::jj::reconcile_tracked_bookmark`], which must import at a precise
/// point between a fetch and a bookmark comparison — can guarantee the store
/// exists without paying for a redundant import first.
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
        // `jj git init` imports every ref the checkout holds, the operator's
        // own fetches of a fork's upstream included, and cannot leave a remote
        // out; none of them is the store's until the upstream poll imports one.
        // A failure here is repaired by the poll's per-pass settle.
        #[cfg(any(test, feature = "test-utils"))]
        if FAIL_NEXT_INIT_FORGET.with(|fail| fail.replace(false)) {
            return Err("injected forget failure after jj git init".to_string());
        }
        super::export::forget_remote_bookmarks(jj, store_dir, READ_ONLY_REMOTE, None)?;
    }
    Ok(())
}

/// Import the backing git repo's refs and commits into the shared store, so a
/// base ref that advanced since the store was created resolves.
///
/// `--ignore-working-copy` for the same reason every other store operation
/// passes it: nothing here reads the store default workspace's `@`, and a store
/// whose default workspace went stale (the ordinary consequence of the
/// `--ignore-working-copy` writes everywhere else) would otherwise fail this
/// import outright — which is how a stale default workspace came to kill every
/// new child spawn. This was the ONLY jj invocation against the store that
/// omitted the flag.
///
/// Patient with `packed-refs.lock`, through the shared wrapper every runner-owned
/// ref transaction uses. This is job preparation, so losing the race for the
/// lock here kills the whole execution being prepared; the import itself is
/// idempotent, so repeating it costs nothing but time.
///
/// # No observation of origin walks a branch backwards
///
/// jj treats a tracked remote's move as authoritative and carries it onto the
/// local bookmark, so a fetch that received an advertisement lagging one of
/// this store's own pushes would move the branch backwards and hide the commits
/// it had moved past. That fetch may be Cairn's or the operator's: the backing
/// repository is the project checkout, and anyone's `git fetch` there writes
/// the same refs, at any moment, without the store lock.
///
/// So the import holds every tracked `<branch>@origin` to the value this store
/// last recorded for it, wherever origin's ref has moved to a strict ancestor of
/// that value. It does so twice: before importing, by restoring the git ref,
/// and after, by judging what the import actually recorded, because a fetch can
/// write the ref between the two. A regression found after the import is
/// restored and imported again, which also brings back any commit the first
/// import hid. Sideways and forward moves pass through untouched; integrating a
/// foreign rewrite is `converge_managed_branch_after_remote_rewrite`'s job.
///
/// Branches declared origin-authoritative (see
/// [`import_git_with_remote_authority`]) are exempt: origin is the sole
/// authority there, so a rewind of one is observed, not held off.
pub fn import_git(jj: &JjEnv, store_dir: &Path) -> Result<(), String> {
    super::packed_refs::with_packed_refs_patience_for(
        jj,
        super::PackedRefs::JjStore(store_dir),
        "jj git import",
        || import_holding_tracking_refs(jj, store_dir, None),
    )
}

/// [`import_git`] for a branch whose authority is origin: `branch`'s tracking
/// ref is imported wherever it now points, backwards included.
///
/// It also DECLARES `branch` origin-authoritative in the store, and every later
/// import, [`import_git`] included, honours that declaration. Without it, any
/// ordinary import that ran between a fetch of a legitimate rewind and this
/// branch's reconcile (job provisioning, say) would restore the old value and
/// erase the rewind before its reconcile ever saw it.
///
/// The exemption is named by the caller, never inferred, for the same reason
/// `reconcile_tracked_bookmark` must be handed a remote-authoritative branch:
/// moving a branch backwards is only correct where origin is the sole authority.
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
    )
}

/// Where a store records the branches origin is the sole authority for. Inside
/// `.jj`, beside jj's own state, because it is a fact about this store and
/// nothing in Cairn snapshots that directory.
fn origin_authority_file(store_dir: &Path) -> PathBuf {
    store_dir
        .join(".jj")
        .join("cairn-origin-authoritative-branches")
}

fn declared_origin_authority(store_dir: &Path) -> std::collections::BTreeSet<String> {
    std::fs::read_to_string(origin_authority_file(store_dir))
        .unwrap_or_default()
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn declare_origin_authority(store_dir: &Path, branch: &str) -> Result<(), String> {
    if branch.is_empty() || !is_jj_dir(store_dir) {
        return Ok(());
    }
    let mut declared = declared_origin_authority(store_dir);
    if !declared.insert(branch.to_string()) {
        return Ok(());
    }
    let path = origin_authority_file(store_dir);
    let staged = path.with_extension("tmp");
    let body = declared.into_iter().collect::<Vec<_>>().join("\n") + "\n";
    std::fs::write(&staged, body)
        .and_then(|()| std::fs::rename(&staged, &path))
        .map_err(|error| {
            format!(
                "declare `{branch}` origin-authoritative in {}: {error}",
                path.display()
            )
        })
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

/// Only this deadline-bound caller can publish. The worker owns immutable
/// candidate creation, never operation heads, even after the receiver goes away.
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
    /// Make the next general import on this thread fail right after `jj git
    /// import` published.
    pub static FAIL_NEXT_RESTORE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Make the next store creation on this thread fail right after `jj git
    /// init`, before it forgets the read-only remote's bookmarks.
    pub static FAIL_NEXT_INIT_FORGET: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn import_holding_tracking_refs(
    jj: &JjEnv,
    store_dir: &Path,
    origin_authoritative: Option<&str>,
) -> Result<(), String> {
    let import = || {
        if !jj.preserved_import_bookmarks.is_empty() {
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
        // `jj git import` cannot leave a remote out, and the backing checkout
        // is the operator's: their own `git fetch upstream` writes
        // `refs/remotes/upstream/*` there at any moment. So the read-only
        // remote's state is taken before the import and put back after it,
        // inside this same import, and the pin stops the import from tracking
        // anything of it meanwhile.
        //
        // Which bookmarks it may keep is recorded on disk first, and cleared
        // only once the restore succeeded: a restore that fails after the
        // import was published is completed by the next general import,
        // against that record, never against a snapshot that already holds
        // what the failed one let in.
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

    // Before: restore what the git refs say now, so the common case never
    // hides anything in the first place.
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

    // After: judge what jj actually recorded, since a fetch can write a ref
    // between the check above and jj reading it. Re-importing a restored ref is
    // a forward move to jj, which carries the bookmark forward again and makes
    // the commits the first import hid visible again.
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

/// Put `refs/remotes/origin/<branch>` back from `regressed` to `recorded`.
///
/// The recorded value is jj's `<branch>@origin`: what this store last pushed
/// there or last imported from there. A ref that is a strict ancestor of it is
/// origin claiming to have gone backwards past something this store already saw
/// it accept. The restore is a compare-and-swap against the regressed value, so
/// a concurrent writer is never overwritten; losing that race fails the import
/// rather than importing a ref nobody has checked.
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

/// Every tracked `<branch>@origin` the store has recorded, with its target.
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

/// `refs/remotes/origin/*` in the backing repository, keyed by branch name.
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

/// Where a fetch of origin's copy of a store-owned branch waits until the store
/// has judged it. Under `refs/cairn/`, which compaction already treats as a pin,
/// so the observed commit's objects survive the judgement. Its lifecycle is one
/// fetch-and-judge: [`crate::jj::fast_forward_branch_from_origin`] deletes it
/// whatever it answers, and a fetch that finds no such branch on origin deletes
/// any leftover. An observation is never a cache.
pub fn origin_observation_ref(branch: &str) -> String {
    format!("refs/cairn/origin-observed/{branch}")
}

/// Fetch origin's `branch` into [`origin_observation_ref`] and answer the commit
/// it names, or `Ok(None)` when origin has no such branch.
///
/// Never into `refs/remotes/origin/<branch>`. For a branch the store owns, that
/// tracking ref is what every import reads, and an import merges any move of it
/// into the local bookmark: a copy origin diverged from would turn the branch
/// into a conflicted name on the next import anyone ran. Parked here, nothing
/// imports it until [`crate::jj::fast_forward_branch_from_origin`] has decided
/// that it is a pure fast-forward.
///
/// Network I/O with no jj involvement, so callers run it outside the store lock
/// and inside the repository's fetch lock.
pub fn fetch_origin_observation(store_dir: &Path, branch: &str) -> Result<Option<String>, String> {
    let checkout = super::export::resolve_backing_checkout(store_dir).ok_or_else(|| {
        format!(
            "git fetch origin branch `{branch}`: no backing checkout resolved for {}",
            store_dir.display()
        )
    })?;
    let observation = origin_observation_ref(branch);
    let refspec = format!("+refs/heads/{branch}:{observation}");
    // An empty `--refmap` matters as much as the refspec: without it git also
    // makes its "opportunistic" update of `refs/remotes/origin/<branch>` from
    // the configured fetch mapping, which is precisely the write this avoids.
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

/// Where an upstream contribution's fork tip waits between the `adopt` act's
/// fetch and the import of the round's own agent bookmark. Keyed by the
/// `upstream_contributions` row, never by the PR's head branch: the foreign
/// branch name never becomes a ref of the store's, not even under
/// `refs/cairn/`. Under `refs/cairn/`, which compaction treats as a pin, so
/// the fetched objects survive until the import takes them.
pub fn contribution_observation_ref(contribution_id: &str) -> String {
    format!("refs/cairn/contribution-observed/{contribution_id}")
}

/// Fetch origin's `head_branch` (the PR's head branch on the fork) into
/// [`contribution_observation_ref`] and answer the commit it names, or
/// `Ok(None)` when origin has no such branch.
///
/// The same shape as [`fetch_origin_observation`], for a branch the store does
/// NOT own: no `refs/remotes/origin/<branch>`, no `<branch>@origin`, no jj
/// operation, no tags. Network I/O, so callers run it outside the store lock
/// and inside the repository's fetch lock.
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

/// The one refspec [`fetch_contribution_observation`] fetches. The `+` forces
/// only the private observation ref, which each adoption overwrites; nothing
/// pushed ever carries it. A branch name that could address anything but one
/// branch is refused.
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

/// Delete [`contribution_observation_ref`]; deleting an absent ref is success.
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

/// How long a fetch that outlived its deadline may take to prove its process
/// group is gone before the call returns anyway.
const FETCH_REAP_GRACE: Duration = Duration::from_secs(5);

/// Fetch `branch` of a remote other than origin into its plain Git
/// remote-tracking ref, `refs/remotes/<remote>/<branch>`, and answer the commit
/// it names, or `Ok(None)` when the remote has no such branch. A leftover
/// tracking ref is then left alone: the backing checkout is the operator's, and
/// the store forgets the bookmark on its own side
/// ([`crate::jj::forget_remote_bookmarks`]).
///
/// Git only: no jj operation is recorded, so callers run it outside the store
/// lock, inside the repository's fetch lock, and then import the ref under the
/// store lock with [`crate::jj::import_remote_bookmark`]. `jj git fetch` would
/// be an operation-log mutation and so would need the store lock across network
/// I/O.
///
/// The child is killed and reaped at `timeout`, so a hung remote never holds the
/// fetch lock past it.
///
/// Refuses origin. Origin's copy of a branch the store owns must never be
/// written to its tracking ref directly, because every import reads that ref
/// and merges any move of it into the local bookmark; origin is fetched by
/// [`fetch_origin_observation`] instead.
///
/// Only the named branch, and never `--prune`: a prune deletes every tracking
/// ref the advertisement leaves out, and an advertisement lagging one of this
/// store's own pushes would then delete or conflict that branch on the next
/// import. Tracking refs of finished branches are retired by the ref-store
/// maintenance instead (`retire_remote_tracking_refs`; cairn/5235).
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
    // An empty `--refmap` keeps git to exactly this refspec, with no
    // "opportunistic" update of the remote's configured fetch mapping.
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

/// Wrap a repo-relative path as a jj fileset string literal so paths containing
/// fileset metacharacters — `(` `)` `|` `&` `~` `:`, whitespace, etc. (e.g. a
/// Next.js `(app)` route-group directory) — are matched literally instead of
/// being parsed as a fileset expression. jj positional path arguments to
/// `commit`/`squash`/`file untrack` are fileset expressions, not literal paths,
/// so an unquoted `(app)` is read as a grouping operator and the parse fails.
/// jj double-quoted strings use backslash escaping, so `\` and `"` are escaped.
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

        // The bound must outlast the script's own startup,
        // not merely be short: at 500ms a loaded machine loses the race, the
        // deadline fires before `exit 0` runs, and the SIGKILL to the process
        // group reaps the backgrounded sleep as well — so the pipes close, the
        // reader joins cleanly, and the error is the TIMEOUT rather than the
        // pipe-shutdown bound this test exists to cover. Observed failing 2 of 5
        // runs. Three seconds is still far below the script's 30s sleep, so the
        // assertion is exactly as sharp; the elapsed bound covers that timeout
        // plus the 2s reader join with room for a loaded machine.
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

            // A different length invalidates the positive entry without relying
            // on filesystem timestamp resolution.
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
        // Command construction resolves the login-shell PATH once per process;
        // that cold probe must not consume the cleanup window under test.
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
