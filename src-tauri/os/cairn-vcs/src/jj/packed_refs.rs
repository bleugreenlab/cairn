//! The one place Cairn is patient with `packed-refs.lock`.
//!
//! Every runner-owned ref transaction against a project's shared Git repository
//! contends for a single `packed-refs.lock`: `jj git import` when a job is
//! prepared, `jj git export` when a logical head publishes, the `git update-ref`
//! pair that publishes and retires a sealed check commit's reference, and the
//! ref that names a straddled delta. gix waits about a second for that lock and
//! then fails the whole operation, and each of those failures costs an agent
//! something it cannot recover on its own: a cleanly applied patch rolled back,
//! a computed verdict discarded, a job preparation killed outright.
//!
//! The remedy is one policy applied at every one of those sites. Wait out
//! ordinary contention — a routine `git` writer holds the lock for milliseconds,
//! and the only cost of waiting is latency. Then, and only when the lock has
//! outlived the whole wait AND `lsof` proves that no live process holds it,
//! remove it exactly once and try again.
//!
//! The proof matters more than the removal. Deleting a live writer's lock is
//! how a ref store gets corrupted, so the proof and the identity-revalidated
//! removal live in one place, [`cairn_common::lock_proof`], shared with every
//! other caller that removes an abandoned Git lock. This module is the patience
//! policy around that proof, and the one place every ref transaction routes
//! through; it keeps no copy of the proof itself.

use cairn_common::lock_proof::{self, LOCK_WAIT};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// Gap between attempts. gix's own internal wait is about a second, so a caller
/// that is going to win the race usually does so within the first few attempts.
const RETRY_DELAY: Duration = Duration::from_millis(250);

// A fresh listing should settle a pack/prune race immediately. Do not spend
// the full lock budget on a persistently disappearing loose reference.
const VANISHED_REF_MAX_ATTEMPTS: u32 = 4;

/// gix's loose-ref iterator names the file before opening it. pack-refs and
/// fetch --prune can unlink it in between. Require the read context and its
/// own NotFound cause together, not an unrelated missing file in the chain.
fn vanished_ref_error(error: &str) -> bool {
    error.lines().any(|line| {
        let Some((_, read)) = line.split_once("ref file ") else {
            return false;
        };
        let Some((_, cause)) = read.split_once(" could not be read in full: ") else {
            return false;
        };
        cause.starts_with("No such file or directory (os error 2)")
            || cause.starts_with("The system cannot find the file specified. (os error 2)")
            || cause.starts_with("The system cannot find the path specified. (os error 3)")
    })
}

fn ref_store_contention(error: &str) -> bool {
    packed_refs_lock_error(error) || vanished_ref_error(error)
}

/// How long into the wait the lock is first probed for abandonment. A routine
/// writer holds `packed-refs.lock` for milliseconds, and a slow one holds it
/// open, which `lsof` sees; a lock five seconds old that nobody holds open is
/// already proven abandoned, and waiting out the rest of [`LOCK_WAIT`] before
/// removing it only spends that time inside whatever store lock the caller
/// holds.
const STALE_PROBE_AFTER: Duration = Duration::from_secs(5);

/// Where the contended `packed-refs.lock` lives, named the way each caller
/// already knows its repository.
#[derive(Clone, Copy)]
pub enum PackedRefs<'a> {
    /// A jj store or workspace directory. The lock belongs to the ordinary Git
    /// checkout backing it, reached through the store's `git_target`.
    JjStore(&'a Path),
    /// An ordinary Git working directory, or a linked worktree of one.
    Checkout(&'a Path),
}

impl PackedRefs<'_> {
    /// The lock file this scope contends for, or `None` when the topology does
    /// not resolve one — a store with no backing checkout, an unreadable
    /// worktree pointer. An unresolvable scope is simply never healed, and the
    /// caller's own error is what surfaces.
    fn lock_path(self) -> Option<PathBuf> {
        let checkout = match self {
            Self::JjStore(dir) => super::export::resolve_backing_checkout(dir)?,
            Self::Checkout(dir) => dir.to_path_buf(),
        };
        Some(git_common_dir(&checkout)?.join("packed-refs.lock"))
    }
}

/// A [`PackedRefs`] that owns its directory, so the patience holding it can
/// move onto the blocking pool for a recovery decision and come back.
enum OwnedScope {
    JjStore(PathBuf),
    Checkout(PathBuf),
}

impl OwnedScope {
    fn new(scope: PackedRefs<'_>) -> Self {
        match scope {
            PackedRefs::JjStore(dir) => Self::JjStore(dir.to_path_buf()),
            PackedRefs::Checkout(dir) => Self::Checkout(dir.to_path_buf()),
        }
    }

    fn borrowed(&self) -> PackedRefs<'_> {
        match self {
            Self::JjStore(dir) => PackedRefs::JjStore(dir),
            Self::Checkout(dir) => PackedRefs::Checkout(dir),
        }
    }
}

/// The directory holding `packed-refs` for `checkout`: its `.git` directory in
/// the ordinary case, the shared common directory when `checkout` is a linked
/// worktree (whose `.git` is a file pointing into `<common>/worktrees/<name>`),
/// or the directory itself when it is a bare repository.
///
/// Resolved by reading rather than by spawning `git rev-parse`: this runs on the
/// healing path, whose whole premise is that the repository's ref store is
/// already contended.
pub(crate) fn git_common_dir(checkout: &Path) -> Option<PathBuf> {
    let dot_git = checkout.join(".git");
    if dot_git.is_dir() {
        return Some(dot_git);
    }
    if dot_git.is_file() {
        let pointer = std::fs::read_to_string(&dot_git).ok()?;
        let target = PathBuf::from(pointer.trim().strip_prefix("gitdir:")?.trim());
        let target = if target.is_absolute() {
            target
        } else {
            checkout.join(target)
        };
        // A linked worktree's private directory is `<common>/worktrees/<name>`,
        // and `packed-refs` is shared across every worktree, so the lock lives
        // two levels up rather than beside HEAD.
        if target.parent().and_then(Path::file_name) == Some(std::ffi::OsStr::new("worktrees")) {
            return target.parent()?.parent().map(Path::to_path_buf);
        }
        return Some(target);
    }
    checkout
        .join("HEAD")
        .is_file()
        .then(|| checkout.to_path_buf())
}

/// Whether an error lost the race for `packed-refs.lock`. Public to the crate
/// because contention does not always arrive as an error: `jj git export`
/// reports a refused ref on stderr and still exits 0, so its caller has to
/// recognize the same phrasing in a "successful" run and hand it back as the
/// failure it is.
pub(crate) use cairn_common::lock_proof::packed_refs_lock_error;

/// The leading words of the line a give-up appends to diagnose the lock as it
/// stood when patience ran out. Stable on purpose: the reconcile classifier
/// keys its `ref_lock_contention` and `ref_lock_stale` kinds on them.
pub(crate) const CONTENTION_DIAGNOSIS: &str = "packed-refs lock: contention";
pub(crate) const STALE_DIAGNOSIS: &str = "packed-refs lock: stale";

/// One line saying what the lock looked like when patience gave up, so a
/// reader can tell a busy ref store from an abandoned lock without gathering
/// it by hand. `refusal` is why a proven-stale removal did not happen, when it
/// was attempted and declined.
fn give_up_diagnosis(scope: PackedRefs<'_>, refusal: Option<&str>) -> String {
    let waited = LOCK_WAIT.as_secs();
    let burst = |what: &str| {
        format!(
            "{CONTENTION_DIAGNOSIS} — {what} at give-up; lost the race to a burst of writers for \
             {waited}s"
        )
    };
    let Some(lock) = scope.lock_path() else {
        return burst("no resolvable lock path");
    };
    let Ok(metadata) = lock.metadata() else {
        return burst("no lock");
    };
    let old = lock_proof::lock_age(&metadata, &lock).is_ok_and(|age| age >= LOCK_WAIT);
    let stale = |reason: &str| {
        format!(
            "{STALE_DIAGNOSIS} — older than {waited}s with no live holder, not removed: {reason}"
        )
    };
    match lock_proof::lock_holder(&lock) {
        Ok(Some(holder)) => format!(
            "{CONTENTION_DIAGNOSIS} — held by live process {} ({}) after {waited}s",
            holder.pid, holder.command
        ),
        Ok(None) if old => stale(refusal.unwrap_or(
            "it outlived the wait only after removal was considered; the next attempt removes it",
        )),
        Ok(None) => burst("a fresh lock with no live holder"),
        Err(reason) if old => stale(refusal.unwrap_or(&reason)),
        Err(reason) => burst(&format!(
            "a fresh lock whose holder could not be read ({reason})"
        )),
    }
}

/// Remove a lock that has been proven abandoned, and say so in the log with the
/// detail an operator would otherwise gather by hand: which lock, how long it
/// was waited out, and that `lsof` found no holder.
fn heal_stale_lock(
    scope: PackedRefs<'_>,
    ctx: &str,
    stale_after: Duration,
) -> Result<bool, String> {
    let Some(lock) = scope.lock_path() else {
        return Ok(false);
    };
    let Some(identity) = lock_proof::prove_abandoned(&lock, stale_after)? else {
        return Ok(false);
    };
    if !lock_proof::remove_proven(&lock, identity)? {
        return Err(format!(
            "refused to remove {} because the lock was replaced after stale-lock proof",
            lock.display()
        ));
    }
    log::warn!(
        "{ctx}: removed proven-stale packed-refs lock {} after waiting {:.1}s; lsof found no live holder",
        lock.display(),
        stale_after.as_secs_f64()
    );
    Ok(true)
}

thread_local! {
    /// Contention this thread has waited out since [`take_packed_refs_waited`]
    /// last read it.
    static WAITED: std::cell::Cell<Duration> = const { std::cell::Cell::new(Duration::ZERO) };
}

/// The `packed-refs.lock` contention this thread has spent inside
/// [`with_packed_refs_patience`] since the last call, resetting it to zero.
///
/// Per thread because patience is blocking and runs where its caller runs: a
/// caller that times a phase reads this on the same thread, after the phase's
/// work, to attribute the wait to that phase. The async variant is not counted,
/// because a task can resume on a different thread from the one it began on.
pub fn take_packed_refs_waited() -> Duration {
    WAITED.with(|waited| waited.replace(Duration::ZERO))
}

fn record_waited(contended: Duration) {
    if !contended.is_zero() {
        WAITED.with(|waited| waited.set(waited.get() + contended));
    }
}

/// What to do after an attempt failed on lock contention.
enum Recovery {
    /// Ordinary contention, still inside the wait: sleep, then try again.
    Wait(Duration),
    /// A proven-stale lock was just removed: try again immediately.
    RetryNow,
}

/// The policy itself, held apart from how a caller sleeps so that the blocking
/// and async wrappers share one decision procedure rather than two copies of it.
struct Patience {
    scope: OwnedScope,
    ctx: String,
    started: Instant,
    attempts: u32,
    contention_ended: Option<Instant>,
    operation_deadline: Option<Instant>,
    healed: bool,
    /// Whether the early abandonment probe has run.
    probed: bool,
}

impl Patience {
    fn new(scope: PackedRefs<'_>, ctx: &str) -> Self {
        let started = Instant::now();
        Self {
            scope: OwnedScope::new(scope),
            ctx: ctx.to_string(),
            started,
            attempts: 0,
            contention_ended: None,
            operation_deadline: None,
            healed: false,
            probed: false,
        }
    }

    fn attempting(&mut self) {
        if self.contention_ended.is_some() {
            self.contention_ended = Some(Instant::now());
        }
        self.attempts += 1;
    }

    /// Only confirmed lock failures and the waits following them are contention.
    /// An unrelated failed attempt (including a killed command) is not lock time.
    fn contended(&self) -> Duration {
        self.contention_ended
            .map(|ended| ended.duration_since(self.started))
            .unwrap_or_default()
    }

    fn settled(&self) {
        if self.attempts > 1 {
            log::info!(
                "{}: succeeded after {} attempts and {:.1}s of packed-refs lock contention",
                self.ctx,
                self.attempts,
                self.started.elapsed().as_secs_f64()
            );
        }
    }

    /// Decide what a failed attempt earns. An error that is not lock contention
    /// surfaces untouched, and so does a contention error the wait and a single
    /// healing attempt could not clear — patience never converts a real failure
    /// into a different one.
    fn recover(&mut self, error: String) -> Result<Recovery, String> {
        if !ref_store_contention(&error) {
            return Err(error);
        }
        self.contention_ended = Some(Instant::now());
        if vanished_ref_error(&error) {
            // A vanished loose ref says nothing about lock abandonment. Never
            // probe or remove a lock on the strength of this error.
            if self.attempts >= VANISHED_REF_MAX_ATTEMPTS || self.started.elapsed() >= LOCK_WAIT {
                return Err(error);
            }
            let remaining = self
                .operation_deadline
                .map(|deadline| deadline.saturating_duration_since(Instant::now()))
                .unwrap_or(RETRY_DELAY);
            if remaining.is_zero() {
                return Err(format!(
                    "{} timed out: operation budget exhausted",
                    self.ctx
                ));
            }
            return Ok(Recovery::Wait(RETRY_DELAY.min(remaining)));
        }
        if let Some(deadline) = self.operation_deadline {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(format!(
                    "{} timed out: operation budget exhausted",
                    self.ctx
                ));
            }
            // The shared stale-lock proof invokes lsof without a timeout. A
            // deadline-bound caller waits only; unbudgeted maintenance owns
            // abandonment proof and removal, never a background lock holder.
            return Ok(Recovery::Wait(RETRY_DELAY.min(remaining)));
        }
        // One early probe, held to the same proof as the final one: older than
        // the probe bound and held open by no live process. A lock it cannot
        // prove abandoned is simply waited on, and the final probe at the end
        // of the wait still decides.
        if !self.probed && self.started.elapsed() >= STALE_PROBE_AFTER {
            self.probed = true;
            match heal_stale_lock(self.scope.borrowed(), &self.ctx, STALE_PROBE_AFTER) {
                Ok(true) => {
                    self.healed = true;
                    return Ok(Recovery::RetryNow);
                }
                Ok(false) => {}
                Err(proof_error) => log::debug!(
                    "{}: early stale-lock probe declined: {proof_error}",
                    self.ctx
                ),
            }
        }
        if self.started.elapsed() < LOCK_WAIT {
            log::warn!(
                "{}: attempt {} hit packed-refs lock contention; retrying",
                self.ctx,
                self.attempts
            );
            return Ok(Recovery::Wait(RETRY_DELAY));
        }
        // Healing is attempted at most once per operation. A second stale lock
        // inside the same call means a live writer is minting them, which is
        // exactly the case where removal must stop rather than escalate.
        if self.healed {
            return Err(self.give_up(error, None));
        }
        self.healed = true;
        match heal_stale_lock(self.scope.borrowed(), &self.ctx, LOCK_WAIT) {
            Ok(true) => Ok(Recovery::RetryNow),
            Ok(false) => Err(self.give_up(error, None)),
            Err(proof_error) => Err(self.give_up(
                format!("{error}\nStale-lock recovery refused: {proof_error}"),
                Some(&proof_error),
            )),
        }
    }

    /// The contention error, unchanged, plus one line diagnosing the lock as
    /// it stands now: a live holder, a burst of writers, or a stale lock that
    /// could not be removed.
    fn give_up(&self, error: String, refusal: Option<&str>) -> String {
        let diagnosis = give_up_diagnosis(self.scope.borrowed(), refusal);
        log::warn!(
            "{}: gave up after {} attempts and {:.1}s: {diagnosis}",
            self.ctx,
            self.attempts,
            self.started.elapsed().as_secs_f64()
        );
        format!("{error}\n{diagnosis}")
    }
}

/// Run `op`, waiting out `packed-refs.lock` contention and healing a lock proven
/// abandoned. Blocking; for a caller already inside an async task, use
/// [`with_packed_refs_patience_async`], which sleeps without holding a runtime
/// worker.
///
/// `op` must be safe to repeat: every caller here either writes a ref
/// idempotently or verifies afterwards that the ref landed.
pub fn with_packed_refs_patience<T>(
    scope: PackedRefs<'_>,
    ctx: &str,
    op: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    run_with_patience(Patience::new(scope, ctx), op)
}

/// Store work and its retry sleeps share the same deadline. Budgeted callers
/// never start the unbounded external stale-lock proof.
pub(crate) fn with_packed_refs_patience_for<T>(
    jj: &super::JjEnv,
    scope: PackedRefs<'_>,
    ctx: &str,
    op: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    let mut patience = Patience::new(scope, ctx);
    patience.operation_deadline = jj.operation_deadline;
    run_with_patience(patience, op)
}

fn run_with_patience<T>(
    mut patience: Patience,
    mut op: impl FnMut() -> Result<T, String>,
) -> Result<T, String> {
    let result = loop {
        patience.attempting();
        match op() {
            Ok(value) => {
                patience.settled();
                break Ok(value);
            }
            Err(error) => match patience.recover(error) {
                Ok(Recovery::Wait(delay)) => std::thread::sleep(delay),
                Ok(Recovery::RetryNow) => {}
                Err(error) => break Err(error),
            },
        }
    };
    record_waited(patience.contended());
    result
}

/// [`with_packed_refs_patience`] for an async caller.
///
/// Each attempt of `op` (a `git` or `jj` subprocess) and each recovery
/// decision (which may run `lsof` and remove a lock) runs on the blocking pool,
/// one hop at a time, while the waits between attempts sleep on the runtime.
/// A contended ref write therefore holds a blocking thread only while a process
/// is actually running, never for the seconds of patience around it, and never
/// stalls an async worker.
pub async fn with_packed_refs_patience_async<T, F>(
    scope: PackedRefs<'_>,
    ctx: &str,
    mut op: F,
) -> Result<T, String>
where
    T: Send + 'static,
    F: FnMut() -> Result<T, String> + Send + 'static,
{
    let joined = |error: tokio::task::JoinError| format!("{ctx}: blocking task failed: {error}");
    let mut patience = Patience::new(scope, ctx);
    loop {
        patience.attempting();
        let (returned, outcome) = tokio::task::spawn_blocking(move || {
            let outcome = op();
            (op, outcome)
        })
        .await
        .map_err(joined)?;
        op = returned;
        let error = match outcome {
            Ok(value) => {
                patience.settled();
                return Ok(value);
            }
            Err(error) => error,
        };
        let (returned, recovery) = tokio::task::spawn_blocking(move || {
            let recovery = patience.recover(error);
            (patience, recovery)
        })
        .await
        .map_err(joined)?;
        patience = returned;
        match recovery? {
            Recovery::Wait(delay) => tokio::time::sleep(delay).await,
            Recovery::RetryNow => {}
        }
    }
}

/// Run one repeatable `jj` rewrite against the shared store, patient with
/// `packed-refs.lock`.
///
/// For a single `--ignore-working-copy` command against the store, run under
/// the per-store lock, and nothing else. A workspace command snapshots its
/// working copy as an operation of its own, so a repeat is not the same
/// command; `jj git export` has its own leg with its own verification.
///
/// Repeating is safe because a rewrite that loses the lock fails inside its
/// commit write, before the transaction commits (pinned by
/// `a_rewrite_that_loses_the_packed_refs_lock_commits_no_operation`). The
/// guard here does not trust that premise blindly: it compares the operation
/// head after each lost attempt with the one captured before the first. If it
/// moved, the attempt committed and then failed, so the store is restored to
/// the captured operation — exact, because under the per-store lock every
/// local-view operation since is this call's own — before the command repeats.
pub(crate) fn run_store_rewrite(
    jj: &super::JjEnv,
    store: &Path,
    args: &[&str],
    ctx: &str,
) -> Result<String, String> {
    let pre_op = super::operation_id(jj, store)?;
    with_packed_refs_patience_for(jj, PackedRefs::JjStore(store), ctx, || {
        let error = match jj.run(store, args, ctx) {
            Ok(output) => return Ok(output),
            Err(error) => error,
        };
        let timed_out = super::is_jj_timeout_error(&error);
        if !ref_store_contention(&error) && !timed_out {
            return Err(error);
        }
        let failure = defuse_lock_phrasing(&error);
        // A killed process may already have committed its transaction. Inspect
        // and undo under the caller's store lock, never with the spent deadline.
        let now = super::operation_id(jj, store)
            .or_else(|read| {
                if super::is_jj_timeout_error(&read) {
                    super::operation_id(&jj.cleanup_env(), store)
                } else {
                    Err(read)
                }
            })
            .map_err(|read| {
                unrepeatable_rewrite(
                    ctx,
                    &format!(
                        "{failure}; the operation head could not be re-read to prove the attempt \
                     committed nothing ({})",
                        defuse_lock_phrasing(&read)
                    ),
                )
            })?;
        if now == pre_op {
            return Err(error);
        }
        log::warn!(
            "{ctx}: a failed attempt still committed operation {now}; \
             restoring {pre_op} before returning or retrying"
        );
        super::restore_operation(&jj.cleanup_env(), store, &pre_op).map_err(|restore| {
            log::error!(
                "{ctx}: restoring {pre_op} after a committed lost-lock attempt failed: {restore}"
            );
            unrepeatable_rewrite(
                ctx,
                &format!(
                    "{failure}; it committed operation {now} before failing, and restoring {pre_op} also \
                     failed ({}). The store may hold that partial operation",
                    defuse_lock_phrasing(&restore)
                ),
            )
        })?;
        if jj.operation_deadline.is_some() {
            // Cleanup consumed the operation's one undo allowance. Do not feed
            // a committed-and-restored attempt back into the forward retry loop.
            return Err(format!(
                "{ctx} timed out: operation budget exhausted after rewrite rollback: {failure}"
            ));
        }
        Err(error)
    })
}

/// The refusal for a lost-lock attempt that cannot safely be repeated. Its
/// text must never read as contention, or patience would repeat exactly what
/// it refuses to repeat and the classifier would file it as routine.
fn unrepeatable_rewrite(ctx: &str, why: &str) -> String {
    super::rollback_incomplete(&format!(
        "{ctx}: rewrite failed and was not repeated, because {why}."
    ))
}

#[cfg(test)]
type StepHook = Box<dyn FnOnce()>;

#[cfg(test)]
thread_local! {
    static STEP_HOOKS: std::cell::RefCell<Vec<(&'static str, StepHook)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Test-only fault injection: run `hook` the next time this thread reaches
/// `step`. It is how a test takes the lock at an exact later stage of a
/// rewrite sequence rather than only before the first command.
#[cfg(test)]
pub(crate) fn at_step(step: &'static str, hook: impl FnOnce() + 'static) {
    STEP_HOOKS.with(|hooks| hooks.borrow_mut().push((step, Box::new(hook))));
}

/// A named point in a store rewrite sequence. Does nothing outside tests.
pub(crate) fn reached_step(step: &str) {
    #[cfg(test)]
    {
        let hook = STEP_HOOKS.with(|hooks| {
            let mut hooks = hooks.borrow_mut();
            let index = hooks.iter().position(|(name, _)| *name == step)?;
            Some(hooks.remove(index).1)
        });
        if let Some(hook) = hook {
            hook();
        }
    }
    #[cfg(not(test))]
    let _ = step;
}

/// Quote an error inside [`unrepeatable_rewrite`] without carrying the lock
/// phrasing [`packed_refs_lock_error`] keys on. The verbatim text goes to the
/// log at the call site.
fn defuse_lock_phrasing(error: &str) -> String {
    if ref_store_contention(error) {
        "it too encountered ref-store contention; the full error is in the log".to_string()
    } else {
        error.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tempfile::TempDir;

    #[test]
    fn packed_refs_contention_is_classified_narrowly() {
        assert!(packed_refs_lock_error(
            "The lock for '/repo/.git/packed-refs.lock' could not be obtained"
        ));
    }

    /// Healing declines a lock it could not prove abandoned, and removes the
    /// same lock once its holder goes away. The proof itself is pinned in
    /// `cairn_common::lock_proof`; this pins that the healer defers to it.
    #[cfg(unix)]
    #[test]
    fn healing_declines_a_lock_a_live_process_holds_open() {
        let (_temp, checkout, lock) = checkout_with_lock();
        std::fs::write(&lock, "held by a live writer\n").unwrap();
        let held = std::fs::File::open(&lock).unwrap();
        assert!(
            !heal_stale_lock(PackedRefs::Checkout(&checkout), "unit test", Duration::ZERO).unwrap(),
            "healing must decline a lock it could not prove abandoned"
        );
        assert!(
            lock.exists(),
            "the held lock must survive the healing attempt"
        );

        drop(held);
        assert!(
            heal_stale_lock(PackedRefs::Checkout(&checkout), "unit test", Duration::ZERO).unwrap()
        );
        assert!(!lock.exists(), "a proven-abandoned lock is removed");
    }

    /// A checkout's lock lives in `.git`; a linked worktree shares the common
    /// directory's one `packed-refs`, two levels above its private directory.
    #[test]
    fn a_linked_worktree_resolves_the_shared_common_directory() {
        let temp = TempDir::new().unwrap();
        let main = temp.path().join("main");
        std::fs::create_dir_all(main.join(".git").join("worktrees").join("slot")).unwrap();
        let slot = temp.path().join("slot");
        std::fs::create_dir_all(&slot).unwrap();
        std::fs::write(
            slot.join(".git"),
            format!(
                "gitdir: {}\n",
                main.join(".git").join("worktrees").join("slot").display()
            ),
        )
        .unwrap();

        assert_eq!(
            PackedRefs::Checkout(&slot).lock_path().unwrap(),
            main.join(".git").join("packed-refs.lock")
        );
    }

    #[test]
    fn a_non_contention_error_is_never_retried() {
        let temp = TempDir::new().unwrap();
        let _ = take_packed_refs_waited();
        let attempts = AtomicU32::new(0);
        let error =
            with_packed_refs_patience::<()>(PackedRefs::Checkout(temp.path()), "unit test", || {
                attempts.fetch_add(1, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                Err("Revision main does not exist".to_string())
            })
            .unwrap_err();
        assert_eq!(error, "Revision main does not exist");
        assert!(
            take_packed_refs_waited().is_zero(),
            "an unrelated failure is not packed-refs contention"
        );
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn contention_that_clears_is_waited_out() {
        let temp = TempDir::new().unwrap();
        let attempts = AtomicU32::new(0);
        with_packed_refs_patience(PackedRefs::Checkout(temp.path()), "unit test", || {
            if attempts.fetch_add(1, Ordering::SeqCst) < 3 {
                return Err("The lock for the packed-ref file could not be obtained".to_string());
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 4);
        assert!(
            take_packed_refs_waited() >= RETRY_DELAY * 3,
            "three lost attempts are attributed to this thread"
        );
        assert!(take_packed_refs_waited().is_zero(), "reading resets it");
    }

    fn vanished_ref() -> String {
        "jj git import failed: Failed to import refs: The ref file \"/repo/.git/refs/remotes/origin/pr/677\" could not be read in full: No such file or directory (os error 2)".to_string()
    }

    #[test]
    fn a_vanished_ref_that_clears_is_waited_out() {
        let temp = TempDir::new().unwrap();
        let _ = take_packed_refs_waited();
        let mut attempts = 0;
        with_packed_refs_patience(PackedRefs::Checkout(temp.path()), "unit test", || {
            attempts += 1;
            if attempts == 1 {
                Err(vanished_ref())
            } else {
                Ok(())
            }
        })
        .unwrap();
        assert_eq!(attempts, 2);
        assert!(take_packed_refs_waited() >= RETRY_DELAY);
    }

    #[test]
    fn vanished_ref_classification_requires_a_missing_ref_read() {
        for cause in ["Permission denied (os error 13)", "Invalid data"] {
            let error = vanished_ref().replace("No such file or directory (os error 2)", cause);
            assert!(!vanished_ref_error(&error), "{error}");
            let temp = TempDir::new().unwrap();
            let mut attempts = 0;
            assert_eq!(
                with_packed_refs_patience::<()>(
                    PackedRefs::Checkout(temp.path()),
                    "unit test",
                    || {
                        attempts += 1;
                        Err(error.clone())
                    }
                )
                .unwrap_err(),
                error
            );
            assert_eq!(attempts, 1);
        }
        assert!(!vanished_ref_error(
            "object file missing: No such file or directory (os error 2)"
        ));
        assert!(!vanished_ref_error(&vanished_ref().replace(
            "No such file or directory (os error 2)",
            "Permission denied (os error 13)\nother file: No such file or directory (os error 2)"
        )));
        for cause in [
            "The system cannot find the file specified. (os error 2)",
            "The system cannot find the path specified. (os error 3)",
        ] {
            assert!(vanished_ref_error(
                &vanished_ref().replace("No such file or directory (os error 2)", cause)
            ));
        }
    }

    #[test]
    fn persistent_vanished_refs_are_bounded_without_healing() {
        let (_temp, checkout, lock) = checkout_with_lock();
        std::fs::write(&lock, "not evidence of abandonment").unwrap();
        let mut patience = Patience::new(PackedRefs::Checkout(&checkout), "unit test");
        patience.started = Instant::now() - STALE_PROBE_AFTER;
        for _ in 1..VANISHED_REF_MAX_ATTEMPTS {
            patience.attempting();
            assert!(matches!(
                patience.recover(vanished_ref()),
                Ok(Recovery::Wait(_))
            ));
        }
        patience.attempting();
        assert_eq!(
            patience.recover(vanished_ref()).err().unwrap(),
            vanished_ref()
        );
        assert!(!patience.probed);
        assert!(!patience.healed);
        assert!(lock.exists());
        assert!(!ref_store_contention(&unrepeatable_rewrite(
            "rewrite",
            &defuse_lock_phrasing(&vanished_ref())
        )));
    }

    #[test]
    fn an_uncontended_call_records_no_wait() {
        let temp = TempDir::new().unwrap();
        let _ = take_packed_refs_waited();
        with_packed_refs_patience(PackedRefs::Checkout(temp.path()), "unit test", || Ok(()))
            .unwrap();
        assert!(take_packed_refs_waited().is_zero());
    }

    fn age_lock(lock: &Path, seconds: u64) {
        std::fs::File::options()
            .write(true)
            .open(lock)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(seconds))
            .unwrap();
    }

    fn contention() -> String {
        "The lock for the packed-ref file could not be obtained".to_string()
    }

    /// Five seconds into the wait, a lock that old with no live holder is
    /// removed then, rather than after the full thirty.
    #[cfg(unix)]
    #[test]
    fn an_abandoned_lock_is_removed_at_the_early_probe() {
        let (_temp, checkout, lock) = checkout_with_lock();
        std::fs::write(&lock, "abandoned\n").unwrap();
        age_lock(&lock, 6);
        let mut patience = Patience::new(PackedRefs::Checkout(&checkout), "unit test");
        patience.started = Instant::now() - STALE_PROBE_AFTER;
        patience.attempting();
        assert!(matches!(
            patience.recover(contention()),
            Ok(Recovery::RetryNow)
        ));
        assert!(!lock.exists(), "the proven-abandoned lock is gone");
    }

    /// The early probe never removes a lock a live process holds open,
    /// however old it looks; the caller keeps waiting.
    #[cfg(unix)]
    #[test]
    fn the_early_probe_never_removes_a_held_lock() {
        let (_temp, checkout, lock) = checkout_with_lock();
        std::fs::write(&lock, "held\n").unwrap();
        age_lock(&lock, 60);
        let held = std::fs::File::open(&lock).unwrap();
        let mut patience = Patience::new(PackedRefs::Checkout(&checkout), "unit test");
        patience.started = Instant::now() - STALE_PROBE_AFTER;
        patience.attempting();
        assert!(matches!(
            patience.recover(contention()),
            Ok(Recovery::Wait(_))
        ));
        assert!(lock.exists());
        assert!(
            !patience.healed,
            "the final probe at the end of the wait still runs"
        );
        drop(held);
    }

    /// A fresh lock is contention, not abandonment, even with no holder.
    #[cfg(unix)]
    #[test]
    fn the_early_probe_leaves_a_fresh_lock_alone() {
        let (_temp, checkout, lock) = checkout_with_lock();
        std::fs::write(&lock, "fresh\n").unwrap();
        let mut patience = Patience::new(PackedRefs::Checkout(&checkout), "unit test");
        patience.started = Instant::now() - STALE_PROBE_AFTER;
        patience.attempting();
        assert!(matches!(
            patience.recover(contention()),
            Ok(Recovery::Wait(_))
        ));
        assert!(lock.exists());
    }

    /// A rewrite that committed and then could not be put back must stop, and
    /// say so in words that neither patience nor the reconcile classifier read
    /// as routine contention — even when the restore's own failure was a lock.
    #[test]
    fn an_unrepeatable_rewrite_never_reads_as_contention() {
        let restore = "jj op restore failed: The lock for the packed-ref file could not be \
                       obtained. The lockfile at '/r/.git/packed-refs.lock' might need manual \
                       deletion.";
        let refusal = unrepeatable_rewrite(
            "jj rebase",
            &format!(
                "restoring op1 also failed ({})",
                defuse_lock_phrasing(restore)
            ),
        );
        assert!(!packed_refs_lock_error(&refusal), "{refusal}");
        assert!(!refusal.contains(CONTENTION_DIAGNOSIS), "{refusal}");
        assert_eq!(
            super::super::reconcile_failure_kind(&refusal),
            super::super::ROLLBACK_FAILED,
            "a store that may hold a partial operation is reported, not quietly retried"
        );
    }

    fn checkout_with_lock() -> (TempDir, PathBuf, PathBuf) {
        let temp = TempDir::new().unwrap();
        let checkout = temp.path().join("repo");
        std::fs::create_dir_all(checkout.join(".git")).unwrap();
        let lock = checkout.join(".git").join("packed-refs.lock");
        (temp, checkout, lock)
    }

    /// The give-up line separates the three situations an operator must tell
    /// apart: a burst of writers that left nothing behind, a live holder, and
    /// an abandoned lock nothing removed.
    #[test]
    fn the_give_up_line_says_burst_holder_or_stale() {
        let (_temp, checkout, lock) = checkout_with_lock();
        let scope = PackedRefs::Checkout(&checkout);

        let burst = give_up_diagnosis(scope, None);
        assert!(burst.starts_with(CONTENTION_DIAGNOSIS), "{burst}");

        std::fs::write(&lock, "fresh\n").unwrap();

        let old = std::time::SystemTime::now() - Duration::from_secs(120);
        std::fs::File::options()
            .write(true)
            .open(&lock)
            .unwrap()
            .set_modified(old)
            .unwrap();
        #[cfg(unix)]
        {
            let held = std::fs::File::open(&lock).unwrap();
            let live = give_up_diagnosis(scope, None);
            assert!(live.starts_with(CONTENTION_DIAGNOSIS), "{live}");
            drop(held);
        }
        let stale = give_up_diagnosis(scope, Some("the lock was replaced after proof"));
        assert!(stale.starts_with(STALE_DIAGNOSIS), "{stale}");
    }

    #[tokio::test]
    async fn async_contention_that_clears_is_waited_out() {
        let temp = TempDir::new().unwrap();
        let attempts = std::sync::Arc::new(AtomicU32::new(0));
        let counted = attempts.clone();
        with_packed_refs_patience_async(
            PackedRefs::Checkout(temp.path()),
            "unit test",
            move || {
                if counted.fetch_add(1, Ordering::SeqCst) < 3 {
                    return Err(
                        "The lock for the packed-ref file could not be obtained".to_string()
                    );
                }
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(attempts.load(Ordering::SeqCst), 4);
    }
}

#[cfg(test)]
mod operation_budget_tests {
    use super::*;

    #[test]
    fn operation_budget_bounds_contention_retry_sleeps() {
        let temp = tempfile::tempdir().unwrap();
        let jj = crate::jj::JjEnv::with_binary("unused-jj", temp.path())
            .with_operation_budget(Duration::from_millis(100));
        let error = with_packed_refs_patience_for::<()>(
            &jj,
            PackedRefs::Checkout(temp.path()),
            "lock wait",
            || Err("The lock for the packed-ref file could not be obtained".into()),
        )
        .unwrap_err();
        assert!(crate::jj::is_jj_timeout_error(&error), "{error}");
    }

    #[test]
    fn operation_budget_does_not_start_unbounded_lock_holder_proof() {
        let temp = tempfile::tempdir().unwrap();
        let mut patience = Patience::new(PackedRefs::Checkout(temp.path()), "proof");
        patience.started -= Duration::from_secs(6);
        patience.operation_deadline = Some(Instant::now() + Duration::from_secs(1));
        let recovery = patience
            .recover("The lock for the packed-ref file could not be obtained".into())
            .unwrap_or_else(|error| panic!("{error}"));
        assert!(matches!(recovery, Recovery::Wait(_)));
        assert!(!patience.probed);
    }
}
