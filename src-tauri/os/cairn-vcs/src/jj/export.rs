//! HEAD-preserving, VERIFIED `jj git export`, and the publication boundary that
//! rests on it.
//!
//! Two independent jobs live here because both need the same fact — which
//! ordinary git checkout backs this store or workspace:
//!
//! 1. Repairing the checkout HEAD an export detaches (the original concern,
//!    documented below).
//! 2. Proving the export actually reached `refs/heads/*`, and repairing it when
//!    it did not. `jj git export` does NOT fail loudly when a ref moved outside
//!    jj: it refuses that one ref, reports it on stderr, and exits 0. The jj
//!    bookmark advances while the git ref freezes, so every later push carries a
//!    stale ref — how a PR half-landed on a tree that was never pushed. Nothing
//!    read that stderr, and nothing compared the resulting ref to the bookmark.
//!    [`export_git_verified`] does both, inside the store lock that covers
//!    the export.
//!
//! This module READS the coupling between the store's git backend and the
//! project checkout's `.git` in order to detect when it fails. It adds no new
//! write through that coupling beyond the one export repair jj itself performs.
//!
//! The shared jj store's git backend IS the project's `.git`, so any
//! `jj git export` that moves the branch the project checkout's HEAD is a symref
//! to (normally `refs/heads/main`) DETACHES that HEAD: jj cannot leave HEAD a
//! symref to a branch it is moving, so it pins HEAD at the pre-move commit (which
//! keeps the working tree clean). Left alone, the user's checkout sits in
//! detached HEAD after the export.
//!
//! [`export_git_preserving_checkout`] wraps the export and, when it can PROVE the
//! export itself caused the detach — HEAD was attached to `B` before, `B` moved
//! during the export, and HEAD is detached after — brings the clean working tree
//! to `B`'s tip and re-attaches HEAD (`crate::checkout::repair_checkout`). This is the one canonical repair,
//! invoked synchronously at the export choke point rather than in a deferred,
//! success-path-only cleanup. The pre/post attribution is what makes it safe to
//! run on EVERY export: it only ever repairs a detach the export caused, works
//! for non-default branches, and never touches a user-deliberate detached HEAD.
use super::*;
use crate::checkout::{is_object_id, repair_checkout, CheckoutGit, CheckoutRepairPolicy};
use cairn_platform::services::GitOutput;
use jj_lib::object_id::ObjectId as _;
use std::path::{Path, PathBuf};

/// Export's Git operations share the same deadline as its jj commands. The
/// checkout repair algorithm stays in checkout; this is only its process driver.
struct ScopedGit<'a>(&'a JjEnv);

impl ScopedGit<'_> {
    fn run_raw(&self, repo: &Path, args: Vec<String>) -> Result<GitOutput, String> {
        let output = self.0.command_output(
            cairn_platform::env::git().args(&args).current_dir(repo),
            JJ_DEFAULT_TIMEOUT,
            &format!("git {}", args.first().map(String::as_str).unwrap_or("")),
        )?;
        Ok(GitOutput {
            success: output.status.success(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).trim().to_string(),
        })
    }

    fn run(&self, repo: &Path, args: Vec<String>) -> Result<GitOutput, String> {
        let mut output = self.run_raw(repo, args)?;
        output.stdout = output.stdout.trim().to_string();
        Ok(output)
    }

    fn rev_parse(&self, repo: &Path, mut args: Vec<String>) -> Result<String, String> {
        args.insert(0, "rev-parse".into());
        let output = self.run(repo, args)?;
        if output.success {
            Ok(output.stdout)
        } else {
            Err(output.stderr)
        }
    }

    fn current_branch(&self, repo: &Path) -> Result<String, String> {
        let output = self.run(repo, vec!["branch".into(), "--show-current".into()])?;
        if output.success {
            Ok(output.stdout)
        } else {
            Err(output.stderr)
        }
    }
}

impl CheckoutGit for ScopedGit<'_> {
    fn checkout_status(&self, repo: &Path) -> Result<String, String> {
        // A read never takes `index.lock` for the stat-cache write-back.
        let output = self.run_raw(
            repo,
            vec![
                "--no-optional-locks".into(),
                "status".into(),
                "--porcelain".into(),
            ],
        )?;
        if output.success {
            Ok(output.stdout)
        } else {
            Err(output.stderr)
        }
    }

    fn checkout_run(&self, repo: &Path, args: Vec<String>) -> Result<GitOutput, String> {
        self.run(repo, args)
    }
}

/// The project checkout's HEAD attachment, snapshotted before an export. Only
/// captured when HEAD was ATTACHED (a pre-existing detached HEAD is the user's
/// own choice and is never repaired), so `branch` is always non-empty.
struct CheckoutHeadBefore {
    branch: String,
    branch_commit: String,
}

/// Run `jj git export` in `export_cwd` and repair the project checkout's HEAD if
/// the export detached it by moving the branch HEAD was attached to.
///
/// The export's own result semantics are preserved verbatim (callers propagate or
/// swallow it exactly as before); the HEAD repair is a best-effort side effect
/// that logs a warning on failure and never changes the returned result.
///
/// This form asserts nothing about WHICH bookmarks the export was meant to
/// publish, so it cannot detect a frozen ref. A caller that is advancing a
/// specific bookmark should call [`export_git_verified`] with that expectation
/// instead; callers with nothing specific to assert keep this behavior exactly.
pub fn export_git_preserving_checkout(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
) -> Result<(), String> {
    export_git_scoped(jj, export_cwd, ignore_working_copy, ctx, &[], None).map_err(String::from)
}

/// [`export_git_preserving_checkout`] plus a proof that the export landed.
///
/// `expect` names the `(branch, commit)` pairs this export is supposed to have
/// written into the backing checkout's `refs/heads/*`. Each is re-read from
/// git's own ref files (or `git rev-parse` when those cannot answer) afterwards
/// and compared. A disagreement is the export freeze:
/// it is logged at error with both commits and jj's own export stderr (the one
/// place jj reports the refusal, on an exit-0 run), then repaired, then
/// re-verified. An unrepairable freeze returns a typed error rather than `Ok`.
///
/// An empty `expect` is exactly today's behavior, which is what keeps the eight
/// existing export sites unchanged instead of fabricating expectations they do
/// not have.
///
/// Every named commit is also checked for jj conflict scaffolding at its tree
/// root BEFORE anything is exported; see [`export_git_guarded`].
pub fn export_git_verified(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
    expect: &[(&str, &str)],
) -> Result<(), String> {
    export_git_guarded(jj, export_cwd, ignore_working_copy, ctx, expect).map_err(String::from)
}

/// Why a verified export did not establish its postcondition.
///
/// The scaffolding refusal is typed because it is a finding about the TREE, not
/// a failure to act: a caller that moved the bookmark itself (the base-advance
/// replay) has to record it as a conflict for the agent, where every other
/// export failure is infrastructure that is rolled back and retried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExportError {
    /// The commit `branch` was about to be exported to carries jj conflict
    /// scaffolding at its tree root. Nothing was exported, so no git ref moved.
    ConflictScaffolding {
        branch: String,
        commit: String,
        entries: Vec<String>,
    },
    /// Anything else: the export could not run, or could not be proven.
    Failed(String),
}

impl std::fmt::Display for ExportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConflictScaffolding {
                branch,
                commit,
                entries,
            } => write!(
                f,
                "{CONFLICT_SCAFFOLDING_EXPORT_REFUSAL} (`{branch}`): {}",
                cairn_common::conflict_scaffolding::conflict_scaffolding_refusal(
                    "export", commit, entries
                )
            ),
            Self::Failed(error) => f.write_str(error),
        }
    }
}

impl From<ExportError> for String {
    fn from(error: ExportError) -> Self {
        error.to_string()
    }
}

impl From<String> for ExportError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

/// [`export_git_verified`] with the scaffolding refusal kept typed.
///
/// The tree check runs BEFORE `jj git export`, against each commit a named ref
/// would move to, because the export is the step that publishes: every agent
/// cell is a checkout of `refs/heads/<branch>`, and a tree whose root carries
/// `JJ-CONFLICT-README` or `.jjconflict-*` sidecars cannot be materialized on
/// any machine. jj's conflict flag is not trusted as the answer here — the
/// incident this exists for was a commit jj reported conflict-free whose
/// exported tree carried a copy of the whole repository under
/// `.jjconflict-base-0/`.
///
/// A ref that already names the commit is not checked: this export does not
/// move it, and refusing there would turn every rollback onto a tip that was
/// already published into an unrestorable state.
///
/// Fails closed: a tree that cannot be listed, or no backing checkout to list
/// it in, is "could not check", which on a publication path is not "checked and
/// fine".
pub(crate) fn export_git_guarded(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
    expect: &[(&str, &str)],
) -> Result<(), ExportError> {
    if expect.is_empty()
        || expect
            .iter()
            .any(|(branch, commit)| branch.is_empty() || commit.is_empty())
    {
        return Err(ExportError::Failed(format!(
            "{EXPORT_FREEZE_MSG} ({ctx}): named export requires nonempty exact expectations"
        )));
    }
    export_git_scoped(jj, export_cwd, ignore_working_copy, ctx, expect, None)
}

/// `preloaded`, when given, is the store's repository at its current single
/// operation head, used by the first export attempt in place of a reload.
fn export_git_scoped(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
    expect: &[(&str, &str)],
    preloaded: Option<std::sync::Arc<jj_lib::repo::ReadonlyRepo>>,
) -> Result<(), ExportError> {
    let checkout = resolve_backing_checkout(export_cwd);
    let git = ScopedGit(jj);
    if !expect.is_empty() {
        let Some(repo) = checkout.as_deref() else {
            // A caller that named an expectation asked to be PROVEN right. Without a
            // resolvable backing checkout there is no `refs/heads/*` to compare
            // against and no tree to inspect, so neither check can run — and
            // "could not check" must not be reported as "checked and fine". Fail
            // closed before exporting anything.
            return Err(ExportError::Failed(format!(
                "{EXPORT_FREEZE_MSG} ({ctx}): cannot verify the exported ref(s) — no backing git \
                 checkout resolved for {}",
                export_cwd.display()
            )));
        };
        refuse_scaffolded_ref_moves(&git, repo, ctx, expect)?;
    }
    let exported = with_checkout_head_preserved(jj, export_cwd, || {
        run_export(jj, export_cwd, ignore_working_copy, ctx, expect, preloaded)
    });
    let export_stderr = exported?;

    let Some(repo) = checkout.as_deref().filter(|_| !expect.is_empty()) else {
        return Ok(());
    };
    verify_exported_refs(
        jj,
        &git,
        export_cwd,
        repo,
        ignore_working_copy,
        ctx,
        expect,
        &export_stderr,
    )
    .map_err(ExportError::Failed)
}

/// Run `export`, any step that may move the branch the project checkout's
/// HEAD is attached to, and repair the detach it caused. The one HEAD repair
/// every export path shares; see the module documentation.
pub(crate) fn with_checkout_head_preserved<T>(
    jj: &JjEnv,
    export_cwd: &Path,
    export: impl FnOnce() -> T,
) -> T {
    let checkout = resolve_backing_checkout(export_cwd);
    let git = ScopedGit(jj);
    let before = checkout
        .as_deref()
        .and_then(|repo| snapshot_checkout_head(&git, repo));
    let result = export();
    if let (Some(repo), Some(before)) = (checkout.as_deref(), before.as_ref()) {
        repair_export_detach(&git, repo, before, jj.checkout_repair_policy);
    }
    result
}

/// Stable marker phrase carried by every [`ExportError::ConflictScaffolding`]
/// once it is rendered to text, so a refusal that crossed a `String` boundary
/// (a flatten's squash export) is still recognizable as a finding about the
/// tree rather than jj failing to run.
pub const CONFLICT_SCAFFOLDING_EXPORT_REFUSAL: &str =
    "export refused: the commit carries jj conflict scaffolding";

/// The jj conflict scaffolding at the root of `commit`'s tree in `repository`,
/// in listing order. Empty means none.
///
/// The scaffolding always sits at the tree ROOT, so this is one non-recursive
/// read of the commit's git tree, in process: the same object `git ls-tree
/// --name-only` lists, with replacement refs ignored. `commit` must be a full
/// commit ID. An unreadable tree is an `Err`, never an empty list. The read
/// spawns nothing, but still answers to `jj`'s operation budget.
pub(crate) fn root_conflict_scaffolding(
    jj: Option<&JjEnv>,
    repository: &Path,
    commit: &str,
) -> Result<Vec<String>, String> {
    if let Some(jj) = jj {
        jj.check_operation_budget("inspect tree root for conflict scaffolding")?;
    }
    let names = super::worktree::ObjectReader::open(repository)
        .and_then(|reader| reader.root_entry_names(commit))
        .map_err(|error| {
            format!("inspect tree root of {commit} for conflict scaffolding: {error}")
        })?;
    Ok(names
        .into_iter()
        .filter(|name| cairn_common::conflict_scaffolding::is_conflict_scaffolding_entry(name))
        .collect())
}

/// Refuse an export that would move any named ref onto a commit whose tree root
/// carries conflict scaffolding. Runs before the export; see
/// [`export_git_guarded`] for why a ref already at its commit is skipped.
fn refuse_scaffolded_ref_moves(
    git: &ScopedGit<'_>,
    repo: &Path,
    ctx: &str,
    expect: &[(&str, &str)],
) -> Result<(), ExportError> {
    for (branch, commit) in expect {
        // The tree is read first because it is the in-process half: a clean tree
        // needs no ref read at all. Only a scaffolded or unreadable one asks
        // whether the ref already names it.
        let entries = match root_conflict_scaffolding(Some(git.0), repo, commit) {
            Ok(entries) if entries.is_empty() => continue,
            Err(error) if is_jj_timeout_error(&error) => return Err(ExportError::Failed(error)),
            result => result,
        };
        let current = branch_ref_commit(git, repo, branch)?;
        if current.as_deref() == Some(*commit) {
            continue;
        }
        let entries = entries.map_err(|error| {
            ExportError::Failed(format!(
                "{ctx}: refusing to export `{branch}` to {commit}: its tree could not be checked \
                 for jj conflict scaffolding, and an unchecked tree is not a clean one: {error}"
            ))
        })?;
        log::error!(
            "{ctx}: refusing to export `{branch}` to {commit}: its tree root carries jj conflict \
             scaffolding ({}). refs/heads/{branch} stays at {}.",
            entries.join(", "),
            current.as_deref().unwrap_or("<absent>")
        );
        return Err(ExportError::ConflictScaffolding {
            branch: (*branch).to_string(),
            commit: (*commit).to_string(),
            entries,
        });
    }
    Ok(())
}

/// Run the export itself, returning jj's stderr on success. jj reports a refused
/// ref there while still exiting 0, so the stderr is the only in-band evidence
/// of a freeze and is carried into the verifier's diagnostics.
fn run_export(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
    expect: &[(&str, &str)],
    preloaded: Option<std::sync::Arc<jj_lib::repo::ReadonlyRepo>>,
) -> Result<String, String> {
    if !expect.is_empty() {
        // Only the first attempt may use the preloaded repository: a retry
        // follows a lost lock race, after which the store must be read again.
        let mut preloaded = preloaded;
        return super::packed_refs::with_packed_refs_patience_for(
            jj,
            super::PackedRefs::JjStore(export_cwd),
            ctx,
            || {
                let preloaded = preloaded.take();
                futures::executor::block_on(async {
                    jj.check_operation_budget(ctx)?;
                    let repo = match preloaded {
                        Some(repo) => repo,
                        None => crate::load_repo_at_head(export_cwd)
                            .await
                            .map_err(|error| error.to_string())?,
                    };
                    for (branch, expected) in expect {
                        let target = repo
                            .view()
                            .get_local_bookmark(jj_lib::ref_name::RefName::new(branch));
                        if target.as_normal().map(|id| id.hex()).as_deref() != Some(*expected) {
                            return Ok(format!(
                                "{ctx}: bookmark `{branch}` moved before scoped export"
                            ));
                        }
                    }
                    let mut tx = repo.start_transaction();
                    let stats = jj_lib::git::export_some_refs(tx.repo_mut(), |kind, symbol| {
                        named_git_bookmark(kind, symbol, expect)
                    })
                    .map_err(|error| format!("{ctx}: {error}"))?;
                    let stderr = if stats.failed_bookmarks.is_empty() {
                        String::new()
                    } else {
                        let refused: Vec<String> = stats
                            .failed_bookmarks
                            .iter()
                            .map(|(symbol, reason)| {
                                format!("{}: {}", symbol.as_ref(), export_error_chain(reason))
                            })
                            .collect();
                        format!("{ctx}: refused {}", refused.join("; "))
                    };
                    // Like `jj git export`, an export that changed nothing writes
                    // no operation. Verification exports run outside the store
                    // lock, so an unconditional commit would split the operation
                    // log under a concurrent locked writer, and literal readers
                    // refuse a split log.
                    if tx.repo().has_changes() {
                        tx.commit(format!("{ctx} (named refs)"))
                            .await
                            .map_err(|error| error.to_string())?;
                    }
                    if super::packed_refs_lock_error(&stderr) {
                        return Err(stderr);
                    }
                    Ok(stderr)
                })
            },
        );
    }
    let args: &[&str] = if ignore_working_copy {
        &["git", "export", "--ignore-working-copy"]
    } else {
        &["git", "export"]
    };
    // This is the leg that moves `refs/heads/<branch>` in the backing checkout,
    // so it contends for the same `packed-refs.lock` as every other
    // runner-owned ref transaction. Losing that race here is the expensive
    // failure: the store transaction has already committed, and
    // `publish_logical_head_exported` may not report a publication as committed
    // unless this leg succeeded — so an impatient export rolls back a patch that
    // already applied cleanly. Repeating is safe: `jj git export` is idempotent,
    // and `export_git_verified` re-reads the refs afterwards to prove it landed.
    super::packed_refs::with_packed_refs_patience_for(
        jj,
        super::PackedRefs::JjStore(export_cwd),
        ctx,
        || {
            let stderr = jj
                .run_capturing_stderr(export_cwd, args, ctx)
                .map(|(_, stderr)| stderr)?;
            // Contention does not arrive here as an error. `jj git export` reports a
            // ref it could not write on stderr and still exits 0, so a lost race for
            // `packed-refs.lock` reaches this point looking like success while
            // `refs/heads/<branch>` never moved. Hand it back as the failure it is,
            // or the patience above has nothing to retry — and the export sites that
            // name no expectation would return `Ok` having exported nothing at all.
            if super::packed_refs_lock_error(&stderr) {
                return Err(stderr);
            }
            Ok(stderr)
        },
    )
}

/// An error with its whole source chain, as `jj git export` prints a refused
/// ref. The lock loss that patience retries lives only in the source: jj's own
/// message for it is a bare "Failed to set", and the variant's `Debug` drops
/// gix's packed-refs lock message, which `packed_refs_lock_error` recognizes.
fn export_error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(error) = source {
        message.push_str(": ");
        message.push_str(&error.to_string());
        source = error.source();
    }
    message
}

fn named_git_bookmark(
    kind: jj_lib::git::GitRefKind,
    symbol: jj_lib::ref_name::RemoteRefSymbol<'_>,
    expect: &[(&str, &str)],
) -> bool {
    matches!(kind, jj_lib::git::GitRefKind::Bookmark)
        && symbol.remote == jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO
        && expect
            .iter()
            .any(|(branch, _)| symbol.name == jj_lib::ref_name::RefName::new(branch))
}

/// The commit `refs/heads/<branch>` currently holds in `repo`, or `None` when the
/// ref does not exist: read from git's files backend on disk, with `git
/// rev-parse` answering whatever the disk reader cannot (an absent ref, a
/// symref, a reftable repository). Either way the read is independent of jj.
fn branch_ref_commit(
    git: &ScopedGit<'_>,
    repo: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    match read_branch_commit(repo, branch) {
        Some(commit) => Ok(Some(commit)),
        None => git_ref_commit(git, repo, branch),
    }
}

/// [`branch_ref_commit`] asked of git alone.
fn git_ref_commit(
    git: &ScopedGit<'_>,
    repo: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    match git.rev_parse(repo, vec![format!("refs/heads/{branch}")]) {
        Err(error) if is_jj_timeout_error(&error) => Err(error),
        result => Ok(result
            .ok()
            .map(|commit| commit.trim().to_string())
            .filter(|commit| !commit.is_empty())),
    }
}

/// Compare each expectation against the backing checkout and repair a
/// disagreement. Returns the typed freeze error when a repair cannot close it.
#[allow(clippy::too_many_arguments)]
fn verify_exported_refs(
    jj: &JjEnv,
    git: &ScopedGit<'_>,
    export_cwd: &Path,
    repo: &Path,
    ignore_working_copy: bool,
    ctx: &str,
    expect: &[(&str, &str)],
    export_stderr: &str,
) -> Result<(), String> {
    let mismatched: Vec<(&str, &str, Option<String>)> = expect
        .iter()
        .map(|(branch, commit)| {
            let actual = branch_ref_commit(git, repo, branch)?;
            Ok((actual.as_deref() != Some(*commit)).then_some((*branch, *commit, actual)))
        })
        .collect::<Result<Vec<_>, String>>()?
        .into_iter()
        .flatten()
        .collect();
    if mismatched.is_empty() {
        return Ok(());
    }

    // A mismatch is a freeze only while the bookmark still holds the expected
    // commit. An expectation is a read of the bookmark, and a caller verifying
    // outside the store lock (the push) can read it just before a concurrent
    // publication advances and exports it. Repairing that "freeze" re-points the
    // bookmark at the stale read and silently drops the publication.
    let mut frozen = Vec::new();
    let mut moved = Vec::new();
    for (branch, expected, actual) in mismatched {
        match judge_ref_mismatch(jj, export_cwd, repo, branch, expected, actual.as_deref())? {
            RefMismatch::Frozen => frozen.push((branch, expected, actual)),
            RefMismatch::Superseded { current } => log::info!(
                "{ctx}: `{branch}` advanced from {expected} to {current} while this export was \
                 verified, and git already carries {current}; nothing to repair"
            ),
            RefMismatch::Moved(reason) => moved.push(reason),
        }
    }
    let moved_error =
        (!moved.is_empty()).then(|| format!("{EXPORT_FREEZE_MSG} ({ctx}): {}", moved.join("; ")));
    if frozen.is_empty() {
        return moved_error.map_or(Ok(()), Err);
    }

    for (branch, expected, actual) in &frozen {
        log::error!(
            "{ctx}: jj→git export did not reach the backing checkout. bookmark `{branch}` is at \
             {expected}, but {}/refs/heads/{branch} is at {}. jj export stderr: {}",
            repo.display(),
            actual.as_deref().unwrap_or("<absent>"),
            if export_stderr.is_empty() {
                "<empty>"
            } else {
                export_stderr
            }
        );
    }

    repair_frozen_export(jj, export_cwd, ignore_working_copy, ctx, &frozen)?;
    jj.check_operation_budget(ctx)?;

    let still_frozen: Vec<String> = frozen
        .iter()
        .map(|(branch, expected, _)| {
            let actual = branch_ref_commit(git, repo, branch)?;
            Ok((actual.as_deref() != Some(*expected)).then(|| {
                format!(
                    "`{branch}` bookmark {expected} vs git ref {}",
                    actual.as_deref().unwrap_or("<absent>")
                )
            }))
        })
        .collect::<Result<Vec<_>, String>>()?
        .into_iter()
        .flatten()
        .collect();
    if still_frozen.is_empty() {
        log::info!(
            "{ctx}: repaired {} frozen git ref(s) after a silent jj export refusal",
            frozen.len()
        );
        return moved_error.map_or(Ok(()), Err);
    }
    Err(format!(
        "{EXPORT_FREEZE_MSG} ({ctx}): {}{}",
        still_frozen.join("; "),
        moved
            .iter()
            .map(|reason| format!("; {reason}"))
            .collect::<String>()
    ))
}

/// Why `refs/heads/<branch>` disagrees with the commit an export was expected
/// to publish.
#[derive(Debug, PartialEq, Eq)]
enum RefMismatch {
    /// The bookmark still holds the expected commit and the git ref did not
    /// follow it: the freeze the repair exists for.
    Frozen,
    /// Another writer advanced the bookmark past the expected commit and
    /// exported it. Git already publishes a descendant of the expected commit.
    Superseded { current: String },
    /// The bookmark no longer holds the expected commit and git does not
    /// publish a descendant of it, or the bookmark could not be re-read. Never
    /// repaired: the bookmark belongs to whoever moved it.
    Moved(String),
}

fn judge_ref_mismatch(
    jj: &JjEnv,
    store: &Path,
    repo: &Path,
    branch: &str,
    expected: &str,
    actual: Option<&str>,
) -> Result<RefMismatch, String> {
    let targets = match conflicted_bookmark_targets(jj, store, branch) {
        Ok(targets) => targets,
        Err(error) if is_jj_timeout_error(&error) => return Err(error),
        Err(error) => {
            return Ok(RefMismatch::Moved(format!(
            "`{branch}` could not be re-read to tell a frozen ref from a moved bookmark: {error}"
        )))
        }
    };
    let mismatch = match targets.as_slice() {
        [current] if current == expected => RefMismatch::Frozen,
        [current]
            if actual == Some(current.as_str()) && git_is_ancestor(jj, repo, expected, current) =>
        {
            RefMismatch::Superseded {
                current: current.clone(),
            }
        }
        _ => RefMismatch::Moved(format!(
            "`{branch}` was expected at {expected}, but its bookmark moved to {} (git ref {}) \
             without carrying {expected}; the bookmark was left where another writer put it",
            if targets.is_empty() {
                "<absent>".to_string()
            } else {
                targets.join(" and ")
            },
            actual.unwrap_or("<absent>")
        )),
    };
    jj.check_operation_budget("verify exported bookmark")?;
    Ok(mismatch)
}

/// Import exactly one remote bookmark of a remote other than origin,
/// `<branch>@<remote>`, from its Git tracking ref, and answer the commit it now
/// names, or `None` when the tracking ref is gone (jj then forgets the remote
/// bookmark). The caller holds the store lock.
///
/// The bookmark is imported untracked and stays untracked: no matcher may
/// auto-track it, and if the store's view nonetheless records it tracked, the
/// same transaction untracks it and logs an error. A tracked remote bookmark
/// would merge the remote's tip into the store's own local bookmark of the same
/// name, which is how a fork's `main` would silently become upstream's.
pub fn import_remote_bookmark(
    jj: &JjEnv,
    store: &Path,
    remote: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    use jj_lib::ref_name::{RefName, RemoteName};
    use jj_lib::repo::Repo as _;
    if remote == "origin" || remote == jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO.as_str() {
        return Err(format!(
            "import_remote_bookmark imports only a read-only remote, never `{remote}`"
        ));
    }
    let ctx = format!("import {branch}@{remote}");
    futures::executor::block_on(async {
        jj.check_operation_budget(&ctx)?;
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        let mut tx = repo.start_transaction();
        // Read the ref afresh: a general import may have recorded it as seen
        // while keeping its bookmark out of the store.
        let tracking = format!("refs/remotes/{remote}/{branch}");
        let recorded = tx
            .repo()
            .view()
            .git_refs()
            .keys()
            .find(|name| name.as_str() == tracking)
            .cloned();
        if let Some(recorded) = recorded {
            tx.repo_mut()
                .set_git_ref_target(&recorded, jj_lib::op_store::RefTarget::absent());
        }
        let options = jj_lib::git::GitImportOptions {
            abandon_unreachable_commits: false,
            record_synthetic_predecessors: false,
            remote_auto_track_bookmarks: std::collections::HashMap::new(),
        };
        jj_lib::git::import_some_refs(tx.repo_mut(), &options, |kind, symbol| {
            kind == jj_lib::git::GitRefKind::Bookmark
                && symbol.remote.as_str() == remote
                && symbol.name.as_str() == branch
        })
        .await
        .map_err(|error| format!("{ctx}: {error}"))?;
        amend_pending_remote_names(store, remote, |names| {
            names.insert(branch.to_string());
        })?;
        let symbol = RefName::new(branch).to_remote_symbol(RemoteName::new(remote));
        if tx.repo().view().get_remote_bookmark(symbol).is_tracked() {
            log::error!(
                "{ctx}: the store recorded `{branch}@{remote}` as tracked; untracking it so \
                 the remote never moves the local `{branch}`"
            );
            tx.repo_mut().untrack_remote_bookmark(symbol);
        }
        let imported = tx
            .repo()
            .view()
            .get_remote_bookmark(symbol)
            .target
            .as_normal()
            .map(|commit| commit.hex());
        jj.check_operation_budget(&ctx)?;
        if tx.repo().has_changes() {
            tx.commit(ctx.clone())
                .await
                .map_err(|error| format!("{ctx}: {error}"))?;
        }
        Ok(imported)
    })
}

/// Make `<branch>@<remote>` (every branch of `remote` when `branch` is `None`)
/// absent from the store, together with jj's record of the Git ref behind it,
/// without touching the Git ref itself: the backing checkout is the operator's,
/// and its `refs/remotes/<remote>/*` may be refs they fetched and use. General
/// imports leave a read-only remote out, so nothing brings it back but
/// [`import_remote_bookmark`]. The caller holds the store lock.
pub fn forget_remote_bookmarks(
    jj: &JjEnv,
    store: &Path,
    remote: &str,
    branch: Option<&str>,
) -> Result<(), String> {
    let ctx = match branch {
        Some(branch) => format!("forget {branch}@{remote}"),
        None => format!("forget every bookmark of {remote}"),
    };
    forget_remote_bookmarks_where(jj, store, remote, &ctx, |name| {
        branch.is_none_or(|branch| branch == name)
    })
}

/// [`forget_remote_bookmarks`] for every branch of `remote` but `keep`: the
/// invariant a store must hold for a read-only remote is that its only
/// bookmark is the one Cairn follows, if any.
pub fn forget_remote_bookmarks_except(
    jj: &JjEnv,
    store: &Path,
    remote: &str,
    keep: Option<&str>,
) -> Result<(), String> {
    let ctx = format!(
        "forget every bookmark of {remote} but {}",
        keep.unwrap_or("none")
    );
    forget_remote_bookmarks_where(jj, store, remote, &ctx, |name| keep != Some(name))
}

fn forget_remote_bookmarks_where(
    jj: &JjEnv,
    store: &Path,
    remote: &str,
    ctx: &str,
    names: impl Fn(&str) -> bool,
) -> Result<(), String> {
    use jj_lib::repo::Repo as _;
    if remote == "origin" || remote == jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO.as_str() {
        return Err(format!("forget_remote_bookmarks never forgets `{remote}`"));
    }
    let ctx = ctx.to_string();
    futures::executor::block_on(async {
        jj.check_operation_budget(&ctx)?;
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        let mut tx = repo.start_transaction();
        let symbols: Vec<_> = tx
            .repo()
            .view()
            .all_remote_bookmarks()
            .filter(|(symbol, _)| symbol.remote.as_str() == remote && names(symbol.name.as_str()))
            .map(|(symbol, _)| symbol.to_owned())
            .collect();
        for symbol in &symbols {
            tx.repo_mut()
                .set_remote_bookmark(symbol.as_ref(), jj_lib::op_store::RemoteRef::absent());
        }
        amend_pending_remote_names(store, remote, |pending| {
            pending.retain(|name| !names(name));
        })?;
        let prefix = format!("refs/remotes/{remote}/");
        let git_refs: Vec<_> = tx
            .repo()
            .view()
            .git_refs()
            .keys()
            .filter(|name| name.as_str().strip_prefix(&prefix).is_some_and(&names))
            .cloned()
            .collect();
        for name in &git_refs {
            tx.repo_mut()
                .set_git_ref_target(name, jj_lib::op_store::RefTarget::absent());
        }
        jj.check_operation_budget(&ctx)?;
        if tx.repo().has_changes() {
            tx.commit(ctx.clone())
                .await
                .map_err(|error| format!("{ctx}: {error}"))?;
        }
        Ok(())
    })
}

/// What the store records for one remote: its remote bookmarks, and jj's
/// record of the Git refs behind them.
pub(crate) struct RemoteSnapshot {
    bookmarks: Vec<(
        jj_lib::ref_name::RemoteRefSymbolBuf,
        jj_lib::op_store::RemoteRef,
    )>,
    git_refs: Vec<(jj_lib::ref_name::GitRefNameBuf, jj_lib::op_store::RefTarget)>,
}

fn remote_state(view: &jj_lib::view::View, remote: &str) -> RemoteSnapshot {
    let prefix = format!("refs/remotes/{remote}/");
    RemoteSnapshot {
        bookmarks: view
            .all_remote_bookmarks()
            .filter(|(symbol, _)| symbol.remote.as_str() == remote)
            .map(|(symbol, target)| (symbol.to_owned(), target.clone()))
            .collect(),
        git_refs: view
            .git_refs()
            .iter()
            .filter(|(name, _)| name.as_str().starts_with(&prefix))
            .map(|(name, target)| (name.clone(), target.clone()))
            .collect(),
    }
}

impl RemoteSnapshot {
    pub(crate) fn names(&self) -> std::collections::BTreeSet<String> {
        self.bookmarks
            .iter()
            .map(|(symbol, _)| symbol.name.as_str().to_string())
            .collect()
    }
}

/// Where a general import records which bookmarks of a read-only remote the
/// store may hold, from before it runs `jj git import` until its restore has
/// succeeded. Present only after a restore failed: the next general import
/// restores against it, rather than against a snapshot that would already
/// include whatever the failed one let in.
fn pending_remote_file(store: &Path, remote: &str) -> PathBuf {
    store
        .join(".jj")
        .join(format!("cairn-{remote}-bookmarks-allowed"))
}

pub(crate) fn pending_remote_names(
    store: &Path,
    remote: &str,
) -> Option<std::collections::BTreeSet<String>> {
    std::fs::read_to_string(pending_remote_file(store, remote))
        .ok()
        .map(|body| {
            body.lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .map(str::to_string)
                .collect()
        })
}

pub(crate) fn write_pending_remote_names(
    store: &Path,
    remote: &str,
    names: &std::collections::BTreeSet<String>,
) -> Result<(), String> {
    let path = pending_remote_file(store, remote);
    let staged = path.with_extension("tmp");
    let body: String = names.iter().map(|name| format!("{name}\n")).collect();
    std::fs::write(&staged, body)
        .and_then(|()| std::fs::rename(&staged, &path))
        .map_err(|error| format!("record {} : {error}", path.display()))
}

pub(crate) fn clear_pending_remote_names(store: &Path, remote: &str) -> Result<(), String> {
    match std::fs::remove_file(pending_remote_file(store, remote)) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(format!("clear pending {remote} bookmarks: {error}")),
    }
}

/// Keep a pending record (if any) in step with a deliberate change to the
/// remote's bookmarks, so a later restore neither drops a branch Cairn now
/// follows nor keeps one it has forgotten.
fn amend_pending_remote_names(
    store: &Path,
    remote: &str,
    amend: impl FnOnce(&mut std::collections::BTreeSet<String>),
) -> Result<(), String> {
    let Some(mut names) = pending_remote_names(store, remote) else {
        return Ok(());
    };
    amend(&mut names);
    write_pending_remote_names(store, remote, &names)
}

/// The branches `remote` has a bookmark for at the store's head. A read: no
/// lock, no operation.
pub fn remote_bookmark_names(
    store: &Path,
    remote: &str,
) -> Result<std::collections::BTreeSet<String>, String> {
    snapshot_remote(store, remote).map(|snapshot| snapshot.names())
}

/// The commit `remote`'s bookmark for `branch` names at the store's head,
/// tracked or not; `None` when the store holds no such bookmark, or a
/// conflicted one. A read: no lock, no operation, nothing tracked.
pub fn remote_bookmark_target(
    store: &Path,
    remote: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    use jj_lib::object_id::ObjectId as _;
    Ok(snapshot_remote(store, remote)?
        .bookmarks
        .iter()
        .find(|(symbol, _)| symbol.name.as_str() == branch)
        .and_then(|(_, remote_ref)| remote_ref.target.as_normal().map(|id| id.hex())))
}

/// Take [`RemoteSnapshot`] of `remote` at the store's head.
pub(crate) fn snapshot_remote(store: &Path, remote: &str) -> Result<RemoteSnapshot, String> {
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        Ok(remote_state(repo.view(), remote))
    })
}

/// Put `remote`'s bookmarks back to `snapshot`, in one transaction recorded
/// only when something differs. The caller holds the store lock across the
/// snapshot, whatever ran after it, and this.
///
/// jj's record of a Git ref is put back only for a branch that had a bookmark
/// in `snapshot`. For any other branch the record keeps the value just
/// imported, so the next `jj git import` sees nothing new there and records
/// nothing; [`import_remote_bookmark`] clears its branch's record before
/// importing, so a branch Cairn begins to follow is still read afresh.
///
/// `allowed` names the bookmarks the remote may keep: those the store held
/// before the import, or, after an earlier restore failed, the set
/// [`pending_remote_names`] recorded then. Every other bookmark of the remote
/// is made absent. Not bounded by the operation budget: it is the second half
/// of an import that has already been published, and a store left with the
/// first half alone would hold what the remote may not.
pub(crate) fn restore_remote(
    store: &Path,
    remote: &str,
    snapshot: &RemoteSnapshot,
    allowed: &std::collections::BTreeSet<String>,
) -> Result<(), String> {
    let ctx = format!("keep {remote} out of the general import");
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        let now = remote_state(repo.view(), remote);
        let allowed_now = now
            .bookmarks
            .iter()
            .filter(|(symbol, _)| allowed.contains(symbol.name.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        let allowed_before = snapshot
            .bookmarks
            .iter()
            .filter(|(symbol, _)| allowed.contains(symbol.name.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        if allowed_now.len() == now.bookmarks.len() && allowed_now == allowed_before {
            return Ok(());
        }
        let prefix = format!("refs/remotes/{remote}/");
        let restored = |name: &jj_lib::ref_name::GitRefNameBuf| {
            name.as_str().strip_prefix(&prefix).is_some_and(|branch| {
                allowed.contains(branch)
                    && snapshot
                        .bookmarks
                        .iter()
                        .any(|(symbol, _)| symbol.name.as_str() == branch)
            })
        };
        let mut tx = repo.start_transaction();
        for (symbol, _) in &now.bookmarks {
            let kept = allowed.contains(symbol.name.as_str())
                && !snapshot
                    .bookmarks
                    .iter()
                    .any(|(before, _)| before.name == symbol.name);
            if !kept {
                tx.repo_mut()
                    .set_remote_bookmark(symbol.as_ref(), jj_lib::op_store::RemoteRef::absent());
            }
        }
        for (symbol, target) in &allowed_before {
            tx.repo_mut()
                .set_remote_bookmark(symbol.as_ref(), target.clone());
        }
        for (name, _) in &now.git_refs {
            if restored(name) {
                tx.repo_mut()
                    .set_git_ref_target(name, jj_lib::op_store::RefTarget::absent());
            }
        }
        for (name, target) in &snapshot.git_refs {
            if restored(name) {
                tx.repo_mut().set_git_ref_target(name, target.clone());
            }
        }
        if tx.repo().has_changes() {
            tx.commit(ctx.clone())
                .await
                .map_err(|error| format!("{ctx}: {error}"))?;
        }
        Ok(())
    })
}

/// The proven repair for a frozen ref, in the order that actually works.
///
/// Re-running `jj git export` alone does NOT clear this state — measured on jj
/// 0.42, a ref moved outside jj stays refused indefinitely, because jj's `@git`
/// view still records the content it last wrote. The repair must first `jj git
/// import` so `@git` observes the ref where it really is (which turns the freeze
/// into a conflicted bookmark), then re-point the bookmark at the commit it is
/// supposed to publish, then export. Best-effort throughout: the verifier
/// re-reads the refs afterwards and is the sole judge of whether it worked.
fn repair_frozen_export(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
    frozen: &[(&str, &str, Option<String>)],
) -> Result<(), String> {
    let expect: Vec<_> = frozen
        .iter()
        .map(|(branch, expected, _)| (*branch, *expected))
        .collect();
    let imported = futures::executor::block_on(async {
        jj.check_operation_budget(ctx)?;
        let repo = crate::load_repo_at_head(export_cwd)
            .await
            .map_err(|error| error.to_string())?;
        let mut tx = repo.start_transaction();
        let options = jj_lib::git::GitImportOptions {
            abandon_unreachable_commits: false,
            record_synthetic_predecessors: false,
            remote_auto_track_bookmarks: std::collections::HashMap::new(),
        };
        jj_lib::git::import_some_refs(tx.repo_mut(), &options, |kind, symbol| {
            named_git_bookmark(kind, symbol, &expect)
        })
        .await
        .map_err(|error| error.to_string())?;
        jj.check_operation_budget(ctx)?;
        if tx.repo().has_changes() {
            tx.commit(format!("{ctx} (import frozen named refs)"))
                .await
                .map_err(|error| error.to_string())?;
        }
        Ok::<_, String>(())
    });
    if let Err(error) = imported {
        if is_jj_timeout_error(&error) {
            return Err(error);
        }
        log::warn!("{ctx}: import while repairing a frozen export failed: {error}");
    }
    // The re-point is a compare-and-swap against the targets read after the
    // import: the expected commit and, in a real freeze, the ref the import
    // observed beside it. A publication landing in between changes those
    // targets, and the re-point then refuses instead of moving the bookmark
    // back over it.
    for (branch, expected, _) in frozen {
        let targets = match conflicted_bookmark_targets(jj, export_cwd, branch) {
            Ok(targets) => targets,
            Err(error) if is_jj_timeout_error(&error) => return Err(error),
            Err(error) => {
                log::warn!("{ctx}: re-reading `{branch}` during repair failed: {error}");
                continue;
            }
        };
        if targets.len() == 1 && targets[0] == *expected {
            continue;
        }
        if !targets.iter().any(|target| target == expected) {
            log::warn!(
                "{ctx}: `{branch}` no longer carries {expected} (it holds {}); not re-pointing it",
                targets.join(" and ")
            );
            continue;
        }
        jj.check_operation_budget(ctx)?;
        if let Err(error) = crate::repoint_bookmark_if_unchanged(
            export_cwd,
            branch,
            &targets,
            expected,
            &format!("re-point bookmark `{branch}` to {expected} (frozen export repair)"),
        ) {
            log::warn!("{ctx}: re-pointing `{branch}` to {expected} during repair failed: {error}");
        }
    }
    if let Err(error) = with_checkout_head_preserved(jj, export_cwd, || {
        run_export(jj, export_cwd, ignore_working_copy, ctx, &expect, None)
    }) {
        if is_jj_timeout_error(&error) {
            return Err(error);
        }
        log::warn!("{ctx}: re-export while repairing a frozen ref failed: {error}");
    }
    Ok(())
}

/// Export after advancing `branch`, verified against the commit the store now
/// says that bookmark is.
///
/// The canonical call for "I just moved a bookmark; prove it reached git." Every
/// such site has this invariant available, so none of them should be exporting
/// blind: a frozen ref there is invisible precisely because jj exits 0, and the
/// stale ref does NOT self-heal on the next export — it stays refused until
/// something repairs jj's view of the git side.
///
/// FAILS CLOSED when the bookmark does not resolve to exactly one commit. Every
/// caller reaches this immediately after moving that specific bookmark, so an
/// absent bookmark, a conflicted name, or a resolver error all mean the same
/// thing: the postcondition this operation is contracted to establish cannot be
/// proven. Downgrading to an unverified export there would let a load-bearing
/// fold report success without proving its integration ref, precisely when
/// bookmark resolution is unhealthy — and deferring to "the reconciler or the
/// push will catch it" does not preserve THIS operation's contract, nor do all
/// callers publish. The resolver's own error is carried through, since "it is
/// conflicted", "it is gone", and "jj failed" are three different diagnoses.
pub(crate) fn export_bookmark_advance(
    jj: &JjEnv,
    cwd: &Path,
    ignore_working_copy: bool,
    branch: &str,
    ctx: &str,
) -> Result<(), String> {
    export_bookmark_advance_guarded(jj, cwd, ignore_working_copy, branch, ctx).map_err(String::from)
}

/// [`export_bookmark_advance`] with the conflict-scaffolding refusal kept
/// typed, for the caller that must record it as a conflict rather than a
/// failure.
pub(crate) fn export_bookmark_advance_guarded(
    jj: &JjEnv,
    cwd: &Path,
    ignore_working_copy: bool,
    branch: &str,
    ctx: &str,
) -> Result<(), ExportError> {
    if branch.is_empty() {
        return Err(ExportError::Failed(format!(
            "{EXPORT_FREEZE_MSG} ({ctx}): named export requires a branch"
        )));
    }
    let commit = bookmark_commit_checked(jj, cwd, branch)
        .and_then(|commit| {
            commit.ok_or_else(|| {
                format!("bookmark `{branch}` does not exist in the store after being advanced")
            })
        })
        .map_err(|error| {
            format!(
                "{EXPORT_FREEZE_MSG} ({ctx}): cannot verify the export of `{branch}`, because the \
                 bookmark this operation just advanced does not resolve to a single commit: {error}"
            )
        })?;
    export_git_guarded(
        jj,
        cwd,
        ignore_working_copy,
        ctx,
        &[(branch, commit.as_str())],
    )
}

/// Export a bookmark the caller just landed, from the repository the landing
/// committed.
///
/// While the landing's operation is still the store's only head, that
/// repository is exactly what [`export_bookmark_advance`] would reload, and the
/// landed commit is exactly what its bookmark re-read would return, so both are
/// skipped. Any other state (a writer outside the store lock committed an
/// operation between the legs, or the heads could not be read) takes
/// [`export_bookmark_advance`] unchanged.
pub(crate) fn export_landed_head(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    landed: &crate::LandedPublication,
    ctx: &str,
) -> Result<(), String> {
    let repo = &landed.repo;
    let heads = futures::executor::block_on(repo.op_heads_store().get_op_heads());
    match heads {
        Ok(heads) if heads.as_slice() == std::slice::from_ref(repo.op_id()) => export_git_scoped(
            jj,
            store,
            true,
            ctx,
            &[(branch, landed.publication.head.as_str())],
            Some(repo.clone()),
        )
        .map_err(String::from),
        heads => {
            log::debug!(
                "{ctx}: the landing is no longer the store's only operation head ({}); \
                 exporting from a fresh read of the store",
                match heads {
                    Ok(heads) => format!("{} head(s)", heads.len()),
                    Err(error) => error.to_string(),
                }
            );
            export_bookmark_advance(jj, store, true, branch, ctx)
        }
    }
}

/// The canonical jj repository directory behind the store or workspace at
/// `cwd`, or `None` when it cannot be resolved. A store's `.jj/repo` is the repo
/// directory itself; a workspace's names the shared store's repo directory, so
/// two workspaces of one store resolve to the same path.
pub fn repository_directory(cwd: &Path) -> Option<PathBuf> {
    std::fs::canonicalize(super::worktree::jj_repo_dir(cwd)?).ok()
}

/// Resolve the primary project checkout backing the jj store/workspace at
/// `export_cwd`, or `None` when the topology cannot be resolved (best-effort:
/// an unresolvable checkout simply skips the HEAD repair).
///
/// The store's git backend records the project's `.git` in `store/git_target`,
/// and Cairn always inits the store against the project's MAIN checkout, so the
/// checkout is the worktree that owns that `.git` — its parent directory.
pub(crate) fn resolve_backing_checkout(export_cwd: &Path) -> Option<PathBuf> {
    let store_repo = repository_directory(export_cwd)?;
    let git_target_file = store_repo.join("store").join("git_target");
    let raw = std::fs::read_to_string(&git_target_file).ok()?;
    let git_dir = PathBuf::from(raw.trim());
    let git_dir = if git_dir.is_absolute() {
        git_dir
    } else {
        git_target_file.parent()?.join(git_dir)
    };

    let checkout = git_dir.parent()?.to_path_buf();
    // Guard against a topology that isn't a `<worktree>/.git` layout (e.g. a bare
    // backend): only a real worktree can carry a detached HEAD to repair.
    git_dir.exists().then_some(checkout)
}

/// Snapshot the checkout's HEAD attachment before the export. Returns `None` when
/// HEAD is already detached (the user's own choice, never repaired) or when the
/// probe fails (best-effort: skip the repair).
fn snapshot_checkout_head(git: &ScopedGit<'_>, repo: &Path) -> Option<CheckoutHeadBefore> {
    // Read from disk first: every export runs this under the store lock, and on
    // a loaded host each `git` spawn costs about a second. The subprocess probe
    // stays as the fallback for a layout the reader does not understand.
    let branch = match read_checkout_head(repo) {
        CheckoutHead::Detached => return None,
        CheckoutHead::Attached(branch) => branch,
        CheckoutHead::Unreadable => {
            // `git branch --show-current` is empty exactly when HEAD is detached.
            let branch = git.current_branch(repo).ok()?;
            if branch.is_empty() {
                return None;
            }
            branch
        }
    };
    let branch_commit = match read_branch_commit(repo, &branch) {
        Some(commit) => commit,
        None => git
            .rev_parse(repo, vec![format!("refs/heads/{branch}")])
            .ok()?
            .trim()
            .to_string(),
    };
    Some(CheckoutHeadBefore {
        branch,
        branch_commit,
    })
}

/// What a checkout's `HEAD` says, read from disk.
#[derive(Debug, PartialEq, Eq)]
enum CheckoutHead {
    /// A symref to `refs/heads/<branch>`.
    Attached(String),
    /// An object id.
    Detached,
    /// Not an ordinary `.git` directory, or not a form read here (a symref
    /// outside `refs/heads/`, a reftable repository): ask git instead.
    Unreadable,
}

fn read_checkout_head(repo: &Path) -> CheckoutHead {
    let dot_git = repo.join(".git");
    if !dot_git.is_dir() || dot_git.join("reftable").exists() {
        return CheckoutHead::Unreadable;
    }
    let Ok(text) = std::fs::read_to_string(dot_git.join("HEAD")) else {
        return CheckoutHead::Unreadable;
    };
    let text = text.trim();
    match text.strip_prefix("ref:") {
        Some(target) => match target.trim().strip_prefix("refs/heads/") {
            Some(branch) if !branch.is_empty() => CheckoutHead::Attached(branch.to_string()),
            _ => CheckoutHead::Unreadable,
        },
        None if is_object_id(text) => CheckoutHead::Detached,
        None => CheckoutHead::Unreadable,
    }
}

/// The commit `refs/heads/<branch>` holds, read from the loose ref or, failing
/// that, `packed-refs`. `None` when neither names it, or the repository keeps
/// its refs in a reftable, which the caller treats as "ask git" rather than
/// "absent".
fn read_branch_commit(repo: &Path, branch: &str) -> Option<String> {
    let dot_git = repo.join(".git");
    if dot_git.join("reftable").exists() {
        return None;
    }
    let name = format!("refs/heads/{branch}");
    if let Ok(text) = std::fs::read_to_string(dot_git.join(&name)) {
        let text = text.trim();
        return is_object_id(text).then(|| text.to_string());
    }
    let packed = std::fs::read_to_string(dot_git.join("packed-refs")).ok()?;
    packed.lines().find_map(|line| {
        let (id, reference) = line.split_once(' ')?;
        (reference == name && is_object_id(id)).then(|| id.to_string())
    })
}

/// Every `refs/heads/*` the backing checkout of `store` holds, read from disk
/// with no subprocess: `packed-refs` first, then loose refs, which override it.
/// An unreadable layout (a reftable, an unparseable ref, no backing checkout) is
/// an error, never an empty map.
pub fn backing_branch_heads(
    store: &Path,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let repo = resolve_backing_checkout(store)
        .ok_or_else(|| format!("no backing git checkout resolved for {}", store.display()))?;
    read_branch_heads(&repo)
}

fn read_branch_heads(repo: &Path) -> Result<std::collections::BTreeMap<String, String>, String> {
    let dot_git = repo.join(".git");
    if !dot_git.is_dir() || dot_git.join("reftable").exists() {
        return Err(format!(
            "{} is not a files-backend git directory",
            dot_git.display()
        ));
    }
    let mut heads = std::collections::BTreeMap::new();
    match std::fs::read_to_string(dot_git.join("packed-refs")) {
        Ok(packed) => {
            for line in packed.lines() {
                if line.starts_with('#') || line.starts_with('^') {
                    continue;
                }
                if let Some((id, branch)) = line
                    .split_once(' ')
                    .and_then(|(id, name)| Some((id, name.strip_prefix("refs/heads/")?)))
                {
                    if is_object_id(id) {
                        heads.insert(branch.to_string(), id.to_string());
                    }
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("read packed-refs: {error}")),
    }
    let root = dot_git.join("refs").join("heads");
    let mut pending = vec![root.clone()];
    while let Some(dir) = pending.pop() {
        let entries = match std::fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("list {}: {error}", dir.display())),
        };
        for entry in entries {
            let path = entry
                .map_err(|error| format!("list {}: {error}", dir.display()))?
                .path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            if path
                .extension()
                .is_some_and(|extension| extension == "lock")
            {
                continue;
            }
            let text = std::fs::read_to_string(&path)
                .map_err(|error| format!("read {}: {error}", path.display()))?;
            let text = text.trim();
            let name = path
                .strip_prefix(&root)
                .map_err(|error| format!("name {}: {error}", path.display()))?
                .to_string_lossy()
                .replace(std::path::MAIN_SEPARATOR, "/");
            if !is_object_id(text) {
                return Err(format!(
                    "refs/heads/{name} does not name an object: {text:?}"
                ));
            }
            heads.insert(name, text.to_string());
        }
    }
    Ok(heads)
}

/// Repair a detach the export caused, and ONLY that: HEAD must be detached now,
/// and the branch it was attached to must have actually moved during the export.
/// Any other post-state (still attached, or the branch did not move) is left
/// untouched. Best-effort throughout — a probe failure logs and returns.
fn repair_export_detach(
    git: &ScopedGit<'_>,
    repo: &Path,
    before: &CheckoutHeadBefore,
    policy: CheckoutRepairPolicy,
) {
    let now = match read_checkout_head(repo) {
        CheckoutHead::Attached(branch) => branch,
        CheckoutHead::Detached => String::new(),
        CheckoutHead::Unreadable => match git.current_branch(repo) {
            Ok(branch) => branch,
            Err(e) => {
                log::warn!(
                    "post-export HEAD check failed for checkout {}: {e}",
                    repo.display()
                );
                return;
            }
        },
    };
    if !now.is_empty() {
        // Still attached: the export did not detach HEAD.
        return;
    }

    let after_commit = match git.rev_parse(repo, vec![format!("refs/heads/{}", before.branch)]) {
        Ok(commit) => commit.trim().to_string(),
        Err(e) => {
            log::warn!(
                "post-export ref read failed for checkout {}: {e}",
                repo.display()
            );
            return;
        }
    };
    if after_commit == before.branch_commit {
        // The branch did not move, so this export did not cause the detach; leave
        // HEAD alone rather than attribute an unrelated detached state to it.
        return;
    }

    // A failure here leaves HEAD detached behind the branch with a matching tree;
    // the host's next checkout reconciliation finishes the repair.
    if let Err(e) = repair_checkout(git, repo, &before.branch, policy) {
        log::warn!("failed to re-attach checkout HEAD after export detached it: {e}");
    }
}

#[cfg(test)]
mod head_reader_tests {
    use super::*;

    const A: &str = "1111111111111111111111111111111111111111";
    const B: &str = "2222222222222222222222222222222222222222";

    fn checkout() -> tempfile::TempDir {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path().join(".git/refs/heads/feature")).unwrap();
        temp
    }

    #[test]
    fn exhausted_export_verification_preserves_timeout_without_spawning() {
        let temp = tempfile::tempdir().unwrap();
        let jj = JjEnv::resolve("must-not-spawn-jj", temp.path())
            .with_operation_budget(std::time::Duration::ZERO);
        let assert_timeout = |error: String| {
            assert_eq!(reconcile_failure_kind(&error), RECONCILE_TIMEOUT, "{error}");
            assert!(is_jj_timeout_error(&error), "{error}");
            assert!(!error.contains(EXPORT_FREEZE_MSG), "{error}");
            assert_eq!(jj.ledger().spawns, 0, "no forward jj or git subprocess");
        };
        // The incident's exact failure: a mismatched Git ref needs a bookmark
        // re-read, but exhaustion is not evidence that the bookmark moved.
        assert_timeout(
            judge_ref_mismatch(&jj, temp.path(), temp.path(), "main", A, Some(B)).unwrap_err(),
        );
        // Exhaustion while reading the Git ref must not become an absent ref
        // and start a bookmark probe or a frozen-export repair.
        assert_timeout(
            verify_exported_refs(
                &jj,
                &ScopedGit(&jj),
                temp.path(),
                temp.path(),
                true,
                "jj reconcile: export reconciled bookmark",
                &[("main", A)],
                "",
            )
            .unwrap_err(),
        );
        assert_timeout(
            repair_frozen_export(
                &jj,
                temp.path(),
                true,
                "jj reconcile: export reconciled bookmark",
                &[("main", A, Some(B.to_string()))],
            )
            .unwrap_err(),
        );
    }

    #[test]
    fn head_is_read_attached_detached_or_unreadable() {
        let temp = checkout();
        let head = temp.path().join(".git/HEAD");
        std::fs::write(&head, "ref: refs/remotes/origin/main\n").unwrap();
        assert_eq!(read_checkout_head(temp.path()), CheckoutHead::Unreadable);
        std::fs::create_dir(temp.path().join(".git/reftable")).unwrap();
        std::fs::write(&head, "ref: refs/heads/main\n").unwrap();
        assert_eq!(
            read_checkout_head(temp.path()),
            CheckoutHead::Unreadable,
            "a reftable repository's refs are not files; ask git"
        );
    }

    #[test]
    fn a_branch_commit_is_read_from_the_loose_ref_before_packed_refs() {
        let temp = checkout();
        let git = temp.path().join(".git");
        std::fs::write(
            git.join("packed-refs"),
            format!("# pack-refs with: peeled fully-peeled sorted \n{A} refs/heads/main\n{B} refs/heads/feature/x\n^{A}\n"),
        )
        .unwrap();
        assert_eq!(
            read_branch_commit(temp.path(), "feature/x").as_deref(),
            Some(B)
        );
        std::fs::write(git.join("refs/heads/main"), format!("{B}\n")).unwrap();
        assert_eq!(
            read_branch_commit(temp.path(), "main").as_deref(),
            Some(B),
            "a loose ref is newer than its packed copy"
        );
        assert_eq!(read_branch_commit(temp.path(), "absent"), None);
        std::fs::create_dir(git.join("reftable")).unwrap();
        assert_eq!(
            read_branch_commit(temp.path(), "main"),
            None,
            "a reftable repository's loose files are stale; ask git"
        );
    }

    /// The disk reader and git agree on a real repository.
    #[test]
    fn the_disk_reader_matches_git() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .args(args)
                .current_dir(repo)
                .output()
                .unwrap();
            assert!(output.status.success(), "git {args:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["init", "-q", "-b", "main"]);
        git(&[
            "-c",
            "user.email=a@b",
            "-c",
            "user.name=a",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "one",
        ]);
        let head = git(&["rev-parse", "refs/heads/main"]);
        assert_eq!(
            read_checkout_head(repo),
            CheckoutHead::Attached("main".into())
        );
        assert_eq!(read_branch_commit(repo, "main"), Some(head.clone()));
        git(&["pack-refs", "--all"]);
        assert_eq!(read_branch_commit(repo, "main"), Some(head));
        git(&["checkout", "-q", "--detach"]);
        assert_eq!(read_checkout_head(repo), CheckoutHead::Detached);
    }
}

#[cfg(test)]
mod operation_budget_tests {
    use super::*;

    #[test]
    fn named_export_never_falls_back_to_a_global_export() {
        let temp = tempfile::tempdir().unwrap();
        let jj = JjEnv::with_binary("must-not-run-jj", temp.path());
        let missing = temp.path().join("must-not-load-a-store");
        for result in [
            export_git_verified(&jj, &missing, true, "empty scope", &[]),
            export_git_guarded(&jj, &missing, true, "empty scope", &[]).map_err(String::from),
            export_bookmark_advance(&jj, &missing, true, "", "empty branch"),
            export_bookmark_advance_guarded(&jj, &missing, true, "", "empty branch")
                .map_err(String::from),
        ] {
            let error = result.unwrap_err();
            assert!(is_export_freeze_error(&error), "{error}");
        }
    }

    #[test]
    fn operation_budget_covers_git_export_probes_and_checkout_repair() {
        let temp = tempfile::tempdir().unwrap();
        let jj = JjEnv::with_binary("unused-jj", temp.path())
            .with_operation_budget(std::time::Duration::ZERO);
        let git = ScopedGit(&jj);
        for result in [
            git.rev_parse(temp.path(), vec!["HEAD".into()]),
            git.current_branch(temp.path()),
            git.checkout_status(temp.path()),
            git.checkout_run(temp.path(), vec!["status".into()])
                .map(|_| String::new()),
            root_conflict_scaffolding(Some(&jj), temp.path(), "HEAD").map(|_| String::new()),
            repair_checkout(&git, temp.path(), "main", Default::default()).map(|_| String::new()),
        ] {
            let error = result.unwrap_err();
            assert!(is_jj_timeout_error(&error), "{error}");
        }
    }
}

/// Export exactly the clean bookmarks whose immutable tips the caller observed.
/// The caller holds the store lock and commits native authority before calling;
/// this never moves native bookmarks or rewinds a historical operation.
pub fn export_selected_bookmarks(
    jj: &JjEnv,
    store: &Path,
    expectations: &[(&str, &str)],
) -> Result<(), String> {
    futures::executor::block_on(export_selected_bookmarks_inner(jj, store, expectations))
}

pub(crate) async fn export_selected_bookmarks_inner(
    jj: &JjEnv,
    store: &Path,
    expectations: &[(&str, &str)],
) -> Result<(), String> {
    use jj_lib::backend::CommitId;
    use jj_lib::ref_name::RefName;
    use jj_lib::repo::Repo as _;
    if expectations.is_empty()
        || expectations
            .iter()
            .any(|(name, tip)| name.is_empty() || tip.is_empty())
    {
        return Err(format!(
            "{EXPORT_FREEZE_MSG} (scoped git export): named export requires nonempty exact expectations"
        ));
    }
    let repo = crate::load_repo_at_head(store)
        .await
        .map_err(|e| e.to_string())?;
    for (name, tip) in expectations {
        let id = CommitId::try_from_hex(tip)
            .filter(|id| id.hex() == *tip)
            .ok_or_else(|| format!("invalid immutable export tip: {tip}"))?;
        if repo
            .view()
            .get_local_bookmark(RefName::new(name))
            .as_normal()
            != Some(&id)
        {
            return Err(format!(
                "scoped export refused: native bookmark `{name}` no longer names {tip}"
            ));
        }
        let commit = repo.store().get_commit(&id).map_err(|e| e.to_string())?;
        crate::require_clean_logical_tree(&commit.tree(), &format!("export target `{name}`"))
            .await?;
    }
    let git_repo = jj_lib::git::get_git_repo(repo.store()).map_err(|e| e.to_string())?;
    let mut tx = repo.start_transaction();
    let export = with_checkout_head_preserved(jj, store, || {
        super::packed_refs::with_packed_refs_patience_for(
            jj,
            PackedRefs::JjStore(store),
            "scoped git export",
            || {
                let stats = jj_lib::git::export_some_refs(tx.repo_mut(), |kind, symbol| {
                    matches!(kind, jj_lib::git::GitRefKind::Bookmark)
                        && symbol.remote == jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO
                        && expectations
                            .iter()
                            .any(|(name, _)| *name == symbol.name.as_str())
                })
                .map_err(|error| export_error_chain(&error))?;
                if stats.failed_bookmarks.is_empty() {
                    Ok(())
                } else {
                    // FailedToSet/FailedToDelete retain the typed source chain.
                    // Debug output loses the displayed packed-ref lock diagnosis
                    // that the canonical retry policy and classifier both consume.
                    Err(stats
                        .failed_bookmarks
                        .iter()
                        .map(|(symbol, reason)| {
                            format!("{}: {}", symbol.name.as_str(), export_error_chain(reason))
                        })
                        .collect::<Vec<_>>()
                        .join("\n"))
                }
            },
        )
    });
    // Even a partial export records exactly the refs it did move; one that
    // moved nothing writes no operation, as `run_export`'s named path does.
    if tx.repo().has_changes() {
        tx.commit("export selected clean bookmarks".to_string())
            .await
            .map_err(|e| format!("scoped export bookkeeping failed: {e}"))?;
    }
    export?;
    for (name, tip) in expectations {
        let read = jj.command_output(
            cairn_platform::env::git()
                .arg("--git-dir")
                .arg(git_repo.path())
                .args(["rev-parse", "--verify", &format!("refs/heads/{name}")]),
            std::time::Duration::from_secs(30),
            "verify scoped export",
        )?;
        if !read.status.success() || String::from_utf8_lossy(&read.stdout).trim() != *tip {
            return Err(format!(
                "scoped export verification failed: refs/heads/{name} is not {tip}"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod scoped_export_error_tests;
