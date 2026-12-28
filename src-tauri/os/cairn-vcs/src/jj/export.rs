use super::*;
use crate::checkout::{is_object_id, repair_checkout, CheckoutGit, CheckoutRepairPolicy};
use cairn_platform::services::GitOutput;
use jj_lib::object_id::ObjectId as _;
use std::path::{Path, PathBuf};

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
        let output = self.run_raw(
            repo,
            vec![
                // WHY: a read must not take `index.lock` for the stat-cache write-back.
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

struct CheckoutHeadBefore {
    branch: String,
    branch_commit: String,
}

pub fn export_git_preserving_checkout(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
) -> Result<(), String> {
    export_git_scoped(jj, export_cwd, ignore_working_copy, ctx, &[], None).map_err(String::from)
}

pub fn export_git_verified(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
    expect: &[(&str, &str)],
) -> Result<(), String> {
    export_git_guarded(jj, export_cwd, ignore_working_copy, ctx, expect).map_err(String::from)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExportError {
    ConflictScaffolding {
        branch: String,
        commit: String,
        entries: Vec<String>,
    },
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
    // WHY: "could not check" must never read as "checked and fine", so an expectation
    // with no backing checkout fails closed before anything is exported.
    if !expect.is_empty() {
        let Some(repo) = checkout.as_deref() else {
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

pub const CONFLICT_SCAFFOLDING_EXPORT_REFUSAL: &str =
    "export refused: the commit carries jj conflict scaffolding";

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

fn refuse_scaffolded_ref_moves(
    git: &ScopedGit<'_>,
    repo: &Path,
    ctx: &str,
    expect: &[(&str, &str)],
) -> Result<(), ExportError> {
    for (branch, commit) in expect {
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

fn run_export(
    jj: &JjEnv,
    export_cwd: &Path,
    ignore_working_copy: bool,
    ctx: &str,
    expect: &[(&str, &str)],
    preloaded: Option<std::sync::Arc<jj_lib::repo::ReadonlyRepo>>,
) -> Result<String, String> {
    let protected = super::declared_origin_authority(export_cwd);
    if expect.iter().any(|(branch, _)| protected.contains(*branch)) {
        return Err(format!(
            "{ctx}: export would modify the project's local default branch"
        ));
    }
    if !expect.is_empty() || !protected.is_empty() {
        let mut preloaded = preloaded;
        return super::packed_refs::with_packed_refs_patience_for(
            jj,
            super::PackedRefs::JjStore(export_cwd),
            ctx,
            || {
                // WHY: a retry follows a lost lock race, after which the store is read again.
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
                        if expect.is_empty() {
                            !protected.contains(symbol.name.as_str())
                        } else {
                            named_git_bookmark(kind, symbol, expect)
                        }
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
                    // WHY: verification exports run outside the store lock, so an
                    // unconditional commit would split the operation log under a
                    // concurrent locked writer.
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
    // WHY: the store transaction has already committed, so losing `packed-refs.lock` here
    // would roll back a publication that applied; `jj git export` is idempotent.
    super::packed_refs::with_packed_refs_patience_for(
        jj,
        super::PackedRefs::JjStore(export_cwd),
        ctx,
        || {
            let stderr = jj
                .run_capturing_stderr(export_cwd, args, ctx)
                .map(|(_, stderr)| stderr)?;
            // WHY: `jj git export` reports a ref it could not write on stderr and still exits 0.
            if super::packed_refs_lock_error(&stderr) {
                return Err(stderr);
            }
            Ok(stderr)
        },
    )
}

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

#[derive(Debug, PartialEq, Eq)]
enum RefMismatch {
    Frozen,
    Superseded { current: String },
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
    // WHY: a caller verifying outside the store lock can read the bookmark just before a
    // publication advances it, so only a bookmark still at `expected` is a freeze.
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

pub fn remote_bookmark_names(
    store: &Path,
    remote: &str,
) -> Result<std::collections::BTreeSet<String>, String> {
    snapshot_remote(store, remote).map(|snapshot| snapshot.names())
}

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

pub(crate) fn snapshot_remote(store: &Path, remote: &str) -> Result<RemoteSnapshot, String> {
    futures::executor::block_on(async {
        let settled = crate::repo_cache::settled_view(store)
            .await
            .map_err(|error| error.to_string())?;
        Ok(remote_state(&settled.view, remote))
    })
}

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
        // WHY: compare-and-swap against the targets read after the import, so a publication
        // landing in between makes the re-point refuse rather than move the bookmark back.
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

pub(crate) fn export_bookmark_advance(
    jj: &JjEnv,
    cwd: &Path,
    ignore_working_copy: bool,
    branch: &str,
    ctx: &str,
) -> Result<(), String> {
    export_bookmark_advance_guarded(jj, cwd, ignore_working_copy, branch, ctx).map_err(String::from)
}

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

pub fn repository_directory(cwd: &Path) -> Option<PathBuf> {
    std::fs::canonicalize(super::worktree::jj_repo_dir(cwd)?).ok()
}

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
    git_dir.exists().then_some(checkout)
}

fn snapshot_checkout_head(git: &ScopedGit<'_>, repo: &Path) -> Option<CheckoutHeadBefore> {
    // WHY: read from disk first: this runs under the store lock, and on a loaded host each
    // `git` spawn costs about a second.
    let branch = match read_checkout_head(repo) {
        CheckoutHead::Detached => return None,
        CheckoutHead::Attached(branch) => branch,
        CheckoutHead::Unreadable => {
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

#[derive(Debug, PartialEq, Eq)]
enum CheckoutHead {
    Attached(String),
    Detached,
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

pub fn backing_branch_heads(
    store: &Path,
) -> Result<std::collections::BTreeMap<String, String>, String> {
    let repo = resolve_backing_checkout(store)
        .ok_or_else(|| format!("no backing git checkout resolved for {}", store.display()))?;
    read_branch_heads(&repo)
}

pub(super) fn read_branch_heads(
    repo: &Path,
) -> Result<std::collections::BTreeMap<String, String>, String> {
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
    // WHY: an unmoved branch means this export did not cause the detach; a detached HEAD
    // the export did not cause is never repaired.
    if after_commit == before.branch_commit {
        return;
    }

    // WHY: a failed repair leaves HEAD detached behind the branch with a matching tree; the
    // host's next checkout reconciliation finishes it.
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
        assert_timeout(
            judge_ref_mismatch(&jj, temp.path(), temp.path(), "main", A, Some(B)).unwrap_err(),
        );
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
