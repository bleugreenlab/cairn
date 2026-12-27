use super::combine::{self, log_lines, OrderingCheck};
use super::*;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::{RefName, RemoteName};
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(test)]
static FAIL_NEXT_LOCAL_BOOKMARKS_AT: AtomicBool = AtomicBool::new(false);

pub fn query_local_bookmarks(
    jj: &JjEnv,
    store: &Path,
    candidates: &[String],
) -> Result<std::collections::HashSet<String>, String> {
    if candidates.is_empty() {
        return Ok(std::collections::HashSet::new());
    }
    let revset = candidates
        .iter()
        .map(|name| format!("bookmarks(exact:{name:?})"))
        .collect::<Vec<_>>()
        .join(" | ");
    let out = jj.run(
        store,
        &[
            "log",
            "-r",
            &revset,
            "--no-graph",
            "-T",
            "local_bookmarks.map(|b| b.name()).join(\"\\n\") ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj log (candidate local bookmarks)",
    )?;
    Ok(out
        .lines()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

pub fn create_bookmark_at(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    revision: &str,
) -> Result<(), String> {
    jj.run(
        store,
        &[
            "bookmark",
            "create",
            branch,
            "-r",
            revision,
            "--ignore-working-copy",
        ],
        "jj bookmark create",
    )
    .map(|_| ())
}

pub fn set_bookmark_at(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    revision: &str,
) -> Result<(), String> {
    jj.run(
        store,
        &[
            "bookmark",
            "set",
            branch,
            "-r",
            revision,
            "--ignore-working-copy",
        ],
        "jj bookmark set",
    )
    .map(|_| ())
}
pub fn bookmark_commit(jj: &JjEnv, store: &Path, branch: &str) -> Option<String> {
    let revset = format!("bookmarks(exact:{:?})", branch);
    revset_commit(jj, store, &revset)
}

// WHY: a lineage test; a squash-merge outside the store (GitHub's) leaves SRC
// off DST's history, so use it only where the store owns the fold.
pub fn bookmark_landed_in(jj: &JjEnv, store: &Path, src: &str, dst: &str) -> bool {
    if src.is_empty() || dst.is_empty() {
        return false;
    }
    let revset = format!("bookmarks(exact:{src:?}) & ::({})", base_revset(store, dst));
    revset_commit(jj, store, &revset).is_some()
}

pub fn local_bookmarks_at(jj: &JjEnv, ws: &Path, rev: &str) -> Result<Vec<String>, String> {
    #[cfg(test)]
    if FAIL_NEXT_LOCAL_BOOKMARKS_AT.swap(false, Ordering::SeqCst) {
        return Err("injected local bookmark read failure".to_string());
    }
    let out = jj.run(
        ws,
        &[
            "log",
            "-r",
            rev,
            "--no-graph",
            "-T",
            "local_bookmarks.map(|b| b.name()).join(\"\\n\") ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj log (local bookmarks at rev)",
    )?;
    Ok(out
        .lines()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

// WHY: one id per line, because a conflicted name resolves to several commits
// and a bare `commit_id` template concatenates them into a non-id.
pub fn revset_commit_checked(
    jj: &JjEnv,
    store: &Path,
    revset: &str,
) -> Result<Option<String>, String> {
    // WHY: always `--ignore-working-copy`: a resolve never needs the working copy,
    // and on a stale workspace anything else fails or snapshots the workspace.
    let output = jj.run(
        store,
        &[
            "log",
            "-r",
            revset,
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj log revset commit",
    )?;
    let mut commits = output
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty());
    let Some(first) = commits.next() else {
        return Ok(None);
    };
    if commits.next().is_some() {
        return Err(format!(
            "jj revset `{revset}` resolved to more than one commit, so it does not name a single \
             revision (a conflicted bookmark name is the usual cause)"
        ));
    }
    Ok(Some(first.to_string()))
}

pub fn bookmark_commit_checked(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    revset_commit_checked(jj, store, &format!("bookmarks(exact:{branch:?})"))
}

pub fn store_base_revision<'a>(store: &Path, branch: &'a str) -> std::borrow::Cow<'a, str> {
    if declared_origin_authority(store).contains(branch) {
        format!("{branch}@origin").into()
    } else {
        branch.into()
    }
}

pub fn base_revset(store: &Path, branch: &str) -> String {
    if declared_origin_authority(store).contains(branch) {
        format!("remote_bookmarks(exact:{branch:?}, exact:\"origin\")")
    } else {
        format!("bookmarks(exact:{branch:?})")
    }
}

pub fn base_commit_checked(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    revset_commit_checked(jj, store, &base_revset(store, branch))
}

pub fn default_base_commit(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    match default_base_remote(store)? {
        Some(remote) => revset_commit_checked(
            jj,
            store,
            &format!("remote_bookmarks(exact:{branch:?}, exact:{remote:?})"),
        ),
        None => bookmark_commit_checked(jj, store, branch),
    }
}

fn default_base_remote(store: &Path) -> Result<Option<&'static str>, String> {
    Ok(super::env::backing_has_origin(store)?.then_some("origin"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedDefaultBase {
    pub origin_authority: bool,
    pub commit: String,
}

pub fn recorded_default_base(store: &Path, branch: &str) -> Result<RecordedDefaultBase, String> {
    let remote = default_base_remote(store)?;
    let coordinate = match remote {
        Some(remote) => format!("{branch}@{remote}"),
        None => branch.to_owned(),
    };
    let context = || {
        format!(
            "read recorded default base `{coordinate}` in {}",
            store.display()
        )
    };
    let name = RefName::new(branch);
    let target_in = |view: &jj_lib::view::View| match remote {
        Some(remote) => view
            .get_remote_bookmark(name.to_remote_symbol(RemoteName::new(remote)))
            .target
            .clone(),
        None => view.get_local_bookmark(name).clone(),
    };
    let target = futures::executor::block_on(async {
        match crate::repo_cache::settled_view(store).await {
            Ok(settled) => Ok(target_in(&settled.view)),
            Err(crate::CoordinateResolutionError::Unsettled { heads }) => {
                crate::repo_cache::unsettled_target(store, &heads, target_in).await
            }
            Err(error) => Err(error.to_string()),
        }
    })
    .map_err(|error| format!("{}: {error}", context()))?;
    let commit = match target.as_resolved() {
        Some(Some(id)) => id.hex(),
        Some(None) => return Err(format!("{}: bookmark is missing", context())),
        None => return Err(format!("{}: bookmark is conflicted", context())),
    };
    Ok(RecordedDefaultBase {
        origin_authority: remote.is_some(),
        commit,
    })
}

pub fn revset_commit(jj: &JjEnv, store: &Path, revset: &str) -> Option<String> {
    match revset_commit_checked(jj, store, revset) {
        Ok(commit) => commit,
        Err(error) => {
            log::debug!("jj revset `{revset}` did not resolve to a single commit: {error}");
            None
        }
    }
}

pub(crate) fn bookmark_name_is_conflicted(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<bool, String> {
    if branch.is_empty() {
        return Ok(false);
    }
    let out = jj.run(
        store,
        &[
            "bookmark",
            "list",
            branch,
            "--ignore-working-copy",
            "-T",
            "if(!remote && self.conflict(), name ++ \"\\n\", \"\")",
        ],
        "jj bookmark list (conflicted-name probe)",
    )?;
    Ok(out.lines().any(|line| line.trim() == branch))
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookmarkReconciliation {
    NoRemote,
    Unchanged {
        commit: String,
    },
    AheadOfOrigin {
        local: String,
        remote: String,
    },
    BehindOrigin {
        local: Option<String>,
        remote: String,
    },
    Diverged {
        local: String,
        remote: String,
    },
    ConflictedUserWork {
        remote: String,
    },
}

pub fn reconcile_tracked_bookmark(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<BookmarkReconciliation, String> {
    if branch.is_empty() || !super::env::backing_has_origin(store)? {
        return Ok(BookmarkReconciliation::NoRemote);
    }
    import_git_with_remote_authority(jj, store, branch)?;

    let remote_ref = format!("{branch}@origin");
    let Some(remote) = revset_commit(jj, store, &remote_ref) else {
        log::debug!(
            "jj reconcile: `{remote_ref}` does not resolve in the store; nothing to reconcile"
        );
        return Ok(BookmarkReconciliation::NoRemote);
    };

    if bookmark_name_is_conflicted(jj, store, branch)? {
        return Ok(BookmarkReconciliation::ConflictedUserWork { remote });
    }
    let local = bookmark_commit_checked(jj, store, branch)?;
    Ok(match local {
        Some(local) if local == remote => BookmarkReconciliation::Unchanged { commit: remote },
        Some(local) if revset_descends_from(jj, store, &local, &remote) => {
            BookmarkReconciliation::AheadOfOrigin { local, remote }
        }
        Some(local) if !revset_descends_from(jj, store, &remote, &local) => {
            BookmarkReconciliation::Diverged { local, remote }
        }
        local => BookmarkReconciliation::BehindOrigin { local, remote },
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OriginFastForward {
    Current { local: String },
    Advanced { from: String, to: String },
    Settled { sides: Vec<String>, to: String },
    Superseded { local: String, remote: String },
    Diverged { local: String, remote: String },
    NoBookmark,
}

impl OriginFastForward {
    pub fn settled_head(&self) -> Option<&str> {
        match self {
            Self::Current { local } => Some(local),
            Self::Advanced { to, .. } | Self::Settled { to, .. } => Some(to),
            Self::Superseded { .. } | Self::Diverged { .. } | Self::NoBookmark => None,
        }
    }
}

pub const ORIGIN_SCAFFOLDING_REFUSAL: &str = "origin fast-forward refused";

pub fn fast_forward_branch_from_origin(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    observed: &str,
) -> Result<OriginFastForward, String> {
    if declared_origin_authority(store).contains(branch) {
        return Err(format!(
            "refusing to move the project's local default branch `{branch}`"
        ));
    }
    let checkout = super::export::resolve_backing_checkout(store).ok_or_else(|| {
        format!(
            "fast-forward `{branch}` from origin: no backing checkout resolved for {}",
            store.display()
        )
    })?;
    let answer = judge_and_take_origin_copy(jj, store, &checkout, branch, observed);
    let _ = jj.command_output(
        cairn_platform::env::git()
            .args(["update-ref", "-d", &origin_observation_ref(branch)])
            .current_dir(&checkout),
        JJ_DEFAULT_TIMEOUT,
        "git update-ref (delete origin observation)",
    );
    answer
}

fn judge_and_take_origin_copy(
    jj: &JjEnv,
    store: &Path,
    checkout: &Path,
    branch: &str,
    observed: &str,
) -> Result<OriginFastForward, String> {
    let (local, sides) = if bookmark_name_is_conflicted(jj, store, branch)? {
        let sides = crate::local_bookmark_targets(store, branch)?;
        let lacking: Vec<&str> = sides
            .iter()
            .map(String::as_str)
            .filter(|side| *side != observed && !git_is_ancestor(jj, checkout, side, observed))
            .collect();
        if sides.is_empty() || !lacking.is_empty() {
            return Err(format!(
                "`{branch}`'s {CONFLICTED_NAME_REFUSAL} in the store ({}), and origin's {observed} \
                 does not contain {}, so taking it would drop that version. Combine them with a \
                 two-parent merge, which drops and rewrites nothing: `merge-origin` on the \
                 branch's rebase page",
                if sides.is_empty() {
                    "no version is readable".to_string()
                } else {
                    format!("versions {}", sides.join(" and "))
                },
                if lacking.is_empty() {
                    "any of them".to_string()
                } else {
                    lacking.join(" or ")
                }
            ));
        }
        (None, sides)
    } else {
        let Some(local) = bookmark_commit_checked(jj, store, branch)? else {
            return Ok(OriginFastForward::NoBookmark);
        };
        if local == observed || git_is_ancestor(jj, checkout, observed, &local) {
            return Ok(OriginFastForward::Current { local });
        }
        (Some(local.clone()), vec![local])
    };
    if let Some(local) = local
        .clone()
        .filter(|local| !git_is_ancestor(jj, checkout, local, observed))
    {
        let remote = observed.to_string();
        return Ok(
            match origin_copy_is_superseded(jj, store, branch, &local, observed) {
                Ok(true) => OriginFastForward::Superseded { local, remote },
                Ok(false) => OriginFastForward::Diverged { local, remote },
                Err(error) => {
                    log::debug!(
                        "fast-forward `{branch}` from origin: could not tell whether origin's \
                         {observed} is the store's own replaced publication, so it is treated as \
                         diverged: {error}"
                    );
                    OriginFastForward::Diverged { local, remote }
                }
            },
        );
    }

    let scaffolding = super::export::root_conflict_scaffolding(Some(jj), checkout, observed)
        .map_err(|error| {
            format!(
                "fast-forward `{branch}` from origin: origin's {observed} could not be checked for \
                 jj conflict scaffolding, and an unchecked tree is not a clean one: {error}"
            )
        })?;
    if !scaffolding.is_empty() {
        return Err(format!(
            "{ORIGIN_SCAFFOLDING_REFUSAL}: origin's `{branch}` at {observed} carries \
             jj conflict scaffolding ({}); nothing was taken. Repair the tree on origin, then retry.",
            scaffolding.join(", ")
        ));
    }
    let tracking = format!("refs/remotes/origin/{branch}");
    let tracking_before = jj
        .command_output(
            cairn_platform::env::git()
                .args(["rev-parse", "--verify", "--quiet", &tracking])
                .current_dir(checkout),
            JJ_DEFAULT_TIMEOUT,
            "git rev-parse (origin tracking ref)",
        )?
        .stdout;
    let tracking_before = String::from_utf8_lossy(&tracking_before).trim().to_string();
    let head_before = match &local {
        Some(local) => Some(local.clone()),
        None => {
            let head = jj
                .command_output(
                    cairn_platform::env::git()
                        .args([
                            "rev-parse",
                            "--verify",
                            "--quiet",
                            &format!("refs/heads/{branch}"),
                        ])
                        .current_dir(checkout),
                    JJ_DEFAULT_TIMEOUT,
                    "git rev-parse (conflicted branch ref)",
                )?
                .stdout;
            Some(String::from_utf8_lossy(&head).trim().to_string()).filter(|head| !head.is_empty())
        }
    };
    let (recorded, _) = crate::recorded_origin_bookmark(store, branch)?;
    let git_writes = [
        super::leased_push::GitRefWrite {
            name: tracking,
            prior: (!tracking_before.is_empty()).then_some(tracking_before),
            written: Some(observed.to_string()),
            by_transaction: false,
        },
        super::leased_push::GitRefWrite {
            name: format!("refs/heads/{branch}"),
            prior: head_before,
            written: Some(observed.to_string()),
            by_transaction: true,
        },
    ];
    let record = crate::OriginRecord {
        branch: branch.to_string(),
        expected: recorded,
        target: Some(observed.to_string()),
        advance_local_from: Some(sides.clone()),
    };
    let outcome = super::export::with_checkout_head_preserved(jj, store, || {
        super::leased_push::record_with_rollback(
            jj,
            checkout,
            store,
            &git_writes,
            super::leased_push::StoreRecord::Origin(std::slice::from_ref(&record)),
            &format!("take origin's fast-forward of {branch}"),
        )
    })
    .map_err(|error| format!("fast-forward `{branch}` from origin: {error}"))?;
    let unverified = match outcome {
        super::leased_push::RecordOutcome::CommittedUnverified { note } => Some(note),
        super::leased_push::RecordOutcome::Committed => {
            verify_taken_branch(jj, store, checkout, branch, observed).err()
        }
    };
    let from = sides.join(" and ");
    if let Some(note) = unverified {
        log::warn!(
            "store bookmark `{branch}` fast-forwarded from {from} to origin's {observed}, but \
             it could not be verified: {note}"
        );
    }
    log::info!("store bookmark `{branch}` fast-forwarded from {from} to origin's {observed}");
    Ok(match local {
        Some(local) => OriginFastForward::Advanced {
            from: local,
            to: observed.to_string(),
        },
        None => OriginFastForward::Settled {
            sides,
            to: observed.to_string(),
        },
    })
}

pub fn import_agent_ref_at(
    jj: &JjEnv,
    store: &Path,
    bookmark: &str,
    commit: &str,
    contribution_id: &str,
) -> Result<(), String> {
    let checkout = super::export::resolve_backing_checkout(store).ok_or_else(|| {
        format!(
            "mint `{bookmark}` at the adopted tip: no backing checkout resolved for {}",
            store.display()
        )
    })?;
    let answer = import_adopted_tip(jj, store, &checkout, bookmark, commit, contribution_id);
    let removed = delete_contribution_observation(store, contribution_id);
    match (answer, removed) {
        (Ok(()), Ok(())) => Ok(()),
        (Ok(()), Err(error)) => {
            log::warn!(
                "`{bookmark}` minted at {commit}, but its observation ref was not deleted: {error}"
            );
            Ok(())
        }
        (Err(error), _) => Err(error),
    }
}

fn import_adopted_tip(
    jj: &JjEnv,
    store: &Path,
    checkout: &Path,
    bookmark: &str,
    commit: &str,
    contribution_id: &str,
) -> Result<(), String> {
    let observation = contribution_observation_ref(contribution_id);
    let observed = super::leased_push::git_ref(jj, checkout, &observation)?;
    if observed.as_deref() != Some(commit) {
        return Err(format!(
            "the adopted tip {commit} is not what `{observation}` holds ({}); nothing was \
             written. Re-adopt so the operator accepts the current tip",
            observed.as_deref().unwrap_or("<absent>")
        ));
    }
    let local = crate::local_bookmark_targets(store, bookmark)?;
    if !local.is_empty() {
        return Err(format!(
            "`{bookmark}` already exists in the store at {}; nothing was written",
            local.join(" and ")
        ));
    }
    let head = format!("refs/heads/{bookmark}");
    if let Some(existing) = super::leased_push::git_ref(jj, checkout, &head)? {
        return Err(format!(
            "`{head}` already exists in the backing repository at {existing}; nothing was written"
        ));
    }
    let outcome = super::leased_push::record_with_rollback(
        jj,
        checkout,
        store,
        &[super::leased_push::GitRefWrite {
            name: head,
            prior: None,
            written: Some(commit.to_string()),
            by_transaction: false,
        }],
        super::leased_push::StoreRecord::LocalImport {
            branch: bookmark,
            target: commit,
        },
        &format!("mint {bookmark} at the adopted contribution tip"),
    )
    .map_err(|error| format!("mint `{bookmark}` at the adopted tip {commit}: {error}"))?;
    if let super::leased_push::RecordOutcome::CommittedUnverified { note } = outcome {
        log::warn!("`{bookmark}` minted at the adopted tip {commit}, but unverified: {note}");
    }
    log::info!("store bookmark `{bookmark}` minted at the adopted contribution tip {commit}");
    Ok(())
}

fn verify_taken_branch(
    jj: &JjEnv,
    store: &Path,
    checkout: &Path,
    branch: &str,
    observed: &str,
) -> Result<(), String> {
    let now = crate::local_bookmark_targets(store, branch)?;
    let (recorded, tracked) = crate::recorded_origin_bookmark(store, branch)?;
    let exported = jj
        .command_output(
            cairn_platform::env::git()
                .args([
                    "rev-parse",
                    "--verify",
                    "--quiet",
                    &format!("refs/heads/{branch}"),
                ])
                .current_dir(checkout),
            JJ_DEFAULT_TIMEOUT,
            "git rev-parse (taken branch)",
        )?
        .stdout;
    let exported = String::from_utf8_lossy(&exported).trim().to_string();
    if now.as_slice() == [observed]
        && recorded.as_deref() == Some(observed)
        && tracked
        && exported == observed
    {
        return Ok(());
    }
    Err(format!(
        "bookmark {}, {branch}@origin {}{}, refs/heads/{branch} {}",
        now.join(" and "),
        recorded.as_deref().unwrap_or("<absent>"),
        if tracked { "" } else { " (untracked)" },
        if exported.is_empty() {
            "<absent>"
        } else {
            &exported
        }
    ))
}

pub fn origin_copy_is_superseded(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    local: &str,
    remote: &str,
) -> Result<bool, String> {
    match super::origin_copy_is_superseded_with_accepted(
        jj,
        store,
        branch,
        local,
        remote,
        &[],
        JJ_DEFAULT_TIMEOUT,
    ) {
        Ok(answer) => Ok(answer),
        Err(
            super::AdvanceComputeError::UnaccountedRemoteCommits { .. }
            | super::AdvanceComputeError::CoordinatesChanged,
        ) => Ok(false),
        Err(error) => Err(error.to_string()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManagedBranchConvergence {
    Unchanged {
        commit: String,
    },
    AheadOfOrigin {
        local: String,
        remote: String,
    },
    Rebased {
        from: String,
        to: String,
        frontier: String,
    },
}

pub fn converge_managed_branch_after_remote_rewrite(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<ManagedBranchConvergence, String> {
    import_git(jj, store)?;
    if bookmark_name_is_conflicted(jj, store, branch)? {
        match settle_rewritten_base_with_child(jj, store, branch)? {
            RewrittenBaseSettlement::Settled {
                tip,
                rewrite,
                child,
            } => {
                log::info!(
                    "stale publication recovery: settled conflicted `{branch}` on {tip} before \
                     converging"
                );
                let remote = revset_commit_checked(jj, store, &format!("{branch}@origin"))?;
                if remote.as_deref() == Some(child.as_str()) {
                    track_bookmark(jj, store, branch)?;
                    hold_git_ref_to_bookmark(jj, store, branch, &tip)?;
                    return Ok(ManagedBranchConvergence::Rebased {
                        from: child,
                        to: tip,
                        frontier: rewrite,
                    });
                }
            }
            RewrittenBaseSettlement::Declined { reason } => log::debug!(
                "stale publication recovery: `{branch}` is conflicted but not a rewritten base \
                 with a child ({reason}); falling back to its exported target"
            ),
        }
    }
    if bookmark_name_is_conflicted(jj, store, branch)? {
        let checkout = super::export::resolve_backing_checkout(store).ok_or_else(|| {
            format!("stale publication recovery refused: bookmark `{branch}` is conflicted and its backing checkout cannot be resolved")
        })?;
        let output = jj.command_output(
            cairn_platform::env::git()
                .args(["rev-parse", &format!("refs/heads/{branch}")])
                .current_dir(checkout),
            JJ_DEFAULT_TIMEOUT,
            "git rev-parse (exported bookmark)",
        )?;
        if !output.status.success() {
            return Err(format!("stale publication recovery refused: bookmark `{branch}` is conflicted and its exported ref is unreadable: {}", String::from_utf8_lossy(&output.stderr).trim()));
        }
        let exported = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let targets = conflicted_bookmark_targets(jj, store, branch)?;
        if targets.iter().filter(|target| *target == &exported).count() != 1 {
            return Err(format!("stale publication recovery refused: bookmark `{branch}` is conflicted and exported commit {exported} is not a unique recorded local target ({})", targets.join(", ")));
        }
        set_bookmark_backwards(
            jj,
            store,
            branch,
            &exported,
            "stale publication recovery: retain verified exported local target",
        )?;
    }
    let local = bookmark_commit_checked(jj, store, branch)?.ok_or_else(|| {
        format!("stale publication recovery refused: local bookmark `{branch}` is missing")
    })?;
    let remote_ref = format!("{branch}@origin");
    let remote = revset_commit_checked(jj, store, &remote_ref)?.ok_or_else(|| {
        format!("stale publication recovery refused: remote bookmark `{remote_ref}` is missing")
    })?;
    if local == remote {
        track_bookmark(jj, store, branch)?;
        hold_git_ref_to_bookmark(jj, store, branch, &local)?;
        return Ok(ManagedBranchConvergence::Unchanged { commit: local });
    }
    if revset_descends_from(jj, store, &local, &remote) {
        track_bookmark(jj, store, branch)?;
        hold_git_ref_to_bookmark(jj, store, branch, &local)?;
        return Ok(ManagedBranchConvergence::AheadOfOrigin { local, remote });
    }

    let remote_change = jj
        .run(
            store,
            &[
                "log",
                "-r",
                &remote,
                "--no-graph",
                "-T",
                "change_id ++ \"\\n\"",
                "--ignore-working-copy",
            ],
            "jj log (rewritten remote change id)",
        )?
        .trim()
        .to_string();
    let candidates = jj.run(
        store,
        &[
            "log",
            "-r",
            &format!("::{local} & change_id({remote_change:?})"),
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj log (rewritten remote frontier twins)",
    )?;
    let twins = candidates
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    let frontier = match twins.as_slice() {
        [frontier] => (*frontier).to_string(),
        [] => return Err(format!("stale publication recovery refused: rewritten remote `{remote_ref}` ({remote}) has no change-id twin in `{branch}` ancestry")),
        _ => return Err(format!("stale publication recovery refused: rewritten remote `{remote_ref}` has ambiguous change-id frontier `{remote_change}` ({} local twins: {})", twins.len(), twins.join(", "))),
    };
    if frontier == local {
        return Err("stale publication recovery refused: rewritten origin replaced the local tip and there is no unpublished suffix to preserve".to_string());
    }
    let suffix_roots = jj.run(
        store,
        &[
            "log",
            "-r",
            &format!("children({frontier}) & ::{local}"),
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj log (unpublished suffix root)",
    )?;
    let roots = suffix_roots
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    let suffix_root = match roots.as_slice() {
        [root] => *root,
        _ => return Err(format!("stale publication recovery refused: expected one unpublished suffix above frontier {frontier}, found {}", roots.len())),
    };
    // WHY: `jj rebase -s` rewrites the whole descendant subtree, which would move a
    // delegated child's bookmark without re-exporting its git ref, so any
    // bookmarked descendant outside this branch's ancestry blocks recovery.
    let external_descendants = jj.run(
        store,
        &[
            "log",
            "-r",
            &format!("({suffix_root}:: ~ ::{local}) & bookmarks()"),
            "--no-graph",
            "-T",
            "local_bookmarks.map(|bookmark| bookmark.name()).join(\",\") ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj log (stale publication external descendants)",
    )?;
    let external_bookmarks = external_descendants
        .lines()
        .flat_map(|line| line.split(','))
        .map(str::trim)
        .filter(|name| !name.is_empty() && *name != branch)
        .collect::<std::collections::BTreeSet<_>>();
    if !external_bookmarks.is_empty() {
        return Err(format!(
            "stale publication recovery refused: unpublished suffix of `{branch}` has managed descendant bookmark(s) outside its branch ancestry: {}",
            external_bookmarks.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }

    let suffix_revset = format!("{frontier}..{local}");
    let suffix_change_ids = jj.run(
        store,
        &[
            "log",
            "-r",
            &suffix_revset,
            "--reversed",
            "--no-graph",
            "-T",
            "change_id ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj log (unpublished suffix identities before recovery)",
    )?;
    let pre_tree = sealed_tree_hash_via_git(jj, store, &local)?;
    let pre_op = operation_id(jj, store)?;
    if let Err(error) = jj.run(
        store,
        &[
            "rebase",
            "-s",
            suffix_root,
            "-d",
            &remote,
            "--ignore-working-copy",
        ],
        "jj rebase (stale publication suffix)",
    ) {
        restore_operation(jj, store, &pre_op)?;
        return Err(format!(
            "stale publication recovery failed while rebasing unpublished suffix: {error}"
        ));
    }
    match branch_has_conflict(jj, store, branch) {
        Ok(false) => {}
        Ok(true) => {
            let paths = branch_conflicted_paths(jj, store, branch);
            restore_operation(jj, store, &pre_op).map_err(|restore| {
                format!("stale publication recovery found a conflict, then failed to restore operation {pre_op}: {restore}. The branch may still be rewritten; do not publish it")
            })?;
            hold_git_ref_to_bookmark(jj, store, branch, &local)?;
            return Err(format!("stale publication recovery refused: unpublished suffix conflicts with rewritten origin ({})", paths.join(", ")));
        }
        Err(error) => {
            restore_operation(jj, store, &pre_op).map_err(|restore| {
                format!("stale publication recovery could not inspect the rebased branch ({error}), then failed to restore operation {pre_op}: {restore}. The branch may still be rewritten; do not publish it")
            })?;
            hold_git_ref_to_bookmark(jj, store, branch, &local)?;
            return Err(format!("stale publication recovery could not verify the rebased branch and was rolled back: {error}"));
        }
    }
    let verify = || -> Result<String, String> {
        let to = bookmark_commit_checked(jj, store, branch)?.ok_or_else(|| {
            format!("stale publication recovery lost bookmark `{branch}` after rebase")
        })?;
        if !revset_descends_from(jj, store, &to, &remote) {
            return Err(format!("stale publication recovery verification failed: `{branch}` does not descend from fetched origin after rebase"));
        }
        let post_tree = sealed_tree_hash_via_git(jj, store, &to)?;
        if post_tree != pre_tree {
            return Err(format!("stale publication recovery verification failed: final tree changed from {pre_tree} to {post_tree}"));
        }
        let post_change_ids = jj.run(
            store,
            &[
                "log",
                "-r",
                &format!("{remote}..{to}"),
                "--reversed",
                "--no-graph",
                "-T",
                "change_id ++ \"\\n\"",
                "--ignore-working-copy",
            ],
            "jj log (unpublished suffix identities after recovery)",
        )?;
        if post_change_ids != suffix_change_ids {
            return Err("stale publication recovery verification failed: unpublished suffix change identities or order changed".to_string());
        }
        track_bookmark(jj, store, branch)?;
        hold_git_ref_to_bookmark(jj, store, branch, &to)?;
        Ok(to)
    };
    let to = match verify() {
        Ok(to) => to,
        Err(error) => {
            restore_operation(jj, store, &pre_op)?;
            hold_git_ref_to_bookmark(jj, store, branch, &local)?;
            return Err(error);
        }
    };
    Ok(ManagedBranchConvergence::Rebased {
        from: local,
        to,
        frontier,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BranchAuthority {
    Origin,
    Store,
}

pub fn repair_conflicted_branch_name(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    authority: BranchAuthority,
) -> Result<Option<String>, NameRepairError> {
    match authority {
        BranchAuthority::Origin => match reconcile_tracked_bookmark(jj, store, branch)? {
            BookmarkReconciliation::Unchanged { commit } => Ok(Some(commit)),
            BookmarkReconciliation::AheadOfOrigin { remote, .. }
            | BookmarkReconciliation::BehindOrigin { remote, .. }
            | BookmarkReconciliation::Diverged { remote, .. }
            | BookmarkReconciliation::ConflictedUserWork { remote } => Ok(Some(remote)),
            BookmarkReconciliation::NoRemote => Ok(None),
        },
        BranchAuthority::Store => repair_conflicted_bookmark_name(jj, store, branch),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookmarkTarget {
    pub commit: String,
    pub change: String,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictedBookmark {
    pub branch: String,
    pub removed: Vec<BookmarkTarget>,
    pub added: Vec<BookmarkTarget>,
}

pub fn describe_conflicted_bookmark(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<Option<ConflictedBookmark>, String> {
    if branch.is_empty() {
        return Ok(None);
    }
    let target = "\"\\t\" ++ c.commit_id() ++ \"\\t\" ++ c.change_id() ++ \"\\t\" ++ \
                  c.description().first_line() ++ \"\\n\"";
    let template = format!(
        "if(!remote && name == {branch:?} && self.conflict(), \
         removed_targets.map(|c| \"-\" ++ {target}).join(\"\") ++ \
         added_targets.map(|c| \"+\" ++ {target}).join(\"\"), \"\")"
    );
    let out = jj.run(
        store,
        &[
            "bookmark",
            "list",
            branch,
            "--ignore-working-copy",
            "-T",
            &template,
        ],
        "jj bookmark list (conflicted bookmark targets)",
    )?;
    let mut conflict = ConflictedBookmark {
        branch: branch.to_string(),
        removed: Vec::new(),
        added: Vec::new(),
    };
    for line in out.lines() {
        let mut fields = line.splitn(4, '\t');
        let (Some(side), Some(commit), Some(change)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        let target = BookmarkTarget {
            commit: commit.trim().to_string(),
            change: change.trim().to_string(),
            description: fields.next().unwrap_or_default().trim().to_string(),
        };
        match side.trim() {
            "-" => conflict.removed.push(target),
            "+" => conflict.added.push(target),
            _ => {}
        }
    }
    Ok((!conflict.added.is_empty()).then_some(conflict))
}

pub const CONFLICTED_NAME_REFUSAL: &str = "name is conflicted";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepairRefusal {
    pub branch: String,
    pub conflict: ConflictedBookmark,
    pub reason: String,
    pub commands: Vec<String>,
}

impl std::fmt::Display for RepairRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "branch `{}` {CONFLICTED_NAME_REFUSAL}: it has unrelated versions of its history in \
             the store ({}), so there is no single tip to settle it on ({})",
            self.branch,
            self.conflict
                .added
                .iter()
                .map(|target| target.commit.as_str())
                .collect::<Vec<_>>()
                .join(" and "),
            self.reason
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NameRepairError {
    Refused(Box<RepairRefusal>),
    Failed(String),
}

impl NameRepairError {
    pub fn refusal(&self) -> Option<&RepairRefusal> {
        match self {
            Self::Refused(refusal) => Some(refusal),
            Self::Failed(_) => None,
        }
    }
}

impl std::fmt::Display for NameRepairError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(refusal) => refusal.fmt(f),
            Self::Failed(error) => f.write_str(error),
        }
    }
}

impl From<String> for NameRepairError {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictedNameOutlook {
    Settleable { how: String, commands: Vec<String> },
    Refused(Box<RepairRefusal>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictedNameAssessment {
    pub conflict: ConflictedBookmark,
    pub bases: Vec<Option<VersionBase>>,
    pub outlook: ConflictedNameOutlook,
}

pub fn assess_conflicted_bookmark_name(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    base_branch: Option<&str>,
) -> Result<Option<ConflictedNameAssessment>, String> {
    let Some(conflict) = describe_conflicted_bookmark(jj, store, branch)? else {
        return Ok(None);
    };
    let bases = base_branch
        .filter(|base| !base.is_empty())
        .map(|base| combine::version_bases(jj, store, &conflict, base))
        .unwrap_or_default();
    let outlook = conflicted_name_outlook(jj, store, &conflict)?;
    Ok(Some(ConflictedNameAssessment {
        conflict,
        bases,
        outlook,
    }))
}

fn conflicted_name_outlook(
    jj: &JjEnv,
    store: &Path,
    conflict: &ConflictedBookmark,
) -> Result<ConflictedNameOutlook, String> {
    let added = conflict
        .added
        .iter()
        .map(|target| target.commit.clone())
        .collect::<Vec<_>>();
    if let Some(winner) = target_containing_the_rest(jj, store, &added) {
        let how = format!("settle on `{winner}`, which contains every other version");
        let commands = Vec::new();
        return Ok(ConflictedNameOutlook::Settleable { how, commands });
    }
    match combine::find_twin_stack(jj, store, conflict) {
        Ok(Some(stack)) if stack.referenced_by.is_empty() => {
            return Ok(ConflictedNameOutlook::Settleable {
                how: format!(
                    "keep `{}`, which already carries every change of `{}`, and abandon the {} \
                     twin commit(s) `{}` holds",
                    stack.keep,
                    stack.drop,
                    stack.twins.len(),
                    stack.drop
                ),
                commands: Vec::new(),
            })
        }
        Ok(Some(stack)) => {
            return Ok(ConflictedNameOutlook::Refused(Box::new(repair_refusal(
                jj,
                store,
                conflict.clone(),
                twin_refusal_reason(&stack),
            ))))
        }
        Ok(None) => {}
        Err(error) => log::warn!(
            "jj repair: could not tell whether `{}`'s versions are twins: {error}",
            conflict.branch
        ),
    }
    let outlook = match rewritten_base_with_child(jj, store, conflict)? {
        Shape::Matches(shape)
            if combine::replay_revset_in_memory(
                jj,
                store,
                &format!("{}..{}", shape.removed, shape.child),
                &shape.rewrite,
            ) == Some(true) =>
        {
            ConflictedNameOutlook::Refused(Box::new(repair_refusal(
                jj,
                store,
                conflict.clone(),
                format!(
                    "replaying `{}`'s commits onto `{}` conflicts when tried in memory",
                    shape.child, shape.rewrite
                ),
            )))
        }
        Shape::Matches(shape) => ConflictedNameOutlook::Settleable {
            how: format!(
                "replay {} commit(s) of `{}` onto `{}`, the rewrite of their old parent `{}`",
                shape.suffix.len(),
                shape.child,
                shape.rewrite,
                shape.removed
            ),
            commands: repair_refusal(jj, store, conflict.clone(), String::new()).commands,
        },
        Shape::Declined(reason) => ConflictedNameOutlook::Refused(Box::new(repair_refusal(
            jj,
            store,
            conflict.clone(),
            reason,
        ))),
    };
    Ok(outlook)
}

fn twin_refusal_reason(stack: &TwinStack) -> String {
    format!(
        "every commit `{}` has over `{}` has a content-identical twin in it, but {} still \
         reference(s) those {} commit(s), so the store will not abandon them itself",
        stack.drop,
        stack.keep,
        stack.referenced_by.join(", "),
        stack.twins.len()
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TwinSettlement {
    Settled { tip: String, abandoned: usize },
    Referenced { reason: String },
    NotTwins,
}

pub fn settle_twin_stack(jj: &JjEnv, store: &Path, branch: &str) -> Result<TwinSettlement, String> {
    let Some(conflict) = describe_conflicted_bookmark(jj, store, branch)? else {
        return Ok(TwinSettlement::NotTwins);
    };
    let Some(stack) = combine::find_twin_stack(jj, store, &conflict)? else {
        return Ok(TwinSettlement::NotTwins);
    };
    if !stack.referenced_by.is_empty() {
        return Ok(TwinSettlement::Referenced {
            reason: twin_refusal_reason(&stack),
        });
    }
    let pre_op = operation_id(jj, store)?;
    let rewrite = set_bookmark_backwards(
        jj,
        store,
        branch,
        &stack.keep,
        "jj repair: settle twin stack",
    )
    .and_then(|()| {
        jj.run(
            store,
            &["abandon", &stack.twins.join(" | "), "--ignore-working-copy"],
            "jj abandon (twin stack)",
        )
        .map(|_| ())
    });
    if let Err(error) = rewrite {
        restore_operation(jj, store, &pre_op)?;
        return Err(error);
    }
    hold_git_ref_to_bookmark(jj, store, branch, &stack.keep)?;
    if bookmark_name_is_conflicted(jj, store, branch)? {
        return Err(format!(
            "branch `{branch}` is still conflicted after settling on `{}` and abandoning `{}`'s \
             twins",
            stack.keep, stack.drop
        ));
    }
    let after = bookmark_commit(jj, store, branch);
    if after.as_deref() != Some(stack.keep.as_str()) {
        return Err(format!(
            "branch `{branch}` did not settle on `{}`: it is at {} instead",
            stack.keep,
            after.as_deref().unwrap_or("no single commit")
        ));
    }
    log::info!(
        "jj repair: bookmark `{branch}` held twin stacks; kept {} and abandoned {} twin \
         commit(s) of {}",
        stack.keep,
        stack.twins.len(),
        stack.drop
    );
    Ok(TwinSettlement::Settled {
        tip: stack.keep,
        abandoned: stack.twins.len(),
    })
}

fn target_containing_the_rest(jj: &JjEnv, store: &Path, targets: &[String]) -> Option<String> {
    targets
        .iter()
        .find(|candidate| {
            targets.iter().all(|other| {
                other == *candidate || revset_descends_from(jj, store, candidate, other)
            })
        })
        .cloned()
}

struct RewrittenBaseWithChild {
    removed: String,
    rewrite: String,
    child: String,
    child_change: String,
    suffix: Vec<String>,
}

enum Shape {
    Matches(RewrittenBaseWithChild),
    Declined(String),
}

fn rewritten_base_with_child(
    jj: &JjEnv,
    store: &Path,
    conflict: &ConflictedBookmark,
) -> Result<Shape, String> {
    let ([removed], [first, second]) = (conflict.removed.as_slice(), conflict.added.as_slice())
    else {
        return Ok(Shape::Declined(format!(
            "its versions are not one rewritten commit and one child of that commit's earlier \
             form ({} removed, {} added)",
            conflict.removed.len(),
            conflict.added.len()
        )));
    };
    let is_rewrite = |target: &BookmarkTarget| {
        target.change == removed.change && target.commit != removed.commit
    };
    let (rewrite, child) = match (is_rewrite(first), is_rewrite(second)) {
        (true, false) => (first, second),
        (false, true) => (second, first),
        _ => {
            return Ok(Shape::Declined(
                "neither version is a rewrite of the commit both moved away from".to_string(),
            ))
        }
    };
    if !revset_descends_from(jj, store, &child.commit, &removed.commit) {
        return Ok(Shape::Declined(format!(
            "`{}` was not built on `{}`, the commit both versions moved away from",
            child.commit, removed.commit
        )));
    }
    if revset_descends_from(jj, store, &child.commit, &rewrite.commit)
        || revset_descends_from(jj, store, &rewrite.commit, &child.commit)
    {
        return Ok(Shape::Declined(format!(
            "`{}` and `{}` are already in one line of history",
            child.commit, rewrite.commit
        )));
    }
    let suffix_revset = format!("{}..{}", removed.commit, child.commit);
    let suffix = log_lines(jj, store, &suffix_revset, "commit_id")?;
    if suffix.is_empty() {
        return Ok(Shape::Declined(format!(
            "`{}` adds no commits over `{}`",
            child.commit, removed.commit
        )));
    }
    let shared = log_lines(
        jj,
        store,
        &format!(
            "({suffix_revset}) & {}",
            combine::foreign_ancestry(&conflict.branch)
        ),
        "commit_id",
    )?;
    if !shared.is_empty() {
        return Ok(Shape::Declined(format!(
            "commits between `{}` and `{}` are already held by another branch ({}), and \
             replaying them would rewrite it",
            removed.commit,
            child.commit,
            shared.join(", ")
        )));
    }
    if super::conflict::revset_has_conflict(jj, store, &suffix_revset)? {
        return Ok(Shape::Declined(format!(
            "commits between `{}` and `{}` already carry a conflict",
            removed.commit, child.commit
        )));
    }
    let suffix_changes = log_lines(jj, store, &suffix_revset, "change_id")?;
    let carried = suffix_changes
        .iter()
        .map(|change| format!("change_id({change})"))
        .collect::<Vec<_>>()
        .join(" | ");
    if !log_lines(
        jj,
        store,
        &format!("::{} & ({carried})", rewrite.commit),
        "commit_id",
    )?
    .is_empty()
    {
        return Ok(Shape::Declined(format!(
            "`{}` already carries some of `{}`'s commits",
            rewrite.commit, child.commit
        )));
    }
    let built_on = log_lines(
        jj,
        store,
        &format!("descendants({suffix_revset}) ~ ({suffix_revset})"),
        "commit_id",
    )?;
    if !built_on.is_empty() {
        return Ok(Shape::Declined(format!(
            "other work is built on `{}`'s commits ({}), and replaying them would move it",
            child.commit,
            built_on.join(", ")
        )));
    }
    Ok(Shape::Matches(RewrittenBaseWithChild {
        removed: removed.commit.clone(),
        rewrite: rewrite.commit.clone(),
        child: child.commit.clone(),
        child_change: child.change.clone(),
        suffix,
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RewrittenBaseSettlement {
    Settled {
        tip: String,
        rewrite: String,
        child: String,
    },
    Declined {
        reason: String,
    },
}

pub fn settle_rewritten_base_with_child(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<RewrittenBaseSettlement, String> {
    let Some(conflict) = describe_conflicted_bookmark(jj, store, branch)? else {
        return Ok(RewrittenBaseSettlement::Declined {
            reason: "the name is not conflicted".to_string(),
        });
    };
    let shape = match rewritten_base_with_child(jj, store, &conflict)? {
        Shape::Matches(shape) => shape,
        Shape::Declined(reason) => return Ok(RewrittenBaseSettlement::Declined { reason }),
    };
    let RewrittenBaseWithChild {
        removed,
        rewrite,
        child,
        child_change,
        suffix,
    } = shape;

    let pre_op = operation_id(jj, store)?;
    if let Err(error) = jj.run(
        store,
        &[
            "rebase",
            "-r",
            &format!("{removed}..{child}"),
            "-d",
            &rewrite,
            "--ignore-working-copy",
        ],
        "jj rebase (settle rewritten base with child)",
    ) {
        restore_operation(jj, store, &pre_op)?;
        return Err(error);
    }
    let replayed = format!("{rewrite}:: & change_id({child_change})");
    let tip = match revset_commit_checked(jj, store, &replayed) {
        Ok(Some(tip)) => tip,
        Ok(None) => {
            restore_operation(jj, store, &pre_op)?;
            return Err(format!(
                "replaying `{child}` onto `{rewrite}` left no single commit at `{replayed}`"
            ));
        }
        Err(error) => {
            restore_operation(jj, store, &pre_op)?;
            return Err(error);
        }
    };
    match super::conflict::revset_has_conflict(jj, store, &format!("{rewrite}..{tip}")) {
        Ok(false) => {}
        Ok(true) => {
            restore_operation(jj, store, &pre_op)?;
            return Ok(RewrittenBaseSettlement::Declined {
                reason: format!("replaying `{child}`'s commits onto `{rewrite}` conflicts"),
            });
        }
        Err(error) => {
            restore_operation(jj, store, &pre_op)?;
            return Err(error);
        }
    }
    set_bookmark_backwards(
        jj,
        store,
        branch,
        &tip,
        "jj repair: settle rewritten base with child",
    )?;
    hold_git_ref_to_bookmark(jj, store, branch, &tip)?;
    if bookmark_name_is_conflicted(jj, store, branch)? {
        return Err(format!(
            "branch `{branch}` is still conflicted after replaying `{child}` onto `{rewrite}` as \
             `{tip}`"
        ));
    }
    log::info!(
        "jj repair: bookmark `{branch}` held a rewritten base ({removed}→{rewrite}) and a child of \
         its pre-rewrite twin ({child}); replayed {} commit(s) onto {rewrite} as {tip}",
        suffix.len()
    );
    Ok(RewrittenBaseSettlement::Settled {
        tip,
        rewrite,
        child,
    })
}

pub(crate) fn repair_refusal(
    jj: &JjEnv,
    store: &Path,
    conflict: ConflictedBookmark,
    reason: String,
) -> RepairRefusal {
    let twins = combine::find_twin_stack(jj, store, &conflict).unwrap_or_else(|error| {
        log::warn!(
            "jj repair: could not tell whether `{}`'s versions are twins: {error}",
            conflict.branch
        );
        None
    });
    let commands = maintainer_commands(store, &conflict, twins.as_ref(), |keep, replay, fork| {
        let from = match fork {
            Fork::Commit(commit) => commit,
            Fork::Point => keep,
        };
        combine::check_ordering(jj, store, &conflict.branch, from, keep, replay)
    });
    RepairRefusal {
        branch: conflict.branch.clone(),
        conflict,
        reason,
        commands,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fork<'a> {
    Commit(&'a str),
    Point,
}

// WHY: only ever combines versions; with more than two, a pairwise replay plus
// a bookmark move would drop every version outside the pair.
fn maintainer_commands(
    store: &Path,
    conflict: &ConflictedBookmark,
    twins: Option<&TwinStack>,
    check: impl Fn(&str, &str, Fork<'_>) -> OrderingCheck,
) -> Vec<String> {
    let jj_cmd = format!(
        "jj -R {} --ignore-working-copy",
        shell_quote(&store.to_string_lossy())
    );
    let branch = &conflict.branch;
    let removed = conflict
        .removed
        .iter()
        .map(|target| format!(" | {}", target.commit))
        .collect::<String>();
    let mut commands = vec![
        "# Inspect every version of the branch and the commit they moved away from".to_string(),
        format!(
            "{jj_cmd} log -r {}",
            shell_quote(&format!("bookmarks(exact:{branch:?}){removed}"))
        ),
    ];
    let [first, second] = conflict.added.as_slice() else {
        commands.push(format!(
            "# {} versions: combining them means replaying each onto the result of the last, \
             which no fixed command list here can describe safely. Combine them by hand, one at \
             a time, and move the branch only once every version is in its history.",
            conflict.added.len()
        ));
        return commands;
    };
    if let Some(stack) = twins {
        commands.push(format!(
            "# Keep {keep}: every one of the {count} commit(s) {drop} has over it has a twin in it \
             (same change, same description, same content once replayed onto the twin's parent), \
             so replaying either version onto the other would only copy them again. Move the \
             branch to {keep}, then abandon {drop}'s copies.",
            keep = stack.keep,
            drop = stack.drop,
            count = stack.twins.len(),
        ));
        commands.push(format!(
            "{jj_cmd} bookmark set {} --allow-backwards -r {}",
            shell_quote(branch),
            stack.keep
        ));
        commands.push(format!(
            "{jj_cmd} abandon {}",
            shell_quote(&stack.twins_revset())
        ));
        return commands;
    }
    // WHY: the other version's commits since the removed target are exactly its own
    // work; replaying the rewrite's ancestry would drag in what it was rewritten onto.
    let rewritten = |target: &BookmarkTarget| match conflict.removed.as_slice() {
        [removed] => target.change == removed.change && target.commit != removed.commit,
        _ => false,
    };
    let orderings = match (
        rewritten(first),
        rewritten(second),
        conflict.removed.as_slice(),
    ) {
        (true, false, [removed]) => vec![(first, second, Fork::Commit(&removed.commit))],
        (false, true, [removed]) => vec![(second, first, Fork::Commit(&removed.commit))],
        _ => vec![(first, second, Fork::Point), (second, first, Fork::Point)],
    };
    for (keep, replay, fork) in orderings {
        let conflicts = match check(&keep.commit, &replay.commit, fork) {
            OrderingCheck::Offer { conflicts } => conflicts,
            OrderingCheck::Withhold { why } => {
                commands.push(format!(
                    "# Not offered: keeping {} and replaying {}'s commits onto it, because {why}.",
                    keep.commit, replay.commit
                ));
                continue;
            }
        };
        let tried = match conflicts {
            Some(true) => "tried in memory: conflicts",
            Some(false) => "tried in memory: replays cleanly",
            None => "not tried",
        };
        let from = match fork {
            Fork::Commit(commit) => commit,
            Fork::Point => keep.commit.as_str(),
        };
        commands.push(format!(
            "# Keep {} as the base and replay {}'s own commits onto it ({tried})",
            keep.commit, replay.commit
        ));
        commands.push(format!(
            "{jj_cmd} rebase -r {} -d {}",
            shell_quote(&combine::own_commits_revset(branch, from, &replay.commit)),
            keep.commit
        ));
        commands.push(format!(
            "{jj_cmd} bookmark set {} --allow-backwards -r {}",
            shell_quote(branch),
            shell_quote(&format!("{}:: & change_id({})", keep.commit, replay.change))
        ));
    }
    commands
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub(crate) fn conflicted_bookmark_targets(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<Vec<String>, String> {
    let out = jj.run(
        store,
        &[
            "log",
            "-r",
            &format!("bookmarks(exact:{branch:?})"),
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj log (conflicted bookmark targets)",
    )?;
    Ok(out
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

pub fn repair_conflicted_bookmark_name(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, NameRepairError> {
    if branch.is_empty() || !bookmark_name_is_conflicted(jj, store, branch)? {
        return Ok(None);
    }
    if declared_origin_authority(store).contains(branch) {
        return Err(
            format!("refusing to repair the project's local default branch `{branch}`").into(),
        );
    }
    import_git(jj, store)?;
    if !bookmark_name_is_conflicted(jj, store, branch)? {
        let settled = bookmark_commit(jj, store, branch);
        if let Some(commit) = settled.as_deref() {
            log::info!(
                "jj repair: bookmark `{branch}` name converged on {commit} from the import alone"
            );
            hold_git_ref_to_bookmark(jj, store, branch, commit)?;
        }
        return Ok(settled);
    }

    let targets = conflicted_bookmark_targets(jj, store, branch)?;
    let Some(winner) = target_containing_the_rest(jj, store, &targets) else {
        let reason = match settle_twin_stack(jj, store, branch)? {
            TwinSettlement::Settled { tip, .. } => return Ok(Some(tip)),
            TwinSettlement::Referenced { reason } => reason,
            TwinSettlement::NotTwins => {
                match settle_rewritten_base_with_child(jj, store, branch)? {
                    RewrittenBaseSettlement::Settled { tip, .. } => return Ok(Some(tip)),
                    RewrittenBaseSettlement::Declined { reason } => reason,
                }
            }
        };
        let conflict = describe_conflicted_bookmark(jj, store, branch)?.ok_or_else(|| {
            format!("branch `{branch}` stopped being conflicted while its repair was refusing")
        })?;
        log::error!(
            "jj repair: bookmark `{branch}` holds genuinely divergent targets, none descending \
             from the rest: {:?}. Descriptions: {:?}. Recent store operations: {:?}. Refusing to \
             choose — settling on one would discard the other's commits: {reason}.",
            targets,
            targets
                .iter()
                .map(|commit| commit_summary(jj, store, commit))
                .collect::<Vec<_>>(),
            recent_operation_ids(jj, store),
        );
        return Err(NameRepairError::Refused(Box::new(repair_refusal(
            jj, store, conflict, reason,
        ))));
    };

    log::warn!(
        "jj repair: bookmark `{branch}` name is CONFLICTED across {targets:?}; settling on \
         {winner}, which contains every other target"
    );
    set_bookmark_backwards(
        jj,
        store,
        branch,
        &winner,
        "jj repair: settle conflicted bookmark name",
    )?;
    hold_git_ref_to_bookmark(jj, store, branch, &winner)?;

    if bookmark_name_is_conflicted(jj, store, branch)? {
        return Err(format!(
            "branch `{branch}` still has competing versions of its history after being settled on \
             {winner}"
        )
        .into());
    }
    let after = bookmark_commit(jj, store, branch);
    if after.as_deref() != Some(winner.as_str()) {
        return Err(format!(
            "branch `{branch}` did not settle on {winner}: it is at {} instead",
            after.as_deref().unwrap_or("no single commit")
        )
        .into());
    }
    Ok(Some(winner))
}

fn hold_git_ref_to_bookmark(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    commit: &str,
) -> Result<(), String> {
    if declared_origin_authority(store).contains(branch) {
        return Err(format!(
            "refusing to export the project's local default branch `{branch}`"
        ));
    }
    export_git_verified(
        jj,
        store,
        true,
        "export reconciled store-owned bookmark",
        &[(branch, commit)],
    )
}

fn set_bookmark_backwards(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    revision: &str,
    ctx: &str,
) -> Result<(), String> {
    jj.run(
        store,
        &[
            "bookmark",
            "set",
            branch,
            "-r",
            revision,
            "--allow-backwards",
            "--ignore-working-copy",
        ],
        ctx,
    )
    .map(|_| ())
}

fn commit_summary(jj: &JjEnv, store: &Path, commit: &str) -> String {
    jj.run(
        store,
        &[
            "log",
            "-r",
            commit,
            "--no-graph",
            "-T",
            "description.first_line()",
            "--ignore-working-copy",
        ],
        "jj log (commit summary)",
    )
    .unwrap_or_default()
}

fn recent_operation_ids(jj: &JjEnv, store: &Path) -> Vec<String> {
    jj.run(
        store,
        &[
            "op",
            "log",
            "--no-graph",
            "-n",
            "5",
            "-T",
            "id.short() ++ \" \" ++ description ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "jj op log (misposition forensics)",
    )
    .unwrap_or_default()
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty())
    .map(ToOwned::to_owned)
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(commit: &str, change: &str) -> BookmarkTarget {
        BookmarkTarget {
            commit: commit.to_string(),
            change: change.to_string(),
            description: String::new(),
        }
    }

    fn conflict(removed: Vec<BookmarkTarget>, added: Vec<BookmarkTarget>) -> ConflictedBookmark {
        ConflictedBookmark {
            branch: "agent/x".into(),
            removed,
            added,
        }
    }

    fn commands(conflict: &ConflictedBookmark) -> Vec<String> {
        maintainer_commands(Path::new("/store"), conflict, None, |_, _, _| {
            OrderingCheck::Offer { conflicts: None }
        })
    }

    const FOREIGN: &str =
        "::(bookmarks(~exact:\"agent/x\") | remote_bookmarks(~exact:\"agent/x\"))";

    #[test]
    fn three_versions_get_no_command_that_would_drop_one() {
        let lines = commands(&conflict(
            vec![target("0000", "zzzz")],
            vec![
                target("aaaa", "kkkk"),
                target("bbbb", "llll"),
                target("cccc", "mmmm"),
            ],
        ));
        assert!(
            lines.iter().any(|line| line.contains(" log -r ")),
            "{lines:?}"
        );
        assert!(
            !lines
                .iter()
                .any(|line| line.contains(" rebase ") || line.contains(" bookmark set ")),
            "{lines:?}"
        );
    }

    #[test]
    fn two_unrelated_versions_get_both_orderings_without_shared_history() {
        let lines = commands(&conflict(
            vec![target("0000", "zzzz")],
            vec![target("aaaa", "kkkk"), target("bbbb", "llll")],
        ));
        assert!(
            lines.contains(&format!(
                "jj -R '/store' --ignore-working-copy rebase -r '(aaaa..bbbb) ~ {FOREIGN}' -d aaaa"
            )),
            "{lines:#?}"
        );
        assert!(lines.contains(
            &"jj -R '/store' --ignore-working-copy bookmark set 'agent/x' --allow-backwards -r 'aaaa:: & change_id(llll)'"
                .to_string()
        ));
    }

    #[test]
    fn a_withheld_ordering_says_why_and_offers_nothing_to_run() {
        let lines = maintainer_commands(
            Path::new("/store"),
            &conflict(
                vec![target("0000", "zzzz")],
                vec![target("aaaa", "kkkk"), target("bbbb", "llll")],
            ),
            None,
            |keep, _, _| match keep {
                "aaaa" => OrderingCheck::Withhold {
                    why: "`bbbb` sits on a newer base than `aaaa`".into(),
                },
                _ => OrderingCheck::Offer {
                    conflicts: Some(false),
                },
            },
        );
        assert!(
            !lines.iter().any(|line| line.ends_with("-d aaaa")),
            "{lines:#?}"
        );
        assert!(
            lines.contains(
                &"# Keep bbbb as the base and replay aaaa's own commits onto it (tried in memory: \
                  replays cleanly)"
                    .to_string()
            ),
            "{lines:#?}"
        );
    }

    #[test]
    fn a_twin_stack_gets_one_keep_and_abandon_ordering() {
        let stack = TwinStack {
            keep: "bbbb".into(),
            drop: "aaaa".into(),
            twins: vec!["a111".into(), "aaaa".into()],
            referenced_by: vec!["bookmark `other`".into()],
        };
        let lines = maintainer_commands(
            Path::new("/store"),
            &conflict(
                vec![target("0000", "zzzz")],
                vec![target("aaaa", "kkkk"), target("bbbb", "kkkk")],
            ),
            Some(&stack),
            |_, _, _| panic!("a twin stack is never offered a replay"),
        );
        let mutating = lines
            .iter()
            .filter(|line| !line.starts_with('#') && !line.contains(" log -r "))
            .collect::<Vec<_>>();
        assert_eq!(
            mutating,
            vec![
                "jj -R '/store' --ignore-working-copy bookmark set 'agent/x' --allow-backwards -r bbbb",
                "jj -R '/store' --ignore-working-copy abandon 'bbbb..aaaa'",
            ],
            "{lines:#?}"
        );
    }

    #[test]
    fn a_rewritten_base_gets_only_the_childs_own_commits_replayed() {
        let lines = commands(&conflict(
            vec![target("rrrr", "same")],
            vec![target("cccc", "kids"), target("aaaa", "same")],
        ));
        let rebases = lines
            .iter()
            .filter(|line| line.contains(" rebase "))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(
            rebases,
            vec![format!(
                "jj -R '/store' --ignore-working-copy rebase -r '(rrrr..cccc) ~ {FOREIGN}' -d aaaa"
            )],
            "{lines:?}"
        );
    }
}
