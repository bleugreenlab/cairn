//! Bookmark / git-ref resolution, export, and publishing to origin.
use super::combine::{self, log_lines, OrderingCheck};
use super::*;
use std::path::Path;
#[cfg(test)]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(test)]
static FAIL_NEXT_LOCAL_BOOKMARKS_AT: AtomicBool = AtomicBool::new(false);

/// Query only candidate bookmark names in one structured jj invocation. An
/// empty candidate set is resolved without spawning jj.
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

/// Create a new local bookmark at an exact revision without snapshotting any
/// workspace. Fails if the bookmark already exists.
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

/// Move an existing bookmark forward to an exact revision without snapshotting
/// a workspace. Normal jj fast-forward safeguards remain in force.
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
/// Resolve a bookmark name to a commit id over the shared store, or `None` when
/// the bookmark does not exist. `bookmarks(exact:"…")` matches the literal name
/// (bookmark names carry `/`, which a bare revset symbol also accepts but the
/// exact form is unambiguous), and an empty revset exits 0 with empty output.
pub fn bookmark_commit(jj: &JjEnv, store: &Path, branch: &str) -> Option<String> {
    let revset = format!("bookmarks(exact:{:?})", branch);
    revset_commit(jj, store, &revset)
}

/// Whether the `src` bookmark's tip has already landed in `dst` — its commit is
/// an ancestor of (or equal to) the `dst` bookmark's tip in the shared store.
///
/// `bookmarks(exact:SRC) & ::bookmarks(exact:DST)` intersects SRC's target commit
/// with DST's ancestor set (inclusive); a non-empty result means SRC's tip lies
/// on DST's history, i.e. a fold already carried SRC into DST. Returns `false`
/// when either bookmark is missing or the revset is empty — a landed check fails
/// closed ("cannot prove landed" is treated as "not landed"), so a caller that
/// deletes only landed branches preserves anything it cannot verify.
///
/// Note this is a *lineage* test: a squash landing rewrites SRC onto DST before
/// the fold, so the rewritten SRC bookmark is an ancestor of DST and this holds;
/// but an out-of-band squash that discards SRC's commits (e.g. GitHub's own
/// squash-merge) leaves SRC off DST's history and returns `false`. Use it only
/// where the store owns the fold (the local jj merge path and its teardown).
pub fn bookmark_landed_in(jj: &JjEnv, store: &Path, src: &str, dst: &str) -> bool {
    if src.is_empty() || dst.is_empty() {
        return false;
    }
    let revset = format!("bookmarks(exact:{src:?}) & ::bookmarks(exact:{dst:?})");
    revset_commit(jj, store, &revset).is_some()
}

/// Local bookmarks pointing exactly at `rev` in this workspace's view of the
/// store. The amend guard in [`seal_paths`] uses this exact-target lookup to
/// detect whether `@-` (the commit a `^` amend
/// would rewrite) is SHARED with a sibling bookmark, in which case the amend is
/// converted to a child commit rather than rewriting shared history.
/// `--ignore-working-copy` keeps the read from snapshotting `@` before the seal
/// deliberately does so.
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

/// Resolve a revset that must name at most one commit, keeping the three
/// outcomes DISTINCT.
///
/// - `Ok(Some(commit))` — it resolved to exactly one commit.
/// - `Ok(None)` — it resolved to nothing. jj exits 0 with empty output here, so
///   this is a real answer: the bookmark is absent.
/// - `Err(_)` — either jj failed (a nonexistent `<branch>@origin` exits 1, for
///   instance), or the revset named MORE than one commit, which is the
///   conflicted-bookmark-name state.
///
/// [`revset_commit`] collapses all three into an `Option`, which is right for a
/// caller asking "is this bookmark here?" and wrong for one asserting a
/// postcondition it just established. A site that has moved a bookmark and must
/// prove the move reached git needs to tell "absent" from "could not tell" — only
/// one of those means there is nothing to publish, and treating the other as
/// benign is how an unverified publication passes for a verified one.
///
/// The template emits one id PER LINE, and that separator is load-bearing rather
/// than cosmetic: a conflicted bookmark name resolves to several commits, and a
/// bare `commit_id` template CONCATENATES them, so a resolver that promises one
/// commit would otherwise hand back an 80-character string that is not a commit
/// id and let a caller pass it to jj as a revision.
pub fn revset_commit_checked(
    jj: &JjEnv,
    store: &Path,
    revset: &str,
) -> Result<Option<String>, String> {
    // Resolving a bookmark is a pure read of the branch graph, so it never wants
    // the working copy. Passing `--ignore-working-copy` unconditionally is both
    // the store-wide convention and the only way this stays truthful on a stale
    // workspace. It replaces a resolve-then-retry-on-`is_stale_error` dance that
    // paid for two subprocesses to reach the same answer, and whose failure mode
    // was worse than its cost: any error other than staleness degraded into
    // `None`, so a conflicted `main` read as "the bookmark does not exist".
    // As a bonus, a read no longer mints a snapshot of an agent's workspace as a
    // side effect at the call sites that pass one as `store`.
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

/// Resolve a bookmark to exactly one commit, keeping "absent" distinct from
/// "could not tell". See [`revset_commit_checked`].
pub fn bookmark_commit_checked(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, String> {
    revset_commit_checked(jj, store, &format!("bookmarks(exact:{branch:?})"))
}

/// Resolve a single revset to a commit id over the shared store, or `None` when
/// it does not resolve. Used for both exact local bookmarks and remote-tracking
/// bookmarks such as `main@origin`.
///
/// The permissive form, for callers legitimately ASKING whether something is
/// there — a `<branch>@origin` that does not exist is the ordinary shape of a
/// local-only project, not an anomaly, so this stays quiet. A caller that has
/// just established a postcondition and needs it PROVEN must use
/// [`revset_commit_checked`] or [`bookmark_commit_checked`] instead, so a
/// resolver failure cannot masquerade as an absent bookmark.
pub fn revset_commit(jj: &JjEnv, store: &Path, revset: &str) -> Option<String> {
    match revset_commit_checked(jj, store, revset) {
        Ok(commit) => commit,
        Err(error) => {
            log::debug!("jj revset `{revset}` did not resolve to a single commit: {error}");
            None
        }
    }
}

/// Whether the LOCAL bookmark named `branch` is in jj's conflicted-name state:
/// several competing targets recorded for one name, because the local side and a
/// tracked remote (or the backing git ref) both moved from a common base.
///
/// This state is not a variant of divergent change-ids (which
/// [`collapse_divergent_bookmark`] handles) and it is not detectable from a
/// commit id, because the name resolves to several. It IS the state that makes
/// every `main`-resolving verb fail with `Name \`main\` is conflicted` — job
/// spawn included — so it is probed structurally rather than inferred from an
/// error string. `remote` scopes the template to the local entry; jj lists the
/// remote-tracking entries under the same name.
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
/// What one pass of [`reconcile_tracked_bookmark`] found and did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookmarkReconciliation {
    /// No `<branch>@origin` in the store, so origin is not an authority to
    /// reconcile against (a local-only project, or a branch never pushed).
    NoRemote,
    /// The local bookmark already equals origin's tip. The common case.
    Unchanged { commit: String },
    /// The local bookmark strictly DESCENDS from origin's tip: it holds work
    /// origin has not seen. Never moved — see [`reconcile_tracked_bookmark`].
    AheadOfOrigin { local: String, remote: String },
    /// The local bookmark disagreed with origin and was moved onto origin's tip.
    /// `from` is `None` when the bookmark was absent or its name was conflicted,
    /// in which case it had no single prior target to report.
    Repaired { from: Option<String>, to: String },
}

/// Bring the store's local bookmark for a REMOTE-AUTHORITATIVE branch back into
/// agreement with origin, unconditionally and without a human in the loop.
///
/// This is the step Cairn did not have. `jj git import` existed only inside
/// store provisioning, reached from the base-advance paths only after they had
/// already returned early when no sibling needed rebasing — so the overwhelmingly
/// common case (a PR merges, nothing else is in flight) imported nothing and
/// reconciled nothing. The tracked bookmark was left holding a target that no
/// longer agreed with its remote, and the next operation touching it failed with
/// `Name \`main\` is conflicted`, which kills every verb that resolves that name
/// — including provisioning a new job. That is why a bare `jj git import` at the
/// console repaired it by hand, over and over.
///
/// The sequence is the one measured to work on jj 0.42, in this order:
///
/// 1. `jj git import`, so the store observes where the backing git refs really are.
///    This import names `branch` as origin-authoritative, so a backward move of
///    origin's copy is observed rather than held off as a stale observation.
/// 2. Compare the local bookmark against `<branch>@origin`.
/// 3. `jj bookmark set -r <branch>@origin --allow-backwards` when they disagree.
/// 4. `jj git export`, VERIFIED, so the backing git ref follows the repair.
///
/// Step 4 is not optional. Leaving the git ref where it was recreates precisely
/// the local-versus-`@git` divergence that the next import turns back into a
/// conflicted name — the cycle this function exists to break.
///
/// # Only for a remote-authoritative branch
///
/// Step 3 can move a bookmark BACKWARDS, which is only ever correct where origin
/// is the sole authority: the project's configured default or integration
/// branch. An agent branch legitimately holds sealed work origin has not seen,
/// so callers must pass a branch they know to be remote-authoritative rather
/// than letting this infer it. Even then, a local bookmark that strictly
/// descends from origin is reported as [`BookmarkReconciliation::AheadOfOrigin`]
/// and left alone: for the default branch that should not happen (Cairn's own
/// merges push), so it is a signal to surface, not a state to overwrite.
///
/// The caller MUST hold the per-store lock — this reads and then writes a
/// bookmark, and an interleaved writer between the two would be repaired away.
pub fn reconcile_tracked_bookmark(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<BookmarkReconciliation, String> {
    if branch.is_empty() {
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

    let conflicted = bookmark_name_is_conflicted(jj, store, branch)?;
    let local = (!conflicted)
        .then(|| bookmark_commit(jj, store, branch))
        .flatten();

    if local.as_deref() == Some(remote.as_str()) {
        // Agreement on the jj side is not the whole answer: the import may have
        // fast-forwarded the bookmark onto origin's tip while the backing git ref
        // stayed where it was. Leaving that gap open is what lets the two views
        // drift apart again, so the export is owed here exactly as it is after a
        // repair.
        hold_git_ref_to_bookmark(jj, store, branch, &remote)?;
        return Ok(BookmarkReconciliation::Unchanged { commit: remote });
    }
    if let Some(local) = local.as_deref() {
        if revset_descends_from(jj, store, local, &remote) {
            log::warn!(
                "jj reconcile: store bookmark `{branch}` ({local}) is AHEAD of {remote_ref} \
                 ({remote}); leaving it alone. The default branch holding unpushed local commits \
                 is unexpected — Cairn's own merges push."
            );
            // Not moved, but still held to the same rule: git must agree with
            // whatever the store says this bookmark is.
            hold_git_ref_to_bookmark(jj, store, branch, local)?;
            return Ok(BookmarkReconciliation::AheadOfOrigin {
                local: local.to_string(),
                remote,
            });
        }
        report_bookmark_misposition(jj, store, branch, local, &remote);
    } else if conflicted {
        log::warn!(
            "jj reconcile: store bookmark `{branch}` name is CONFLICTED; repairing onto \
             {remote_ref} ({remote})"
        );
    }

    set_bookmark_backwards(
        jj,
        store,
        branch,
        &remote_ref,
        "jj reconcile: repair onto origin",
    )?;
    hold_git_ref_to_bookmark(jj, store, branch, &remote)?;

    // Re-verify from scratch: the repair must leave a single, unconflicted target
    // equal to origin, or the store is still in a state that fails a verb.
    if bookmark_name_is_conflicted(jj, store, branch)? {
        import_git_with_remote_authority(jj, store, branch)?;
        set_bookmark_backwards(
            jj,
            store,
            branch,
            &remote_ref,
            "jj reconcile: second repair onto origin",
        )?;
    }
    let after = bookmark_commit(jj, store, branch);
    if after.as_deref() != Some(remote.as_str()) {
        return Err(format!(
            "jj reconcile: bookmark `{branch}` did not converge on {remote_ref}: it is at {} after \
             repair, expected {remote}",
            after.as_deref().unwrap_or("<unresolved/conflicted>")
        ));
    }
    log::info!(
        "jj reconcile: store bookmark `{branch}` reconciled onto {remote_ref} ({remote}) from {}",
        local.as_deref().unwrap_or("<unresolved/conflicted>")
    );
    Ok(BookmarkReconciliation::Repaired {
        from: local,
        to: remote,
    })
}

/// Where a store-owned branch stands against the copy of it origin was just
/// observed to hold, after [`fast_forward_branch_from_origin`] acted on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OriginFastForward {
    /// The store's bookmark already contains origin's copy: they are equal, or
    /// the store holds work origin has not been sent yet.
    Current { local: String },
    /// Origin's copy strictly descended from the store's bookmark, which now
    /// points at it.
    Advanced { from: String, to: String },
    /// The store's name was conflicted, and origin's copy descends from every
    /// version it recorded (`sides`), so it holds all of them: the name now
    /// points at it, settled, and nothing any version held was dropped.
    Settled { sides: Vec<String>, to: String },
    /// Origin still holds this store's own earlier publication of the branch,
    /// which the store has since rewritten (a base-advance replay): see
    /// [`origin_copy_is_superseded`]. Nothing was moved; the branch's next
    /// publication replaces origin's copy, leased on it.
    Superseded { local: String, remote: String },
    /// Each side holds commits the other lacks. Nothing was moved.
    Diverged { local: String, remote: String },
    /// The store has no bookmark of that name to advance.
    NoBookmark,
}

impl OriginFastForward {
    /// The one commit the store's bookmark holds after a take that left it
    /// containing origin's copy: the branch's current head. `None` when the
    /// take left nothing it can name (superseded, diverged or absent).
    pub fn settled_head(&self) -> Option<&str> {
        match self {
            Self::Current { local } => Some(local),
            Self::Advanced { to, .. } | Self::Settled { to, .. } => Some(to),
            Self::Superseded { .. } | Self::Diverged { .. } | Self::NoBookmark => None,
        }
    }
}

/// A preflight content refusal: no tracking ref, bookmark or exported head moved.
/// Kept distinct from an export refusal after a default-branch import.
pub const ORIGIN_SCAFFOLDING_REFUSAL: &str = "origin fast-forward refused";

/// Take origin's copy of a STORE-OWNED branch (an agent or integration branch)
/// when, and only when, it is a pure fast-forward of the store's bookmark.
///
/// The store is the authority for these branches, so this is deliberately not
/// [`reconcile_tracked_bookmark`]: nothing here ever moves a bookmark backwards
/// or sideways. What it covers is the one way origin legitimately gets ahead of
/// the store, which is a merge or push made outside Cairn (a pull request into
/// the branch merged in GitHub's UI, GitHub's "update branch"). That leaves
/// origin holding the store's tip plus more, and until the store takes it every
/// child cut from the branch, every replay onto it and every publication of it
/// works from the old tip.
///
/// `observed` is what [`fetch_origin_observation`] just parked. Only once it is
/// known to descend from the bookmark is it promoted into
/// `refs/remotes/origin/<branch>`, so no import anyone runs ever sees a diverged
/// copy as the remote's state. The take is then ONE refs-only jj transaction
/// ([`crate::record_origin_bookmarks`] with a local advance): `<branch>@origin`
/// becomes the observed commit, tracked; the local bookmark moves to it by
/// compare-and-swap from the tip judged here; and only this branch is exported,
/// with the checkout's HEAD repaired as every export does. No other bookmark,
/// remote record or git ref is imported, exported or moved, so the take is a
/// single-branch write. It is verified afterwards.
///
/// A conflicted name is a fast-forward too when origin's copy descends from
/// every version the name records: taking it settles the name
/// ([`OriginFastForward::Settled`]) with nothing lost, in the same single
/// transaction, compare-and-swapped against exactly those versions. When
/// origin's copy lacks one of them, the take is refused naming it.
///
/// The observation ref is deleted once this answers, whatever the answer or
/// error: its lifecycle is one fetch-and-judge. The observed commit is named in
/// the answer, and its objects stay readable by id until git's own prune.
///
/// The caller MUST hold the per-store lock.
pub fn fast_forward_branch_from_origin(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    observed: &str,
) -> Result<OriginFastForward, String> {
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
    // `local` is the settled tip; a conflicted name has none, only its sides.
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

    // The same tree refusal every export of a branch makes: a commit whose root
    // carries jj conflict scaffolding is never exported to a checkout.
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
    // A settled bookmark's export holds its git ref at it. A conflicted name
    // exports nothing, so its git ref is whatever it last held.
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
    // The transaction committed: the bookmark moved. Anything that goes wrong
    // reading that back is a warning on an Advanced answer, never a refusal of
    // a move that happened.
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

/// Mint the store-owned `bookmark` at an adopted upstream contribution's fork
/// tip, which the store has never seen: the `adopt` act fetched it into
/// [`contribution_observation_ref`], a namespace no jj import reads, so jj
/// cannot resolve it until a ref it does read names it.
///
/// `commit` is the tip the operator's accepted act recorded. The observation
/// ref must hold exactly it before anything is written; a later adopt that
/// overwrote the ref is refused, never minted from. Then, as one record
/// through [`super::leased_push::record_with_rollback`],
/// `refs/heads/<bookmark>` is created at `commit` by compare-and-swap from
/// absent and that one ref is imported
/// ([`crate::import_local_bookmark_ref`]). A failure before the import
/// commits deletes the git ref again, so no `refs/heads/agent/...` outlives a
/// failed mint. The PR's own branch name never becomes a bookmark, a git ref
/// or a remote record, and no remote (`upstream` included) is imported.
///
/// The observation ref is deleted on every exit, whatever the answer.
///
/// The caller MUST hold the per-store lock.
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

/// Read back a committed fast-forward take: the bookmark, the tracked origin
/// record and the exported git ref all at `observed`.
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

/// Whether origin's copy of a store-owned `branch`, at `remote`, is this store's
/// own earlier publication of it, replaced since by a rewrite of the bookmark
/// now at `local`: the shape a base-advance replay leaves until its push lands.
///
/// The store does not contain origin's tip then, yet origin holds nothing the
/// store never had, and the sideways move is exactly what publishing is for.
/// The canonical bounded proof uses exact jj facts, never patch equivalence:
///
/// - `remote` is the target of the TRACKED `<branch>@origin`, which is what this
///   store last pushed there or took from there. It is also the commit jj's
///   push leases against, so the publication moves origin only while origin
///   still holds exactly it.
/// - every origin-only commit is hidden or an exact predecessor (possibly
///   transitively) of an ancestor of `local`. Visible external work lacking
///   that evidence refuses. Accepted-drop witnesses are supplied only through
///   `origin_copy_is_superseded_with_accepted`, not this no-witness adapter.
///
/// Pure read; the caller need not hold the store lock.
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

/// Outcome of converging a store-authoritative managed branch after origin was
/// rewritten. The caller must have fetched origin and must hold the store lock.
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

/// Converge a managed branch with a freshly fetched origin copy, ending with
/// that copy TRACKED so the next push is accepted.
///
/// Equal tips and a local tip that descends from origin's are already converged.
/// A rewritten origin is handled by rebasing only the unpublished suffix onto
/// it; the frontier is selected by jj change identity, not description or tree,
/// and must be unique in the local ancestry. Only once one of those establishes
/// that origin's copy is this branch's own history is it tracked: every refusal
/// (no change-id twin, an ambiguous frontier, external descendants, a conflict)
/// returns first, so a remote with foreign history is never tracked and never
/// overwritten. Tracking is what heals a copy the fetch imported untracked — the
/// state in which jj refuses every push of the branch. This is intentionally
/// separate from `reconcile_tracked_bookmark`: origin does not own an agent branch.
pub fn converge_managed_branch_after_remote_rewrite(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<ManagedBranchConvergence, String> {
    import_git(jj, store)?;
    // The shape a stale origin observation leaves behind settles without
    // choosing, so it is tried before falling back to the exported target.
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
                // Origin holding exactly the child just replayed is the
                // settled shape itself: `tip` is that child's own commits on
                // the rewrite, so it supersedes origin's copy rather than
                // racing it. Track that copy so the next push is a sideways
                // move leased on it.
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
    // `jj rebase -s` rewrites the whole descendant subtree. In a shared store a
    // delegated child can fork from an unpublished commit, and rewriting it here
    // would move that child's bookmark without re-exporting or verifying its Git
    // ref. Keep this transaction branch-local: any bookmarked descendant outside
    // the publishing branch's own ancestry blocks recovery.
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

/// Who owns the truth for a branch, which decides how its name is repaired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BranchAuthority {
    /// The project's default/integration branch: origin is the sole authority,
    /// so the repair is a reconcile onto origin's tip and may move backwards.
    Origin,
    /// An agent branch: it legitimately holds sealed work origin has never seen,
    /// so the repair settles the name locally and never consults origin.
    Store,
}

/// Clear a conflicted branch NAME so the verbs that resolve it work again.
///
/// This is the single entry point the read, write, and run paths call when a
/// coordinate turns out to be conflicted, and it exists because that state used
/// to be terminal from inside a job: no run could hydrate a checkout, so an agent
/// could not even attempt the repair from where it stood. Nothing about a
/// conflicted name is unrepairable; it was only unreachable.
///
/// Returns the commit the name settled on, or `None` when there was nothing to
/// repair. The caller MUST hold the per-store lock.
pub fn repair_conflicted_branch_name(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    authority: BranchAuthority,
) -> Result<Option<String>, NameRepairError> {
    match authority {
        BranchAuthority::Origin => match reconcile_tracked_bookmark(jj, store, branch)? {
            BookmarkReconciliation::Unchanged { commit } => Ok(Some(commit)),
            BookmarkReconciliation::Repaired { to, .. } => Ok(Some(to)),
            BookmarkReconciliation::AheadOfOrigin { local, .. } => Ok(Some(local)),
            // Origin is not an authority here after all, so fall back to the
            // local settlement rather than leaving the name conflicted.
            BookmarkReconciliation::NoRemote => repair_conflicted_bookmark_name(jj, store, branch),
        },
        BranchAuthority::Store => repair_conflicted_bookmark_name(jj, store, branch),
    }
}

/// One target recorded in a conflicted bookmark name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookmarkTarget {
    pub commit: String,
    pub change: String,
    /// The first line of the commit's description.
    pub description: String,
}

/// A conflicted bookmark name as jj records it: the target both sides moved
/// away from (`removed`) and where each side moved it (`added`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictedBookmark {
    pub branch: String,
    pub removed: Vec<BookmarkTarget>,
    pub added: Vec<BookmarkTarget>,
}

/// Read a conflicted bookmark name's removed and added targets without touching
/// the store. `None` when the name is not conflicted (or does not exist).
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

/// The phrase every conflicted-name refusal carries, so the reconcile failure
/// classifier matches the refusal itself rather than whatever jj said later.
pub const CONFLICTED_NAME_REFUSAL: &str = "name is conflicted";

/// Why a conflicted branch name was left conflicted, and the exact commands a
/// maintainer can run against the store to combine its versions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepairRefusal {
    pub branch: String,
    pub conflict: ConflictedBookmark,
    /// Why automatic settlement declined, in a sentence.
    pub reason: String,
    /// Shell lines for a maintainer, in order. Lines starting `# ` annotate the
    /// command that follows them.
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

/// A conflicted-name repair that did not settle the name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NameRepairError {
    /// The store declined to choose between histories. Never retried into a
    /// different answer by the store itself; a maintainer has to combine them.
    Refused(Box<RepairRefusal>),
    /// jj or git failed while the repair was running.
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

/// What the next repair of a conflicted branch name will do, judged without
/// writing anything. Rendered on the branch's rebase page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConflictedNameOutlook {
    /// The next replay or branch read will try to settle the name; `how` says
    /// how. Not a promise: a replay that conflicts is still refused, so
    /// `commands` carries the by-hand combination for that case (empty where
    /// the settlement cannot fail, because one version contains the rest).
    Settleable { how: String, commands: Vec<String> },
    /// Automatic settlement will refuse; the refusal carries the commands.
    Refused(Box<RepairRefusal>),
}

/// A conflicted name as the rebase page shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictedNameAssessment {
    pub conflict: ConflictedBookmark,
    /// Each of `conflict.added`'s nearest base-branch ancestor, in the same
    /// order. Empty when no base branch was named.
    pub bases: Vec<Option<VersionBase>>,
    pub outlook: ConflictedNameOutlook,
}

/// [`describe_conflicted_bookmark`] plus what the repair would make of it, and
/// which base each version sits on when `base_branch` is named. Reads only;
/// never imports, rebases, or moves a bookmark.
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
        // A replay that conflicts in memory will be refused when the store
        // tries it, so it is reported as the refusal it will be.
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

/// What [`settle_twin_stack`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TwinSettlement {
    /// The name now holds `tip`, and `abandoned` twin commits were abandoned.
    Settled { tip: String, abandoned: usize },
    /// The versions are twins, but something else references the copies the
    /// settlement would abandon.
    Referenced { reason: String },
    /// The versions are not a twin stack.
    NotTwins,
}

/// Settle a conflicted name whose two versions hold the same work: one is the
/// other's commits replayed onto a newer base, possibly with more on top. The
/// name moves to that superset version and the other's copies are abandoned.
///
/// A replay of either version onto the other would copy every shared commit a
/// third time, so this is the only combination that keeps everything without
/// duplicating it. It is a convergence rather than a choice because every
/// abandoned commit was proven to have a twin with the same change id, the
/// same description, and the same content once replayed onto the twin's parent
/// (see [`combine::find_twin_stack`]). Declines when anything besides this
/// branch's own names references the copies.
///
/// The caller MUST hold the per-store lock.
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

/// The first of `targets` that descends from every other, if any.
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

/// A conflicted name holding a rewritten base `rewrite` (the removed target's
/// own rewrite, same change id) beside `child`, which was built on the removed
/// target before it was rewritten.
struct RewrittenBaseWithChild {
    removed: String,
    rewrite: String,
    child: String,
    child_change: String,
    /// `removed..child`, the commits a settlement replays.
    suffix: Vec<String>,
}

enum Shape {
    Matches(RewrittenBaseWithChild),
    Declined(String),
}

/// Prove the rewritten-base-plus-child shape, reading only.
///
/// That shape arises when one side rewrote the branch's commits (a base-advance
/// replay) while the other side still holds a commit built on their pre-rewrite
/// form. Replaying the child's own commits onto the rewrite keeps both: nothing
/// either side holds is left behind, so it is a convergence rather than a choice.
/// Every precondition that would make it a choice declines instead.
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

/// What [`settle_rewritten_base_with_child`] did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RewrittenBaseSettlement {
    /// The name now holds `tip`: `child`'s own commits replayed onto
    /// `rewrite`, the rewritten base.
    Settled {
        tip: String,
        rewrite: String,
        child: String,
    },
    /// Nothing was changed (or the trial replay was rolled back), for `reason`.
    Declined { reason: String },
}

/// Settle a conflicted name holding a rewritten base and a child of its
/// pre-rewrite twin by replaying the child's own commits onto the rewrite.
///
/// The shape is the one a stale origin observation leaves behind when a
/// base-advance replay lands in between: the replay rewrote the commit the
/// bookmark held (`R` to `A`) while the branch's newest commit `C`, built on
/// `R`, came back from origin. Both are real work, and `A` plus `C`'s own commits
/// is the history that keeps both. A replay that conflicts is rolled back and
/// declined: resolving it is a choice, and this never makes one.
///
/// The caller MUST hold the per-store lock.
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

/// Build the refusal for a conflicted name, with a maintainer's commands.
///
/// The commands only ever COMBINE versions without losing any commit; see
/// [`maintainer_commands`].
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

/// Where a by-hand combination replays a version's own commits from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fork<'a> {
    /// From this commit: the removed target, when the kept version is its
    /// rewrite, so only the child's own commits move.
    Commit(&'a str),
    /// From the kept version: everything the replayed version has that it
    /// lacks.
    Point,
}

/// The maintainer's commands for a conflicted name: one inspection, then the
/// orderings that combine its versions without leaving any out.
///
/// Only ever COMBINES: keep one version as the base and replay the other's own
/// commits onto it, so nothing either side holds is left behind. A name with
/// more than two versions gets no mutating commands at all: a pairwise replay
/// followed by a bookmark move would drop every version outside the pair.
///
/// A replay range never includes a commit another name holds: each is
/// `(from..replay) ~ <foreign ancestry>`, and `check(keep, replay, fork)`
/// withholds an ordering whose replayed version sits on such commits (a newer
/// base) or has other work built on its own. Its in-memory replay outcome is
/// the annotation; an ordering not tried says so.
///
/// The one command that keeps one version and drops the other is for a
/// [`TwinStack`], where every dropped commit was proven to be a copy of one the
/// kept version holds. There, a replay is the loss: it would copy each shared
/// commit a third time.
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
    // When one version is the removed target's own rewrite, the other's
    // commits since the removed target are exactly its own work; replaying the
    // rewrite's ancestry instead would drag whatever it was rewritten onto.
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

/// The competing targets of a conflicted bookmark name, in store order.
///
/// `bookmarks(exact:...)` resolves to EVERY positive target of the conflicted
/// name, which is why the single-commit resolver returns nothing for it. Here
/// that plurality is the answer rather than the problem.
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

/// Clear jj's conflicted-name state on a branch whose authority is LOCAL — an
/// agent branch, which legitimately holds sealed work origin has never seen and
/// so cannot be reconciled onto origin the way
/// [`reconcile_tracked_bookmark`] reconciles the default branch.
///
/// Returns the commit the name settled on, or `None` when it was never
/// conflicted.
///
/// # Why this exists
///
/// A conflicted name is not a variant of "the branch is broken": it is the same
/// local-versus-`@git` divergence the export freeze produces, seen from the
/// other side. Both terms are real commits, and in every observed occurrence one
/// of them contains the other — the git ref froze while the store kept
/// advancing, or a ref moved outside jj while the store had not yet exported.
/// Settling on the target that DESCENDS from every other is therefore a
/// convergence, not a choice: no commit on any side is left behind.
///
/// When no target contains the rest, one shape still has an answer that keeps
/// every commit: a rewritten base beside a child of its pre-rewrite twin, which
/// [`settle_rewritten_base_with_child`] replays onto the rewrite.
///
/// # What it will not do
///
/// Otherwise the sides hold genuinely different histories and there is no
/// answer that keeps both. Picking one would discard the other's commits
/// silently, which is the single failure mode this whole arc exists to prevent.
/// It refuses with a [`RepairRefusal`] naming every target and the exact
/// commands a maintainer can run to combine them.
///
/// The caller MUST hold the per-store lock: this reads targets and then writes
/// the bookmark.
pub fn repair_conflicted_bookmark_name(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<Option<String>, NameRepairError> {
    if branch.is_empty() || !bookmark_name_is_conflicted(jj, store, branch)? {
        return Ok(None);
    }
    // Step one of the canonical sequence, and on its own sometimes the whole
    // repair: once the store observes where the backing refs really are, a name
    // conflicted only by a missed import converges without being written to.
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
    // Without this the git ref keeps its own target and the next import
    // re-conflicts the name — the cycle, not a repair.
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

/// Hold the backing git ref to the store's answer for `branch`.
///
/// One rule with no exceptions: whatever commit the store says a bookmark is,
/// `refs/heads/<branch>` must agree. Reconciling the jj side while leaving the
/// git side stale is how the two views drift apart, and their disagreement is
/// what the next import turns into a conflicted name.
fn hold_git_ref_to_bookmark(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    commit: &str,
) -> Result<(), String> {
    export_git_verified(
        jj,
        store,
        true,
        "jj reconcile: export reconciled bookmark",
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

/// Name a default bookmark found somewhere it has no business being.
///
/// The default branch has twice been observed sitting on an unrelated agent build
/// commit, with no forensic trail left by the time it was noticed. The cause is
/// not pinnable from the code, so instead the invariant is asserted at the one
/// place the bookmark is now read and repaired, and a violation is recorded with
/// everything the next diagnosis needs: the commit, what it says, every bookmark
/// riding it, and the store operations that led here. The repair still proceeds
/// — this reports, it does not gate.
fn report_bookmark_misposition(jj: &JjEnv, store: &Path, branch: &str, local: &str, remote: &str) {
    let riders = local_bookmarks_at(jj, store, local).unwrap_or_default();
    let on_agent_branch = riders.iter().any(|name| name.starts_with("agent/"));
    // A bookmark strictly BEHIND origin is the ordinary case this function
    // repairs; only an unrelated position, or one riding an agent branch, is the
    // anomaly worth a forensic record.
    let behind = revset_descends_from(jj, store, remote, local);
    if behind && !on_agent_branch {
        return;
    }
    log::error!(
        "jj reconcile: default bookmark `{branch}` is MISPOSITIONED at {local} — {}. \
         description: {:?}; bookmarks at that commit: {:?}; recent store operations: {:?}. \
         Repairing onto {remote}.",
        if on_agent_branch {
            "it rides an agent branch"
        } else {
            "it is neither an ancestor nor a descendant of origin's tip"
        },
        commit_summary(jj, store, local),
        riders,
        recent_operation_ids(jj, store),
    );
}

/// The first line of a commit's description, for a diagnostic. Empty when it does
/// not resolve; this is never load-bearing.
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

/// The most recent store operation ids, so an anomaly report points at the ops
/// that produced it rather than requiring the op log to still be there later.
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

    /// A pairwise replay plus a bookmark move would drop every version outside
    /// the pair, so three or more versions get the inspection and nothing that
    /// mutates.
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

    /// Each replay range is the replayed version's commits over the kept one,
    /// minus everything another name holds, so the base branch can never be in
    /// it whatever the topology.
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

    /// A withheld ordering prints its reason and no command that mutates.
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

    /// A twin stack gets exactly one ordering, and it replays nothing.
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

    /// Where one version is the removed target's rewrite, only the child's own
    /// commits move: replaying the rewrite's ancestry would drag whatever it
    /// was rewritten onto.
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
