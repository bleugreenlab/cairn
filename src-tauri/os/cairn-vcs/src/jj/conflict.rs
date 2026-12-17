use super::*;
use std::path::Path;

pub(crate) fn revset_has_conflict(jj: &JjEnv, store: &Path, revset: &str) -> Result<bool, String> {
    let out = jj.run(
        store,
        &[
            "log",
            "-r",
            revset,
            "--no-graph",
            "-T",
            "self.conflict()",
            "--ignore-working-copy",
        ],
        "jj dest conflict check",
    )?;
    Ok(out.contains("true"))
}

// WHY: GitHub reports a jj-conflicted commit as mergeable, so the merge gate trusts this flag over
// GitHub's mergeable bit.
pub fn branch_has_conflict(jj: &JjEnv, store: &Path, branch: &str) -> Result<bool, String> {
    revset_has_conflict(jj, store, &format!("bookmarks(exact:{:?})", branch))
}

pub fn require_clean_tree(
    jj: &JjEnv,
    store: &Path,
    revision: &str,
    action: &str,
) -> Result<(), String> {
    let commit = revset_commit_checked(jj, store, revision)?
        .ok_or_else(|| format!("{action} refused: coordinate `{revision}` does not resolve"))?;
    let checkout = resolve_backing_checkout(store)
        .ok_or_else(|| format!("{action} refused: no backing Git repository for `{revision}`"))?;
    let entries = root_conflict_scaffolding(Some(jj), &checkout, &commit)?;
    if !entries.is_empty() || revset_has_conflict(jj, store, &commit)? {
        return Err(format!(
            "{action} refused: `{revision}` at {commit} carries tree conflicts or jj conflict scaffolding ({}). \
             No work was started on this tree. Read cairn:~/rebase and resolve or rebuild the branch; \
             starting a new execution does not repair its inherited tree.",
            entries.join(", ")
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConflictedCommit {
    pub commit_id: String,
    pub change_id: String,
    pub description: String,
    pub files: Vec<String>,
}

pub fn conflicted_commits(jj: &JjEnv, store: &Path, range_revset: &str) -> Vec<ConflictedCommit> {
    conflicted_commits_checked(jj, store, range_revset).unwrap_or_default()
}

pub fn conflicted_commits_checked(
    jj: &JjEnv,
    store: &Path,
    range_revset: &str,
) -> Result<Vec<ConflictedCommit>, String> {
    // WHY: `\x1f` and `\x1e` are jj string escapes for the separators split on below, so arbitrary
    // descriptions and paths parse; conflicted_files() reads the store, not a workspace.
    const TEMPLATE: &str = "commit_id.short() ++ \"\\x1f\" ++ change_id.short() ++ \"\\x1f\" ++ description.first_line() ++ \"\\x1f\" ++ self.conflicted_files().map(|f| f.path()).join(\"\\x1e\") ++ \"\\n\"";
    let revset = format!("({range_revset}) & conflicts()");
    let out = jj.run(
        store,
        &[
            "log",
            "-r",
            &revset,
            "--no-graph",
            "-T",
            TEMPLATE,
            "--ignore-working-copy",
        ],
        "jj conflicted commits",
    )?;
    Ok(out
        .lines()
        .filter_map(|line| {
            let mut parts = line.split('\u{1f}');
            let commit_id = parts.next()?.trim().to_string();
            if commit_id.is_empty() {
                return None;
            }
            let change_id = parts.next().unwrap_or_default().trim().to_string();
            let description = parts.next().unwrap_or_default().trim().to_string();
            let files = parts
                .next()
                .map(|field| {
                    field
                        .split('\u{1e}')
                        .map(str::trim)
                        .filter(|p| !p.is_empty())
                        .map(String::from)
                        .collect()
                })
                .unwrap_or_default();
            Some(ConflictedCommit {
                commit_id,
                change_id,
                description,
                files,
            })
        })
        .collect())
}

pub(crate) fn branch_conflicted_paths(jj: &JjEnv, store: &Path, branch: &str) -> Vec<String> {
    let revset = format!("bookmarks(exact:{branch:?})");
    conflicted_commits(jj, store, &revset)
        .into_iter()
        .flat_map(|commit| commit.files)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlattenState {
    Clean,
    TipConflicted,
    IntermediateOnly,
}

pub fn flatten_state(
    jj: &JjEnv,
    store: &Path,
    dest_revset: &str,
    branch: &str,
) -> Result<FlattenState, String> {
    if branch_has_conflict(jj, store, branch)? {
        return Ok(FlattenState::TipConflicted);
    }
    let range = format!("({dest_revset})..bookmarks(exact:{branch:?})");
    if conflicted_commits(jj, store, &range).is_empty() {
        Ok(FlattenState::Clean)
    } else {
        Ok(FlattenState::IntermediateOnly)
    }
}

pub fn revset_descends_from(jj: &JjEnv, store: &Path, tip_revset: &str, dest_commit: &str) -> bool {
    let revset = format!("{dest_commit}::({tip_revset})");
    jj.run(
        store,
        &[
            "log",
            "-r",
            &revset,
            "--no-graph",
            "-T",
            "commit_id",
            "--ignore-working-copy",
        ],
        "jj descends check",
    )
    .ok()
    .map(|s| !s.trim().is_empty())
    .unwrap_or(false)
}

pub fn branch_carries_commit(jj: &JjEnv, store: &Path, branch: &str, commit: &str) -> bool {
    // WHY: an empty commit composes to `::(bookmarks(...))`, every ancestor of the branch, which
    // would report a carried base on the strength of nothing.
    if branch.is_empty() || commit.is_empty() {
        return false;
    }
    let branch_revset = format!("bookmarks(exact:{branch:?})");
    let revset = format!("{commit}::({branch_revset})");
    jj.run(
        store,
        &[
            "log",
            "-r",
            &revset,
            "--no-graph",
            "-T",
            "commit_id",
            "--ignore-working-copy",
        ],
        "jj carries-commit check",
    )
    .ok()
    .map(|s| !s.trim().is_empty())
    .unwrap_or(false)
}

pub(crate) fn change_id_of(jj: &JjEnv, store: &Path, branch: &str) -> String {
    jj.run(
        store,
        &[
            "log",
            "-r",
            &format!("bookmarks(exact:{branch:?})"),
            "--no-graph",
            "-T",
            "change_id",
            "--ignore-working-copy",
        ],
        "change id of bookmark",
    )
    .map(|s| s.trim().to_string())
    .unwrap_or_default()
}

// WHY: jj refuses a bare divergent change-id symbol, so the revset uses the change_id() function.
pub(crate) fn visible_commit_ids_for_change(
    jj: &JjEnv,
    store: &Path,
    change_id: &str,
) -> Vec<String> {
    jj.run(
        store,
        &[
            "log",
            "-r",
            &format!("change_id({change_id})"),
            "--no-graph",
            "-T",
            "commit_id ++ \"\\n\"",
            "--ignore-working-copy",
        ],
        "visible commits for change",
    )
    .unwrap_or_default()
    .lines()
    .map(|l| l.trim().to_string())
    .filter(|l| !l.is_empty())
    .collect()
}

pub fn visible_commits_for_change(jj: &JjEnv, store: &Path, change_id: &str) -> usize {
    visible_commit_ids_for_change(jj, store, change_id).len()
}

struct Twin {
    commit: String,
    conflicted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CollapseOutcome {
    NotDivergent,
    Collapsed {
        kept: String,
        abandoned: Vec<String>,
    },
    Ambiguous {
        change_id: String,
        twins: Vec<String>,
    },
}

// WHY: no descendancy tiebreak among several clean twins; choosing one on the shared store is a
// guess that could lose work, so those tangles stay for a human.
pub fn collapse_divergent_bookmark(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
) -> Result<CollapseOutcome, String> {
    if bookmark_commit(jj, store, branch).is_none() {
        return Ok(CollapseOutcome::NotDivergent);
    }
    let change_id = change_id_of(jj, store, branch);
    if change_id.is_empty() {
        return Ok(CollapseOutcome::NotDivergent);
    }

    let commit_ids = visible_commit_ids_for_change(jj, store, &change_id);
    if commit_ids.len() <= 1 {
        return Ok(CollapseOutcome::NotDivergent);
    }

    let twins: Vec<Twin> = commit_ids
        .into_iter()
        .map(|commit| {
            let conflicted = revset_has_conflict(jj, store, &commit).unwrap_or(false);
            Twin { commit, conflicted }
        })
        .collect();

    let clean: Vec<&Twin> = twins.iter().filter(|twin| !twin.conflicted).collect();
    if clean.len() != 1 {
        return Ok(CollapseOutcome::Ambiguous {
            change_id,
            twins: twins.into_iter().map(|twin| twin.commit).collect(),
        });
    }

    let kept = clean[0].commit.clone();
    let abandoned: Vec<String> = twins
        .iter()
        .filter(|twin| twin.commit != kept)
        .map(|twin| twin.commit.clone())
        .collect();

    jj.run(
        store,
        &[
            "bookmark",
            "set",
            branch,
            "-r",
            &kept,
            "--ignore-working-copy",
        ],
        "collapse: point bookmark at the clean twin",
    )?;
    for commit in &abandoned {
        jj.run(
            store,
            &["abandon", commit, "--ignore-working-copy"],
            "collapse: abandon divergent twin",
        )?;
    }
    Ok(CollapseOutcome::Collapsed { kept, abandoned })
}
