use super::heal::{same_tree, scope_commits, undo_branch_rewrite, ScopeCommit};
use super::*;
use std::path::Path;

pub(super) fn dropped_label(commit_id: &str, subject: &str) -> String {
    format!("{} \"{subject}\"", &commit_id[..commit_id.len().min(12)])
}

// WHY: without `--retain-bookmarks` jj deletes an abandoned commit's bookmark, which would take a
// branch whose tip is empty off its own history.
pub(super) fn abandon_empty(
    jj: &JjEnv,
    store: &Path,
    commits: &[&ScopeCommit],
    ctx: &str,
) -> Result<Vec<String>, String> {
    if commits.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = vec!["abandon", "--retain-bookmarks", "--ignore-working-copy"];
    args.extend(commits.iter().map(|commit| commit.commit_id.as_str()));
    run_store_rewrite(jj, store, &args, ctx)?;
    Ok(commits
        .iter()
        .map(|commit| dropped_label(&commit.commit_id, &commit.subject))
        .collect())
}

fn own_range(dest: &str, branch: &str) -> String {
    format!("({dest})..bookmarks(exact:{branch:?})")
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DroppedEmpty {
    pub tip: String,
    pub dropped: Vec<String>,
}

pub fn drop_empty_commits(
    jj: &JjEnv,
    store: &Path,
    branch: &str,
    onto: &str,
) -> Result<DroppedEmpty, String> {
    let pre_tip = bookmark_commit(jj, store, branch)
        .ok_or_else(|| format!("branch `{branch}` did not resolve"))?;
    let commits = scope_commits(
        jj,
        store,
        &own_range(&format!("bookmarks(exact:{onto:?})"), branch),
    )?;
    let empty: Vec<&ScopeCommit> = commits
        .iter()
        .filter(|commit| commit.empty && !commit.merge)
        .collect();
    if empty.is_empty() {
        return Ok(DroppedEmpty {
            tip: pre_tip,
            dropped: Vec::new(),
        });
    }
    if empty.len() == commits.len() {
        return Err(format!(
            "`{branch}` carries no changes beyond `{onto}`: every commit on it is empty ({}), so \
             there is nothing to land",
            empty
                .iter()
                .map(|commit| dropped_label(&commit.commit_id, &commit.subject))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }

    let pre_op = operation_id(jj, store)?;
    let dropped = abandon_empty(
        jj,
        store,
        &empty,
        "jj abandon (empty commits before publication)",
    )?;
    let proven = (|| -> Result<String, String> {
        let tip = bookmark_commit(jj, store, branch).ok_or_else(|| {
            format!("branch `{branch}` did not resolve after its empty commits were dropped")
        })?;
        if !same_tree(jj, store, &pre_tip, &tip)? {
            return Err(format!(
                "dropping the empty commits of `{branch}` left its tip {tip} holding a tree other \
                 than its previous tip {pre_tip}'s; refusing to publish it"
            ));
        }
        export_bookmark_advance(
            jj,
            store,
            true,
            branch,
            "jj git export (empty commits dropped)",
        )?;
        Ok(tip)
    })();
    match proven {
        Ok(tip) => {
            log::info!(
                "dropped {} empty commit(s) from `{branch}` before publishing it: {}",
                dropped.len(),
                dropped.join(", ")
            );
            Ok(DroppedEmpty { tip, dropped })
        }
        Err(reason) => Err(undo_branch_rewrite(
            jj,
            store,
            branch,
            &pre_op,
            "empty-commit drop",
            reason,
        )),
    }
}
