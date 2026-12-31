use crate::ancestry::CheckedAncestry as _;
use std::sync::Arc;

use jj_lib::backend::{CopyId, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use jj_lib::repo_path::RepoPathBuf;

use super::budget::{ComputeBudget, ComputePhase, Deadline};
use super::compute::BranchAdvanceCandidate;
use super::content::{
    candidate_parse_failures, changed, conflict_paths, diagnostic, file_content,
    take_regenerable_side, StaleRegenerable, STALE_REGENERATION_TRAILER,
};
use super::error::{compute_error, AdvanceComputeError};
use super::evidence::{branch_commits, indexed_evidence};
use super::integrations::{newest_recorded, verified_integrations, RECORDED_MERGE_BASE_TRAILER};
use super::snapshot::BranchAdvanceSnapshot;

pub fn compute_branch_merge_advance(
    jj: &crate::jj::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&crate::jj::ResolutionCarry>,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    let message = crate::jj::catch_up_merge_message(
        &snapshot.coordinate.base_branch,
        &snapshot.coordinate.base,
        &snapshot.coordinate.branch,
    );
    compute_branch_merge_with_message(jj, snapshot, resolution, &message, budget)
}

pub(super) fn compute_branch_merge_with_message(
    jj: &crate::jj::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&crate::jj::ResolutionCarry>,
    message: &str,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    let deadline = Deadline::new(budget, jj.operation_deadline);
    deadline.check()?;
    let bounded = deadline.scope(jj);
    let head = crate::jj::packed_refs::with_packed_refs_patience_for(
        &bounded,
        crate::jj::PackedRefs::JjStore(&snapshot.store),
        "compute detached catch-up merge",
        || {
            let result = futures::executor::block_on(compute_merge_candidate(
                &snapshot, resolution, message, &deadline,
            ));
            match result {
                Err(AdvanceComputeError::Repository(error))
                    if crate::jj::packed_refs_lock_error(&error) =>
                {
                    Err(error)
                }
                other => Ok(other),
            }
        },
    )
    .map_err(compute_error)??;
    let (head, stale_regenerable) = head;
    deadline.check()?;
    snapshot.note(|observed| observed.phase = Some(ComputePhase::Done));
    Ok(BranchAdvanceCandidate {
        snapshot,
        healing: crate::jj::AncestryHeal {
            tip: head.id().hex(),
            ..Default::default()
        },
        head,
        dropped_commit_ids: Vec::new(),
        stale_regenerable,
        expires_at: deadline.expires_at,
    })
}

async fn compute_merge_candidate(
    snapshot: &BranchAdvanceSnapshot,
    resolution: Option<&crate::jj::ResolutionCarry>,
    message: &str,
    deadline: &Deadline,
) -> Result<(Commit, Vec<StaleRegenerable>), AdvanceComputeError> {
    deadline.check()?;
    snapshot.verify_withdrawal(deadline).await?;
    snapshot.note(|observed| observed.phase = Some(ComputePhase::Merge));
    let repo = &snapshot.repo;
    let ours = repo
        .store()
        .get_commit(&indexed_evidence(repo.as_ref(), &snapshot.coordinate.head)?)
        .map_err(compute_error)?;
    let base = repo
        .store()
        .get_commit(&indexed_evidence(repo.as_ref(), &snapshot.coordinate.base)?)
        .map_err(compute_error)?;
    if let Some(carry) = resolution {
        if carry.expected_pre_tip != snapshot.coordinate.head {
            return Err(AdvanceComputeError::CoordinatesChanged);
        }
        if carry
            .paths
            .iter()
            .any(|(_, content)| *content != crate::jj::CarriedContent::FromTip)
        {
            return Err(compute_error(
                "catch-up refused: merge resolution must take whole paths from the committed tip",
            ));
        }
    }
    if base.has_conflict() {
        return Err(AdvanceComputeError::BaseConflicted {
            base: base.id().hex(),
        });
    }
    deadline.check()?;
    let already_current = repo
        .index()
        .checked_is_ancestor(base.id(), ours.id())
        .map_err(compute_error)?;
    let fast_forward = repo
        .index()
        .checked_is_ancestor(ours.id(), base.id())
        .map_err(compute_error)?;
    deadline.check()?;
    let mut overlapping = Vec::new();
    let mut stale = Vec::new();
    let mut duplicated = Vec::new();
    let mut merge_base: Option<Commit> = None;
    let candidate = if already_current {
        ours.clone()
    } else if fast_forward {
        base.clone()
    } else {
        let bases = repo
            .index()
            .checked_common_ancestors(
                std::slice::from_ref(ours.id()),
                std::slice::from_ref(base.id()),
            )
            .map_err(compute_error)?;
        deadline.check()?;
        if bases.len() != 1 {
            let ids: Vec<_> = bases.iter().map(|id| id.hex()).collect();
            return Err(compute_error(crate::jj::ambiguous_merge_base_refusal(
                &snapshot.coordinate.branch,
                &snapshot.coordinate.base,
                &ids,
            )));
        }
        let graph_fork = repo.store().get_commit(&bases[0]).map_err(compute_error)?;
        let own_commits =
            branch_commits(repo.as_ref(), ours.id(), graph_fork.id(), deadline, None).await?;
        let verified = verified_integrations(
            repo.as_ref(),
            &own_commits,
            ours.id(),
            base.id(),
            snapshot,
            deadline,
        )
        .await?;
        let mut recorded = Vec::new();
        for record in verified {
            deadline.check()?;
            if repo
                .index()
                .checked_is_ancestor(graph_fork.id(), &record.base)
                .map_err(compute_error)?
            {
                recorded.push(record.base);
            }
        }
        merge_base = newest_recorded(repo.as_ref(), &recorded)?
            .map(|id| repo.store().get_commit(&id))
            .transpose()
            .map_err(compute_error)?;
        let fork = merge_base.clone().unwrap_or(graph_fork);
        let own = changed(&fork, &ours, deadline).await?;
        overlapping = changed(&fork, &base, deadline)
            .await?
            .into_iter()
            .map(|(_, path)| path)
            .filter(|path| own.iter().any(|(_, own)| own == path))
            .collect();
        let mut tx = repo.start_transaction();
        let tree = match &merge_base {
            Some(integrated) => {
                MergedTree::merge(Merge::from_vec(vec![
                    (ours.tree(), "branch".to_string()),
                    (
                        integrated.tree(),
                        format!("recorded integration {}", integrated.id().hex()),
                    ),
                    (base.tree(), "base".to_string()),
                ]))
                .await
            }
            None => {
                jj_lib::rewrite::merge_commit_trees(tx.repo(), &[ours.clone(), base.clone()]).await
            }
        }
        .map_err(compute_error)?;
        deadline.check()?;
        let mut tree = MergedTreeBuilder::new(tree);
        if let Some(carry) = resolution {
            for (path, _) in &carry.paths {
                deadline.check()?;
                let path =
                    RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
                let value = ours.tree().path_value(&path).await.map_err(compute_error)?;
                if !value.is_resolved() {
                    return Err(compute_error(
                        "catch-up refused: committed resolution path is unresolved",
                    ));
                }
                tree.set_or_remove(path, value);
            }
        }
        let mut tree = tree.write_tree().await.map_err(compute_error)?;
        deadline.check()?;
        let mut message = message.to_string();
        if let Some(integrated) = &merge_base {
            log::info!(
                "catch-up merge of `{}`: merging against the recorded integration {} instead of \
                 the graph's fork",
                snapshot.coordinate.branch,
                integrated.id().hex()
            );
            message = format!(
                "{}\n\n{RECORDED_MERGE_BASE_TRAILER} {}",
                message.trim_end(),
                integrated.id().hex()
            );
        }
        if let Some((taken, paths)) =
            take_regenerable_side(snapshot.regenerable.as_ref(), &tree, &ours, deadline).await?
        {
            message = format!(
                "{}\n\n{STALE_REGENERATION_TRAILER} {}",
                message.trim_end(),
                paths
                    .iter()
                    .map(|stale| stale.path.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            overlapping.retain(|path| !paths.iter().any(|stale| stale.path == *path));
            tree = taken;
            stale = paths;
        }
        let guarded =
            guard_duplication(repo, &fork, &ours, &base, tree, &overlapping, deadline).await?;
        tree = guarded.tree;
        duplicated = guarded.duplicated;
        if !guarded.remerged.is_empty() {
            let remerged = guarded
                .remerged
                .iter()
                .map(|(path, base)| format!("{path} ({})", &base[..base.len().min(12)]))
                .collect::<Vec<_>>()
                .join(", ");
            log::warn!(
                "catch-up merge of `{}`: the fork {} would repeat content the branch already holds; \
                 re-merged {remerged}",
                snapshot.coordinate.branch,
                fork.id().hex()
            );
            message = format!(
                "{}\n\n{INTEGRATED_BASE_TRAILER} {remerged}",
                message.trim_end()
            );
        }
        let commit = tx
            .repo_mut()
            .new_commit(vec![ours.id().clone(), base.id().clone()], tree)
            .set_description(message)
            .detach()
            .write_hidden()
            .await
            .map_err(compute_error)?;
        deadline.check()?;
        commit
    };
    let judged_against = merge_base.as_ref();
    if candidate.has_conflict() {
        let paths = conflict_paths(&candidate)?;
        return Err(AdvanceComputeError::Conflict(Box::new(
            diagnostic(
                snapshot,
                judged_against,
                &ours,
                &base,
                &candidate,
                &paths,
                deadline,
            )
            .await?,
        )));
    }
    if !duplicated.is_empty() {
        let paths: Vec<_> = duplicated
            .iter()
            .map(|finding: &crate::jj::ParseFailure| finding.path.clone())
            .collect();
        let mut refusal = diagnostic(
            snapshot,
            judged_against,
            &ours,
            &base,
            &candidate,
            &paths,
            deadline,
        )
        .await?;
        refusal.condition = crate::jj::ConflictCondition::Duplicated;
        refusal.validation = Some(crate::jj::ValidationRefusal {
            commit: candidate.id().hex(),
            failures: duplicated,
        });
        return Err(AdvanceComputeError::Conflict(Box::new(refusal)));
    }
    let failures =
        candidate_parse_failures(&ours, &base, &candidate, &overlapping, deadline).await?;
    if !failures.is_empty() {
        let paths: Vec<_> = failures
            .iter()
            .map(|failure| failure.path.clone())
            .collect();
        let mut refusal = diagnostic(
            snapshot,
            judged_against,
            &ours,
            &base,
            &candidate,
            &paths,
            deadline,
        )
        .await?;
        refusal.condition = crate::jj::ConflictCondition::Unparseable;
        refusal.validation = Some(crate::jj::ValidationRefusal {
            commit: candidate.id().hex(),
            failures,
        });
        return Err(AdvanceComputeError::Conflict(Box::new(refusal)));
    }
    let roots = candidate.tree().trees().await.map_err(compute_error)?;
    deadline.check()?;
    let root = roots
        .as_resolved()
        .ok_or_else(|| compute_error("merge candidate has unresolved trees"))?;
    let mut names = Vec::new();
    for entry in root.entries_non_recursive() {
        deadline.check()?;
        names.push(entry.name().as_internal_str());
    }
    let entries =
        cairn_common::conflict_scaffolding::conflict_scaffolding_in_root_listing(&names.join("\n"));
    if !entries.is_empty() {
        let mut refusal = diagnostic(
            snapshot,
            judged_against,
            &ours,
            &base,
            &candidate,
            &overlapping,
            deadline,
        )
        .await?;
        refusal.condition = crate::jj::ConflictCondition::ContentConflict;
        refusal.scaffolding = Some(crate::jj::ScaffoldingRefusal {
            commit: candidate.id().hex(),
            entries,
        });
        return Err(AdvanceComputeError::Conflict(Box::new(refusal)));
    }
    deadline.check()?;
    Ok((candidate, stale))
}

pub const INTEGRATED_BASE_TRAILER: &str = "Re-merged against base content the branch already held:";

struct DuplicationGuard {
    tree: MergedTree,
    remerged: Vec<(String, String)>,
    duplicated: Vec<crate::jj::ParseFailure>,
}

async fn guard_duplication(
    repo: &Arc<ReadonlyRepo>,
    fork: &Commit,
    ours: &Commit,
    base: &Commit,
    tree: MergedTree,
    paths: &[String],
    deadline: &Deadline,
) -> Result<DuplicationGuard, AdvanceComputeError> {
    let mut flagged = Vec::new();
    for path in paths {
        deadline.check()?;
        let mut sides = Vec::with_capacity(4);
        for side in [&fork.tree(), &ours.tree(), &base.tree(), &tree] {
            sides.push(file_content(side, path, deadline).await);
        }
        deadline.check()?;
        let [Ok(fork_side), Ok(crate::jj::FileContent::Text(ours_text)), Ok(crate::jj::FileContent::Text(theirs_text)), Ok(crate::jj::FileContent::Text(merged_text))] =
            <[_; 4]>::try_from(sides).expect("four sides")
        else {
            continue;
        };
        let Some(fork_text) = fork_side.mergeable().map(str::to_owned) else {
            continue;
        };
        if let Some(block) =
            crate::jj::duplicated_incoming_block(&fork_text, &ours_text, &theirs_text, &merged_text)
        {
            flagged.push((path, [fork_text, ours_text, theirs_text], block));
        }
    }
    if flagged.is_empty() {
        return Ok(DuplicationGuard {
            tree,
            remerged: Vec::new(),
            duplicated: Vec::new(),
        });
    }

    let history = base_side_history(repo, fork, base, deadline)?;
    let mut builder = MergedTreeBuilder::new(tree.clone());
    let mut remerged = Vec::new();
    let mut duplicated = Vec::new();
    for (path, [fork_text, ours_text, theirs_text], block) in flagged {
        let repo_path = RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
        let mut tried = vec![fork
            .tree()
            .path_value(&repo_path)
            .await
            .map_err(compute_error)?];
        let mut cleared = None;
        for commit in &history {
            deadline.check()?;
            let value = commit
                .tree()
                .path_value(&repo_path)
                .await
                .map_err(compute_error)?;
            if tried.contains(&value) {
                continue;
            }
            tried.push(value);
            let Ok(crate::jj::FileContent::Text(version)) =
                file_content(&commit.tree(), path, deadline).await
            else {
                continue;
            };
            let inputs = Merge::from_vec(vec![
                ours_text.as_bytes(),
                version.as_bytes(),
                theirs_text.as_bytes(),
            ]);
            let Some(merged) = jj_lib::files::try_merge(&inputs, repo.store().merge_options())
            else {
                continue;
            };
            let Ok(merged) = String::from_utf8(merged.into()) else {
                continue;
            };
            if crate::jj::duplicated_incoming_block(&fork_text, &ours_text, &theirs_text, &merged)
                .is_none()
            {
                cleared = Some((commit.id().hex(), merged));
                break;
            }
        }
        deadline.check()?;
        let Some((version, merged)) = cleared else {
            duplicated.push(crate::jj::ParseFailure {
                path: path.clone(),
                line: block.line,
                column: 1,
                message: block.describe(),
            });
            continue;
        };
        let (executable, copy_id) = match tree
            .path_value(&repo_path)
            .await
            .map_err(compute_error)?
            .as_resolved()
        {
            Some(Some(TreeValue::File {
                executable,
                copy_id,
                ..
            })) => (*executable, copy_id.clone()),
            _ => (false, CopyId::placeholder()),
        };
        let mut reader = futures::io::Cursor::new(merged.as_bytes());
        let id = repo
            .store()
            .write_file(&repo_path, &mut reader)
            .await
            .map_err(compute_error)?;
        builder.set_or_remove(
            repo_path,
            Merge::resolved(Some(TreeValue::File {
                id,
                executable,
                copy_id,
            })),
        );
        remerged.push((path.clone(), version));
    }
    let tree = if remerged.is_empty() {
        tree
    } else {
        builder.write_tree().await.map_err(compute_error)?
    };
    Ok(DuplicationGuard {
        tree,
        remerged,
        duplicated,
    })
}

fn base_side_history(
    repo: &Arc<ReadonlyRepo>,
    fork: &Commit,
    base: &Commit,
    deadline: &Deadline,
) -> Result<Vec<Commit>, AdvanceComputeError> {
    let mut history = Vec::new();
    let mut current = base.clone();
    loop {
        deadline.check()?;
        if repo
            .index()
            .checked_is_ancestor(current.id(), fork.id())
            .map_err(compute_error)?
        {
            break;
        }
        let parent = current.parent_ids().first().cloned();
        history.push(current);
        let Some(parent) = parent else { break };
        current = repo.store().get_commit(&parent).map_err(compute_error)?;
    }
    history.reverse();
    Ok(history)
}
