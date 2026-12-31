use crate::ancestry::CheckedAncestry as _;
use std::collections::{HashMap, HashSet};
use std::time::Instant;

use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::{MutableRepo, Repo as _};
use jj_lib::repo_path::RepoPathBuf;

use super::budget::{elapsed_ms, ComputePhase, Deadline, ReplayCostObservation, ReplayCostProbe};
use super::content::{changed, conflict_paths};
use super::error::{compute_error, AdvanceComputeError};
use super::evidence::{branch_commits, rewrite_hidden, rewrite_predecessors};

fn tree_label(commit: &Commit) -> String {
    commit
        .tree_ids()
        .as_resolved()
        .map_or_else(|| "<conflicted>".to_string(), |tree| tree.hex())
}

async fn replace_paths(
    tree: MergedTree,
    source: &Commit,
    paths: &[String],
    deadline: &Deadline,
) -> Result<MergedTree, AdvanceComputeError> {
    let mut tree = MergedTreeBuilder::new(tree);
    for path in paths {
        deadline.check()?;
        let path = RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
        let value = source
            .tree()
            .path_value(&path)
            .await
            .map_err(compute_error)?;
        if !value.is_resolved() {
            return Err(compute_error("ancestry heal source has unresolved paths"));
        }
        tree.set_or_remove(path, value);
    }
    tree.write_tree().await.map_err(compute_error)
}

pub(super) async fn write_with_tree(
    repo: &mut MutableRepo,
    old: &Commit,
    parents: Vec<CommitId>,
    tree: MergedTree,
    deadline: &Deadline,
) -> Result<Commit, AdvanceComputeError> {
    if parents == old.parent_ids() && tree.tree_ids() == old.tree_ids() {
        return Ok(old.clone());
    }
    let commit = repo
        .rewrite_commit(old)
        .set_parents(parents)
        .set_tree(tree)
        .set_predecessors(rewrite_predecessors(old, deadline)?)
        .detach()
        .write_hidden()
        .await
        .map_err(compute_error)?;
    repo.add_head(&commit).await.map_err(compute_error)?;
    Ok(commit)
}

async fn own_changes(
    repo: &MutableRepo,
    commit: &Commit,
    paths: &[String],
    deadline: &Deadline,
) -> Result<Vec<String>, AdvanceComputeError> {
    let Some(parent) = commit.parent_ids().first() else {
        return Ok(paths.to_vec());
    };
    let parent = repo.store().get_commit(parent).map_err(compute_error)?;
    let mut own = Vec::new();
    for path in paths {
        deadline.check()?;
        let repo_path = RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
        if commit
            .tree()
            .path_value(&repo_path)
            .await
            .map_err(compute_error)?
            != parent
                .tree()
                .path_value(&repo_path)
                .await
                .map_err(compute_error)?
        {
            own.push(path.clone());
        }
    }
    Ok(own)
}

pub(super) struct ProvenMergeCollapse {
    source: CommitId,
    parent: CommitId,
}

pub(super) fn prove_merge_collapse(
    repo: &dyn jj_lib::repo::Repo,
    old: &Commit,
    parents: &[CommitId],
    base: &Commit,
    proven: &HashSet<CommitId>,
    dropped: &HashSet<CommitId>,
    deadline: &Deadline,
) -> Result<ProvenMergeCollapse, AdvanceComputeError> {
    let refusal = || {
        compute_error(
            "replay would collapse distinct merge parents without individual integration proof",
        )
    };
    if old.parent_ids().len() <= 1 || parents != [base.id().clone()] {
        return Err(refusal());
    }
    for parent in old.parent_ids() {
        deadline.check()?;
        if !proven.contains(parent)
            && !dropped.contains(parent)
            && !repo
                .index()
                .checked_is_ancestor(parent, base.id())
                .map_err(compute_error)?
        {
            return Err(refusal());
        }
    }
    Ok(ProvenMergeCollapse {
        source: old.id().clone(),
        parent: base.id().clone(),
    })
}

pub(super) async fn newly_empty(
    repo: &MutableRepo,
    before: &Commit,
    after: &Commit,
    collapse: Option<&ProvenMergeCollapse>,
) -> Result<Option<CommitId>, AdvanceComputeError> {
    if after.parent_ids().len() != 1 {
        return Ok(None);
    }
    let collapsed_merge = before.parent_ids().len() > 1;
    if collapsed_merge {
        if !collapse.is_some_and(|proof| {
            proof.source == *before.id() && after.parent_ids() == [proof.parent.clone()]
        }) {
            return Err(compute_error(
                "[ADVANCE-MERGE-INVARIANT] unproven merge collapse cannot be emptied",
            ));
        }
    } else if before.parent_ids().len() != 1 {
        return Ok(None);
    }
    let parent = repo
        .store()
        .get_commit(&after.parent_ids()[0])
        .map_err(compute_error)?;
    if after.tree_ids() != parent.tree_ids() {
        return Ok(None);
    }
    if collapsed_merge {
        return Ok(Some(parent.id().clone()));
    }
    let old_parent = repo
        .store()
        .get_commit(&before.parent_ids()[0])
        .map_err(compute_error)?;
    Ok((before.tree_ids() != old_parent.tree_ids()).then(|| parent.id().clone()))
}

pub(super) async fn heal_branch(
    repo: &mut MutableRepo,
    head: &Commit,
    base: &Commit,
    pinned: &HashSet<CommitId>,
    dropped_ids: &mut HashSet<CommitId>,
    deadline: &Deadline,
    cost: Option<&ReplayCostProbe>,
) -> Result<(Commit, crate::jj::AncestryHeal), AdvanceComputeError> {
    let started = Instant::now();
    let note = |update: &dyn Fn(&mut ReplayCostObservation)| {
        if let Some(cost) = cost {
            cost.record(|observed| {
                update(observed);
                observed.heal_ms = Some(elapsed_ms(started));
            });
        }
    };
    note(&|observed| observed.phase = Some(ComputePhase::Heal));
    let refused = |guard: crate::jj::HealGuard, healed: Option<&Commit>, paths: Vec<String>| {
        AdvanceComputeError::HealRefused(Box::new(crate::jj::ConflictDiagnostic::heal_refused(
            crate::jj::HealRefusal {
                guard,
                pre_heal_tip: head.id().hex(),
                pre_heal_tree: tree_label(head),
                healed_tip: healed.map(|commit| commit.id().hex()),
                healed_tree: healed.map(tree_label),
                paths,
            },
        )))
    };
    let before = branch_commits(repo, head.id(), base.id(), deadline, None).await?;
    let flagged = before.iter().filter(|commit| commit.has_conflict()).count() as u64;
    note(&|observed| {
        observed.flagged_after_rebase = Some(flagged);
        observed.affected_paths = Some(0);
    });
    if flagged == 0 {
        return Ok((
            head.clone(),
            crate::jj::AncestryHeal {
                tip: head.id().hex(),
                ..Default::default()
            },
        ));
    }
    let mut mapping: HashMap<CommitId, CommitId> = HashMap::new();
    let mut healed = Vec::new();
    let mut dropped = Vec::new();
    let mut affected: HashSet<String> = HashSet::new();
    for old in &before {
        let affected_now = affected.len() as u64;
        note(&|observed| observed.affected_paths = Some(affected_now));
        deadline.check()?;
        if pinned.contains(old.id()) {
            if old.has_conflict() {
                return Err(refused(
                    crate::jj::HealGuard::ForeignConflictedHistory {
                        commit: old.id().hex(),
                    },
                    None,
                    conflict_paths(old)?,
                ));
            }
            mapping.insert(old.id().clone(), old.id().clone());
            continue;
        }
        let parents = old
            .parent_ids()
            .iter()
            .map(|id| mapping.get(id).unwrap_or(id).clone())
            .collect();
        // WHY: each commit gets the tree it must hold, not its diff rebased onto a healed parent:
        // that rebase can leave a re-applied resolution clean but different, and the commits above
        // it then undo the base's change.
        let mut resolved_paths = None;
        let current = if old.has_conflict() {
            let paths = conflict_paths(old)?;
            if paths.is_empty() {
                return Err(refused(
                    crate::jj::HealGuard::NoConflictedPaths {
                        commit: old.id().hex(),
                    },
                    None,
                    Vec::new(),
                ));
            }
            let tree = replace_paths(old.tree(), head, &paths, deadline).await?;
            let current = write_with_tree(repo, old, parents, tree, deadline).await?;
            deadline.reached_step("ancestry heal: commit resolved");
            note(&|observed| observed.restored_commits += 1);
            let own = own_changes(repo, &current, &paths, deadline).await?;
            if !own.is_empty() {
                affected.extend(own.iter().cloned());
                resolved_paths = Some(own);
            }
            current
        } else {
            write_with_tree(repo, old, parents, old.tree(), deadline).await?
        };
        if current.has_conflict() {
            return Err(refused(
                crate::jj::HealGuard::RemainsConflicted {
                    commit: old.id().hex(),
                },
                None,
                conflict_paths(&current)?,
            ));
        }
        if let Some(parent) = newly_empty(repo, old, &current, None).await? {
            dropped_ids.insert(old.id().clone());
            dropped_ids.extend(old.store_commit().predecessors.iter().cloned());
            dropped.push(crate::jj::emptied::dropped_label(
                &old.id().hex(),
                old.description().lines().next().unwrap_or(""),
            ));
            mapping.insert(old.id().clone(), parent);
        } else {
            if let Some(paths) = resolved_paths {
                healed.push((old.id().clone(), paths));
            }
            mapping.insert(old.id().clone(), current.id().clone());
        }
    }
    let affected_now = affected.len() as u64;
    note(&|observed| observed.affected_paths = Some(affected_now));
    let final_id = mapping.get(head.id()).unwrap_or(head.id()).clone();
    let final_head = repo.store().get_commit(&final_id).map_err(compute_error)?;
    if final_head.tree_ids() != head.tree_ids() {
        let paths = changed(head, &final_head, deadline).await?;
        return Err(refused(
            crate::jj::HealGuard::TipTreeChanged,
            Some(&final_head),
            paths.into_iter().map(|(_, path)| path).collect(),
        ));
    }
    let final_commits = branch_commits(repo, final_head.id(), base.id(), deadline, None).await?;
    let healed_report = healed
        .iter()
        .map(|(id, paths)| {
            let commit = repo.store().get_commit(id).map_err(compute_error)?;
            Ok(crate::jj::HealedCommit {
                change_id: commit.change_id().reverse_hex(),
                paths: paths.clone(),
            })
        })
        .collect::<Result<Vec<_>, AdvanceComputeError>>()?;
    let notes: HashMap<CommitId, Vec<String>> = healed
        .into_iter()
        .filter_map(|(old, paths)| mapping.get(&old).cloned().map(|id| (id, paths)))
        .filter(|(id, _)| final_commits.iter().any(|commit| commit.id() == id))
        .collect();
    let mut annotated = HashMap::new();
    let mut first = true;
    for old in final_commits {
        note(&|_| {});
        deadline.check()?;
        if pinned.contains(old.id()) {
            annotated.insert(old.id().clone(), old.id().clone());
            continue;
        }
        let parents = old
            .parent_ids()
            .iter()
            .map(|id| annotated.get(id).unwrap_or(id).clone())
            .collect();
        let mut current = rewrite_hidden(repo, &old, parents, deadline).await?;
        if let Some(paths) = notes.get(old.id()) {
            let note = crate::jj::heal::heal_note(
                &base.id().hex(),
                &head.id().hex(),
                head.description().lines().next().unwrap_or(""),
                paths,
                if first { &dropped } else { &[] },
            );
            first = false;
            current = repo
                .rewrite_commit(&current)
                .set_predecessors(rewrite_predecessors(&current, deadline)?)
                .set_description(format!("{}\n\n{note}", old.description().trim_end()))
                .detach()
                .write_hidden()
                .await
                .map_err(compute_error)?;
            repo.add_head(&current).await.map_err(compute_error)?;
        }
        annotated.insert(old.id().clone(), current.id().clone());
    }
    let id = annotated.get(final_head.id()).unwrap_or(final_head.id());
    let result = repo.store().get_commit(id).map_err(compute_error)?;
    if result.tree_ids() != head.tree_ids() {
        let paths = changed(head, &result, deadline).await?;
        return Err(refused(
            crate::jj::HealGuard::AnnotatedTipTreeChanged,
            Some(&result),
            paths.into_iter().map(|(_, path)| path).collect(),
        ));
    }
    let report = crate::jj::AncestryHeal {
        tip: result.id().hex(),
        healed: healed_report,
        dropped,
    };
    note(&|_| {});
    Ok((result, report))
}
