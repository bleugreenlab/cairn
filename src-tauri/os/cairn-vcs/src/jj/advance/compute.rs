use crate::ancestry::CheckedAncestry as _;
use std::collections::HashSet;
use std::time::Instant;

use jj_lib::backend::{CommitId, CopyId, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::merge::Merge;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::{MutableRepo, Repo as _};
use jj_lib::repo_path::RepoPathBuf;

use super::boundaries::replay_boundaries;
use super::budget::{elapsed_ms, ComputeBudget, ComputePhase, Deadline};
use super::content::{
    candidate_parse_failures, changed, conflict_paths, diagnostic, heal_refusal_diagnostic,
    take_regenerable_side, StaleRegenerable,
};
use super::error::{compute_error, AdvanceComputeError};
use super::evidence::{
    accepted_source_claims, branch_commits, exact_source_drops, indexed_evidence, rewrite_hidden,
    rewrite_predecessors, validate_removed_claims,
};
use super::heal::{heal_branch, newly_empty, prove_merge_collapse};
use super::integrations::{
    newest_recorded, resolve_recorded_integrations, rewrite_recorded_integration,
    verified_integrations,
};
use super::snapshot::{AdvanceCoordinate, BranchAdvanceSnapshot};

pub struct BranchAdvanceCandidate {
    pub(super) snapshot: BranchAdvanceSnapshot,
    pub(super) head: Commit,
    pub(super) healing: crate::jj::AncestryHeal,
    pub(super) dropped_commit_ids: Vec<String>,
    pub(super) stale_regenerable: Vec<StaleRegenerable>,
    pub(super) expires_at: Option<Instant>,
}

impl BranchAdvanceCandidate {
    pub fn coordinate(&self) -> &AdvanceCoordinate {
        self.snapshot.coordinate()
    }

    pub async fn withdrawal_changed_paths(&self) -> Result<Vec<String>, AdvanceComputeError> {
        if self.snapshot.withdrawal.is_none() {
            return Ok(Vec::new());
        }
        let deadline = Deadline::at(self.expires_at);
        let Some(refusal) = self.snapshot.verify_withdrawal(&deadline).await? else {
            return Ok(Vec::new());
        };
        let head = self
            .snapshot
            .repo
            .store()
            .get_commit(&indexed_evidence(
                self.snapshot.repo.as_ref(),
                &self.snapshot.coordinate.head,
            )?)
            .map_err(compute_error)?;
        let before = head.tree();
        let after = self.head.tree();
        let mut changed = Vec::new();
        for path in refusal.paths {
            deadline.check()?;
            let path_buf =
                RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
            if before.path_value(&path_buf).await.map_err(compute_error)?
                != after.path_value(&path_buf).await.map_err(compute_error)?
            {
                changed.push(path);
            }
        }
        Ok(changed)
    }

    pub fn stale_regenerable(&self) -> &[StaleRegenerable] {
        &self.stale_regenerable
    }

    pub fn head(&self) -> String {
        self.head.id().hex()
    }

    pub fn dropped_commit_ids(&self) -> &[String] {
        &self.dropped_commit_ids
    }

    pub fn tree(&self) -> Result<String, String> {
        self.head
            .tree_ids()
            .as_resolved()
            .map(|tree| tree.hex())
            .ok_or_else(|| "detached advance candidate has unresolved trees".to_string())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredMergeEdits {
    pub expected_head: String,
    pub expected_base: String,
    pub edits: Vec<(String, String)>,
}

pub fn compute_branch_advance(
    jj: &crate::jj::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&crate::jj::ResolutionCarry>,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    compute_branch_advance_with_declared(jj, snapshot, resolution, None, budget)
}

pub fn compute_branch_advance_with_declared(
    jj: &crate::jj::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&crate::jj::ResolutionCarry>,
    declared: Option<&DeclaredMergeEdits>,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    compute_with_recovery(jj, snapshot, resolution, declared, budget)
}

fn compute_with_recovery(
    jj: &crate::jj::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&crate::jj::ResolutionCarry>,
    declared: Option<&DeclaredMergeEdits>,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    if declared.is_some_and(|plan| {
        plan.expected_head != snapshot.coordinate.head
            || plan.expected_base != snapshot.coordinate.base
    }) {
        return Err(AdvanceComputeError::CoordinatesChanged);
    }
    let deadline = Deadline::for_replay(jj, &snapshot, budget);
    let patience = deadline.scope(jj);
    let (head, healing, dropped_commit_ids, stale_regenerable) =
        crate::jj::packed_refs::with_packed_refs_patience_for(
            &patience,
            crate::jj::PackedRefs::JjStore(&snapshot.store),
            "compute detached replay",
            || {
                let result = futures::executor::block_on(compute_candidate(
                    jj, &snapshot, resolution, declared, &deadline,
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
    deadline.check()?;
    Ok(BranchAdvanceCandidate {
        snapshot,
        head,
        healing,
        dropped_commit_ids,
        stale_regenerable,
        expires_at: deadline.expires_at,
    })
}

async fn apply_declared_edits(
    repo: &mut MutableRepo,
    candidate: &Commit,
    plan: &DeclaredMergeEdits,
    refused_paths: &[String],
    deadline: &Deadline,
) -> Result<Commit, AdvanceComputeError> {
    let paths: std::collections::BTreeSet<_> =
        plan.edits.iter().map(|(path, _)| path.as_str()).collect();
    let refused: std::collections::BTreeSet<_> = refused_paths.iter().map(String::as_str).collect();
    if paths.is_empty() || paths.len() != plan.edits.len() || paths != refused {
        return Err(compute_error(
            "declared structural merge does not exactly cover refused paths",
        ));
    }
    let mut tree = MergedTreeBuilder::new(candidate.tree());
    for (path, content) in &plan.edits {
        deadline.check()?;
        if let Some(failure) = crate::parse_gate::parse_failure(path, content) {
            return Err(compute_error(format!(
                "declared structural merge does not parse: {failure}"
            )));
        }
        let path = RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
        let current = candidate
            .tree()
            .path_value(&path)
            .await
            .map_err(compute_error)?;
        let (executable, copy_id) = match current.as_resolved() {
            Some(Some(TreeValue::File {
                executable,
                copy_id,
                ..
            })) => (*executable, copy_id.clone()),
            _ => (false, CopyId::placeholder()),
        };
        let mut reader = futures::io::Cursor::new(content.as_bytes());
        let id = repo
            .store()
            .write_file(&path, &mut reader)
            .await
            .map_err(compute_error)?;
        tree.set_or_remove(
            path,
            Merge::resolved(Some(TreeValue::File {
                id,
                executable,
                copy_id,
            })),
        );
    }
    let tree = tree.write_tree().await.map_err(compute_error)?;
    let resolved = repo
        .new_commit(vec![candidate.id().clone()], tree)
        .set_description("Merge declared registry lists element-wise after base advance")
        .detach()
        .write_hidden()
        .await
        .map_err(compute_error)?;
    repo.add_head(&resolved).await.map_err(compute_error)?;
    Ok(resolved)
}

async fn compute_candidate(
    jj: &crate::jj::JjEnv,
    snapshot: &BranchAdvanceSnapshot,
    resolution: Option<&crate::jj::ResolutionCarry>,
    declared: Option<&DeclaredMergeEdits>,
    deadline: &Deadline,
) -> Result<
    (
        Commit,
        crate::jj::AncestryHeal,
        Vec<String>,
        Vec<StaleRegenerable>,
    ),
    AdvanceComputeError,
> {
    deadline.check()?;
    snapshot.note(|observed| observed.phase = Some(ComputePhase::Scope));
    let repo = &snapshot.repo;
    let ours = repo
        .store()
        .get_commit(
            &CommitId::try_from_hex(&snapshot.coordinate.head)
                .ok_or_else(|| compute_error("invalid captured head"))?,
        )
        .map_err(compute_error)?;
    let base = repo
        .store()
        .get_commit(
            &CommitId::try_from_hex(&snapshot.coordinate.base)
                .ok_or_else(|| compute_error("invalid captured base"))?,
        )
        .map_err(compute_error)?;
    if base.has_conflict() {
        return Err(AdvanceComputeError::BaseConflicted {
            base: base.id().hex(),
        });
    }
    snapshot.verify_withdrawal(deadline).await?;
    if resolution.is_some_and(|carry| carry.expected_pre_tip != snapshot.coordinate.head) {
        return Err(AdvanceComputeError::CoordinatesChanged);
    }
    let needs_rebase = !repo
        .index()
        .checked_is_ancestor(base.id(), ours.id())
        .map_err(compute_error)?
        && !repo
            .index()
            .checked_is_ancestor(ours.id(), base.id())
            .map_err(compute_error)?;
    let floor = match &snapshot.replay_floor {
        Some(floor) => {
            if !repo
                .index()
                .checked_is_ancestor(floor, ours.id())
                .map_err(compute_error)?
            {
                return Err(compute_error(
                    "the replay floor is not an ancestor of the branch head",
                ));
            }
            floor.clone()
        }
        None => base.id().clone(),
    };
    let commits = branch_commits(repo.as_ref(), ours.id(), &floor, deadline, None).await?;
    let verified = verified_integrations(
        repo.as_ref(),
        &commits,
        ours.id(),
        base.id(),
        snapshot,
        deadline,
    )
    .await?;
    let flagged_in_history = commits
        .iter()
        .filter(|commit| commit.has_conflict())
        .count() as u64;
    snapshot.note(|observed| {
        observed.branch_commits = Some(commits.len() as u64);
        observed.flagged_in_history = Some(flagged_in_history);
    });
    let (pinned, mut mapping) =
        replay_boundaries(snapshot, &commits, &ours, &base, deadline).await?;
    let proven_base_versions: HashSet<_> = mapping.keys().cloned().collect();
    let mut dropped_ids = HashSet::new();
    let range = format!("({}..{})", floor.hex(), ours.id().hex());
    let rewrite_scope = if needs_rebase {
        range.clone()
    } else {
        format!("(({range} & conflicts()):: & {range})")
    };
    let excluded: Vec<_> = pinned
        .iter()
        .chain(mapping.keys())
        .map(|id| id.hex())
        .collect();
    let rewrite_scope = if excluded.is_empty() {
        rewrite_scope
    } else {
        format!("({rewrite_scope}) ~ ({})", excluded.join(" | "))
    };
    let bounded = deadline.scope(jj);
    let query = |expression: &str| {
        bounded.run(
            &snapshot.store,
            &[
                "log",
                "--at-op",
                &snapshot.coordinate.operation,
                "--ignore-working-copy",
                "-r",
                expression,
                "--no-graph",
                "-T",
                "commit_id",
            ],
            "inspect immutable detached replay scope",
        )
    };
    let immutable = query(&format!("{rewrite_scope} & immutable()")).map_err(compute_error)?;
    if !immutable.trim().is_empty() {
        let on_trunk = !query(&format!("{rewrite_scope} & ::trunk()"))
            .map_err(compute_error)?
            .trim()
            .is_empty();
        let cause = if on_trunk {
            "Some commits are already on the default branch; this branch has at least partly landed. Refusing to replay already-landed history."
        } else if !query(&format!("{rewrite_scope} & ::untracked_remote_bookmarks()"))
            .map_err(compute_error)?
            .trim()
            .is_empty()
        {
            "None of this branch's commits are on the default branch; nothing has landed. They are immutable because origin holds them under a remote bookmark this store does not track."
        } else {
            "Some of this branch's commits are immutable under the repository's configured policy."
        };
        return Err(compute_error(format!(
            "immutable commit in detached replay scope. {cause}"
        )));
    }
    let mut transaction = repo.start_transaction();
    let mut candidate = ours.clone();
    let mut replay_dropped = Vec::new();
    let rebase_started = Instant::now();
    snapshot.note(|observed| {
        observed.phase = Some(ComputePhase::Rebase);
        observed.rebase_ms = Some(0);
    });
    if !repo
        .index()
        .checked_is_ancestor(base.id(), ours.id())
        .map_err(compute_error)?
    {
        if repo
            .index()
            .checked_is_ancestor(ours.id(), base.id())
            .map_err(compute_error)?
        {
            candidate = base.clone();
        } else {
            for old in &commits {
                if let Some(id) = mapping.get(old.id()) {
                    candidate = repo.store().get_commit(id).map_err(compute_error)?;
                    continue;
                }
                if pinned.contains(old.id()) {
                    candidate = old.clone();
                    mapping.insert(old.id().clone(), old.id().clone());
                    continue;
                }
                crate::jj::reached_step("advance: before hidden rewrite");
                snapshot.note(|observed| observed.rebase_ms = Some(elapsed_ms(rebase_started)));
                deadline.check()?;
                let mut parents = Vec::new();
                for parent in old.parent_ids() {
                    let mut parent = mapping
                        .get(parent)
                        .cloned()
                        .unwrap_or_else(|| base.id().clone());
                    if transaction
                        .repo()
                        .index()
                        .checked_is_ancestor(&parent, base.id())
                        .map_err(compute_error)?
                    {
                        parent = base.id().clone();
                    }
                    if !parents.contains(&parent) {
                        parents.push(parent);
                    }
                }
                let collapse =
                    if old.parent_ids().len() > 1 && parents.len() != old.parent_ids().len() {
                        Some(prove_merge_collapse(
                            transaction.repo(),
                            old,
                            &parents,
                            &base,
                            &proven_base_versions,
                            &dropped_ids,
                            deadline,
                        )?)
                    } else {
                        None
                    };
                if parents == [base.id().clone()]
                    && old.parent_ids().len() == 1
                    && mapping.contains_key(&old.parent_ids()[0])
                    && old.tree_ids() == base.tree_ids()
                    && repo
                        .store()
                        .get_commit(&old.parent_ids()[0])
                        .map_err(compute_error)?
                        .tree_ids()
                        != old.tree_ids()
                {
                    dropped_ids.insert(old.id().clone());
                    replay_dropped.push(crate::jj::emptied::dropped_label(
                        &old.id().hex(),
                        old.description().lines().next().unwrap_or(""),
                    ));
                    candidate = base.clone();
                    mapping.insert(old.id().clone(), base.id().clone());
                    continue;
                }
                let records: Vec<_> = verified
                    .iter()
                    .filter(|record| parents != old.parent_ids() && &record.claim == old.id())
                    .collect();
                let ids: Vec<_> = records.iter().map(|record| record.base.clone()).collect();
                let current = match newest_recorded(transaction.repo(), &ids)? {
                    Some(id) => {
                        let integrated = repo.store().get_commit(&id).map_err(compute_error)?;
                        let previous = records
                            .iter()
                            .find(|record| record.base == id)
                            .and_then(|record| record.previous.as_ref());
                        rewrite_recorded_integration(
                            transaction.repo_mut(),
                            old,
                            &integrated,
                            previous,
                            parents,
                            deadline,
                        )
                        .await?
                    }
                    None => rewrite_hidden(transaction.repo_mut(), old, parents, deadline).await?,
                };
                let current = if snapshot.withdrawal.as_ref().is_some_and(|withdrawal| {
                    withdrawal
                        .claims
                        .iter()
                        .any(|pair| pair.claim == old.id().hex())
                }) {
                    let mut kept = Vec::new();
                    for line in current.description().lines() {
                        let names_withdrawn_base =
                            resolve_recorded_integrations(transaction.repo(), line)?
                                .iter()
                                .any(|id| snapshot.withdraws(old, id));
                        if !names_withdrawn_base {
                            kept.push(line);
                        }
                    }
                    let current = transaction
                        .repo_mut()
                        .rewrite_commit(&current)
                        .set_predecessors(rewrite_predecessors(old, deadline)?)
                        .set_description(kept.join("\n").trim_end())
                        .detach()
                        .write_hidden()
                        .await
                        .map_err(compute_error)?;
                    transaction
                        .repo_mut()
                        .add_head(&current)
                        .await
                        .map_err(compute_error)?;
                    current
                } else {
                    current
                };
                deadline.reached_step("advance: hidden commit written");
                deadline.check()?;
                candidate = if let Some(parent) =
                    newly_empty(transaction.repo(), old, &current, collapse.as_ref()).await?
                {
                    dropped_ids.insert(old.id().clone());
                    replay_dropped.push(crate::jj::emptied::dropped_label(
                        &old.id().hex(),
                        old.description().lines().next().unwrap_or(""),
                    ));
                    repo.store().get_commit(&parent).map_err(compute_error)?
                } else {
                    current
                };
                mapping.insert(old.id().clone(), candidate.id().clone());
            }
        }
    }
    snapshot.note(|observed| {
        observed.rebase_ms = Some(elapsed_ms(rebase_started));
        observed.phase = Some(ComputePhase::Validate);
    });
    deadline.reached_step("advance: before classification");
    if transaction
        .repo()
        .index()
        .checked_is_ancestor(candidate.id(), base.id())
        .map_err(compute_error)?
    {
        candidate = base.clone();
    }
    if candidate.has_conflict() {
        if let Some(carry) = resolution.filter(|carry| !carry.paths.is_empty()) {
            let mut tree = MergedTreeBuilder::new(candidate.tree());
            for (path, content) in &carry.paths {
                deadline.check()?;
                let path =
                    RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
                let value = match content {
                    crate::jj::CarriedContent::FromTip => {
                        ours.tree().path_value(&path).await.map_err(compute_error)?
                    }
                    crate::jj::CarriedContent::Text(text) => {
                        let old_value =
                            ours.tree().path_value(&path).await.map_err(compute_error)?;
                        let (executable, copy_id) = match old_value.as_resolved() {
                            Some(Some(TreeValue::File {
                                executable,
                                copy_id,
                                ..
                            })) => (*executable, copy_id.clone()),
                            _ => (false, CopyId::placeholder()),
                        };
                        let mut reader = futures::io::Cursor::new(text.as_bytes());
                        let id = repo
                            .store()
                            .write_file(&path, &mut reader)
                            .await
                            .map_err(compute_error)?;
                        Merge::resolved(Some(TreeValue::File {
                            id,
                            executable,
                            copy_id,
                        }))
                    }
                };
                tree.set_or_remove(path, value);
            }
            let tree = tree.write_tree().await.map_err(compute_error)?;
            candidate = transaction
                .repo_mut()
                .rewrite_commit(&candidate)
                .set_predecessors(rewrite_predecessors(&candidate, deadline)?)
                .set_tree(tree)
                .detach()
                .write_hidden()
                .await
                .map_err(compute_error)?;
            transaction
                .repo_mut()
                .add_head(&candidate)
                .await
                .map_err(compute_error)?;
        }
    }
    if candidate.has_conflict() {
        if let Some(plan) = declared {
            let paths: Vec<String> = conflict_paths(&candidate)?
                .into_iter()
                .filter(|path| {
                    !snapshot
                        .regenerable
                        .as_ref()
                        .is_some_and(|regenerable| regenerable.covers(path))
                })
                .collect();
            candidate =
                apply_declared_edits(transaction.repo_mut(), &candidate, plan, &paths, deadline)
                    .await?;
        }
    }
    let mut stale = Vec::new();
    if candidate.has_conflict() {
        if let Some((tree, taken)) = take_regenerable_side(
            snapshot.regenerable.as_ref(),
            &candidate.tree(),
            &ours,
            deadline,
        )
        .await?
        {
            candidate = transaction
                .repo_mut()
                .rewrite_commit(&candidate)
                .set_predecessors(rewrite_predecessors(&candidate, deadline)?)
                .set_tree(tree)
                .detach()
                .write_hidden()
                .await
                .map_err(compute_error)?;
            transaction
                .repo_mut()
                .add_head(&candidate)
                .await
                .map_err(compute_error)?;
            stale = taken;
        }
    }
    if candidate.has_conflict() {
        let paths = conflict_paths(&candidate)?;
        return Err(AdvanceComputeError::Conflict(Box::new(
            diagnostic(snapshot, None, &ours, &base, &candidate, &paths, deadline).await?,
        )));
    }
    let fork =
        crate::best_common_ancestor(repo.as_ref(), ours.id(), base.id()).map_err(compute_error)?;
    let mut overlapping = Vec::new();
    if let Some(fork) = fork {
        let fork = repo.store().get_commit(&fork).map_err(compute_error)?;
        let own = changed(&fork, &ours, deadline).await?;
        overlapping = changed(&ours, &candidate, deadline)
            .await?
            .into_iter()
            .map(|(_, path)| path)
            .filter(|path| own.iter().any(|(_, own)| own == path))
            .filter(|path| !stale.iter().any(|taken| taken.path == *path))
            .collect();
    }
    let mut failures =
        candidate_parse_failures(&ours, &base, &candidate, &overlapping, deadline).await?;
    if !failures.is_empty() {
        if let Some(plan) = declared {
            let paths: Vec<_> = failures
                .iter()
                .map(|failure| failure.path.clone())
                .collect();
            candidate =
                apply_declared_edits(transaction.repo_mut(), &candidate, plan, &paths, deadline)
                    .await?;
            failures =
                candidate_parse_failures(&ours, &base, &candidate, &overlapping, deadline).await?;
        }
    }
    if !failures.is_empty() {
        let paths: Vec<_> = failures
            .iter()
            .map(|failure| failure.path.clone())
            .collect();
        let mut refusal =
            diagnostic(snapshot, None, &ours, &base, &candidate, &paths, deadline).await?;
        refusal.condition = crate::jj::ConflictCondition::Unparseable;
        refusal.validation = Some(crate::jj::ValidationRefusal {
            commit: candidate.id().hex(),
            failures,
        });
        return Err(AdvanceComputeError::Conflict(Box::new(refusal)));
    }
    let backing = crate::jj::export::resolve_backing_checkout(&snapshot.store)
        .ok_or_else(|| compute_error("detached advance has no backing Git repository"))?;
    let bounded_jj = deadline.scope(jj);
    let entries = crate::jj::export::root_conflict_scaffolding(
        Some(&bounded_jj),
        &backing,
        &candidate.id().hex(),
    )
    .map_err(compute_error)?;
    if !entries.is_empty() {
        let mut refusal = diagnostic(
            snapshot,
            None,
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
    let (head, mut healing) = match heal_branch(
        transaction.repo_mut(),
        &candidate,
        &base,
        &pinned,
        &mut dropped_ids,
        deadline,
        snapshot.cost.as_ref(),
    )
    .await
    {
        Ok(healed) => healed,
        Err(AdvanceComputeError::HealRefused(refused)) => {
            return Err(heal_refusal_diagnostic(
                snapshot, &ours, &base, &candidate, *refused, deadline,
            )
            .await)
        }
        Err(error) => return Err(error),
    };
    snapshot.note(|observed| observed.phase = Some(ComputePhase::Claims));
    if !transaction
        .repo()
        .index()
        .checked_is_ancestor(base.id(), head.id())
        .map_err(compute_error)?
    {
        return Err(compute_error(
            "detached candidate does not include its captured base",
        ));
    }
    replay_dropped.append(&mut healing.dropped);
    healing.dropped = replay_dropped;
    let actual_drops = exact_source_drops(
        transaction.repo(),
        &commits,
        &head,
        &base,
        &proven_base_versions,
        &dropped_ids,
        deadline,
    )
    .await?;
    let dropped_commit_ids = accepted_source_claims(actual_drops, &proven_base_versions, deadline)?;
    validate_removed_claims(transaction.repo(), &head, &dropped_commit_ids, deadline)?;
    deadline.check()?;
    snapshot.note(|observed| observed.phase = Some(ComputePhase::Done));
    Ok((head, healing, dropped_commit_ids, stale))
}
