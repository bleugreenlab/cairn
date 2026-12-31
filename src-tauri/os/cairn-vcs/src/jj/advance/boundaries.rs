use crate::ancestry::CheckedAncestry as _;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use futures::StreamExt as _;
use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::RefName;
use jj_lib::repo::{ReadonlyRepo, Repo as _};
use jj_lib::revset::ResolvedRevsetExpression;

use super::budget::Deadline;
use super::error::{compute_error, AdvanceComputeError};
use super::evidence::ReceiptScanBudget;
use super::snapshot::BranchAdvanceSnapshot;
use crate::jj::landed_receipt::receipts_of;

fn foreign_heads(
    repo: &ReadonlyRepo,
    branch: &str,
    dependents: Option<&HashSet<String>>,
) -> Vec<CommitId> {
    repo.view()
        .local_bookmarks()
        .filter(|(name, _)| {
            *name != RefName::new(branch)
                && !dependents.is_some_and(|names| names.contains(name.as_str()))
        })
        .flat_map(|(_, target)| target.added_ids().cloned())
        .chain(
            repo.view()
                .local_tags()
                .flat_map(|(_, target)| target.added_ids().cloned()),
        )
        .collect()
}

pub(crate) fn branch_tip_divergent(
    repo: &ReadonlyRepo,
    branch: &str,
    tip: &CommitId,
) -> Result<bool, String> {
    let limit = Instant::now() + Duration::from_secs(10);
    let commit = repo
        .store()
        .get_commit(tip)
        .map_err(|error| error.to_string())?;
    let targets = repo
        .resolve_change_id(commit.change_id())
        .map_err(|error| error.to_string())?
        .ok_or("change ID has no visible targets")?;
    let foreign = foreign_heads(repo, branch, None);
    for (_, other) in targets.visible_with_offsets() {
        if other == tip {
            continue;
        }
        let mut owned = false;
        for anchor in &foreign {
            if Instant::now() >= limit {
                return Err("branch ownership inspection timed out".into());
            }
            if repo
                .index()
                .checked_is_ancestor(other, anchor)
                .map_err(|error| error.to_string())?
            {
                owned = true;
                break;
            }
        }
        if !owned {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) async fn replay_boundaries(
    snapshot: &BranchAdvanceSnapshot,
    commits: &[Commit],
    head: &Commit,
    base: &Commit,
    deadline: &Deadline,
) -> Result<(HashSet<CommitId>, HashMap<CommitId, CommitId>), AdvanceComputeError> {
    let repo = snapshot.repo.as_ref();
    let foreign = foreign_heads(
        repo,
        &snapshot.coordinate.branch,
        snapshot.dependent_bookmarks.as_ref(),
    );
    let mut independent = Vec::new();
    for anchor in foreign {
        deadline.check()?;
        if !repo
            .index()
            .checked_is_ancestor(head.id(), &anchor)
            .map_err(compute_error)?
        {
            independent.push(anchor);
        }
    }
    let considered: HashSet<_> = commits
        .iter()
        .flat_map(|commit| {
            std::iter::once(commit.id().clone()).chain(commit.parent_ids().iter().cloned())
        })
        .collect();
    let expression = ResolvedRevsetExpression::commits(independent)
        .ancestors()
        .intersection(&ResolvedRevsetExpression::commits(
            considered.into_iter().collect(),
        ));
    let owners = expression.evaluate(repo).map_err(compute_error)?;
    let mut stream = owners.stream();
    let mut foreign_owned = HashSet::new();
    while let Some(id) = stream.next().await {
        deadline.check()?;
        foreign_owned.insert(id.map_err(compute_error)?);
    }
    let range: HashSet<_> = commits.iter().map(|commit| commit.id().clone()).collect();
    let mut primary = HashSet::new();
    let mut next = head.clone();
    while range.contains(next.id()) {
        deadline.check()?;
        primary.insert(next.id().clone());
        let Some(first) = next.parent_ids().first() else {
            break;
        };
        let owned = &foreign_owned;
        let unowned: Vec<_> = next
            .parent_ids()
            .iter()
            .filter(|id| !owned.contains(id))
            .collect();
        let base_arm = next
            .parent_ids()
            .iter()
            .skip(1)
            .map(|id| {
                repo.index()
                    .checked_is_ancestor(id, base.id())
                    .map_err(compute_error)
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .any(|is_base| is_base);
        let parent = if next.parent_ids().len() > 1 && owned.contains(first) && !base_arm {
            if snapshot.dependent_bookmarks.is_none() {
                return Err(AdvanceComputeError::AmbiguousOwnership {
                    commit: next.id().hex(),
                });
            }
            if unowned.len() != 1 {
                return Err(AdvanceComputeError::AmbiguousOwnership {
                    commit: next.id().hex(),
                });
            }
            unowned[0]
        } else {
            first
        };
        next = repo.store().get_commit(parent).map_err(compute_error)?;
    }
    let mut pinned = HashSet::new();
    for commit in commits {
        deadline.check()?;
        if primary.contains(commit.id()) {
            continue;
        }
        if foreign_owned.contains(commit.id()) {
            pinned.insert(commit.id().clone());
        }
    }
    let eligible: Vec<_> = commits.iter().collect();
    let mut mapping = HashMap::new();
    let mut by_change: HashMap<CommitId, HashSet<CommitId>> = HashMap::new();
    for old in &eligible {
        deadline.check()?;
        let targets: HashSet<_> = repo
            .resolve_change_id(old.change_id())
            .map_err(compute_error)?
            .map(|changes| changes.targets.into_iter().map(|(id, _)| id).collect())
            .unwrap_or_default();
        if let Some(id) = exact_base_successor(
            repo,
            old,
            base,
            &targets,
            !pinned.contains(old.id()),
            deadline,
        )? {
            mapping.insert(old.id().clone(), id);
        } else {
            by_change.insert(old.id().clone(), targets);
        }
    }
    if by_change.is_empty() {
        return retain_replay_boundaries(repo, commits, pinned, mapping, deadline).await;
    }
    crate::jj::reached_step("advance: scan squash receipts");
    let expression = ResolvedRevsetExpression::commit(base.id().clone())
        .ancestors()
        .minus(&ResolvedRevsetExpression::commit(head.id().clone()).ancestors());
    let indexed = expression.evaluate(repo).map_err(compute_error)?;
    let mut stream = indexed.stream();
    let mut receipt_candidates: HashMap<CommitId, HashSet<CommitId>> = HashMap::new();
    let mut scan_budget = ReceiptScanBudget::default();
    while let Some(id) = stream.next().await {
        deadline.check()?;
        let id = id.map_err(compute_error)?;
        let newer = match repo.store().get_commit(&id) {
            Ok(commit) => commit,
            Err(jj_lib::backend::BackendError::ObjectNotFound { .. }) => continue,
            Err(error) => return Err(compute_error(error)),
        };
        let receipts = receipts_of(repo, &newer).map_err(compute_error)?;
        scan_budget.record(receipts.len(), deadline)?;
        for predecessor in &receipts {
            deadline.check()?;
            if predecessor.hex().len() != repo.store().commit_id_length() * 2 {
                return Err(AdvanceComputeError::UnknownEvidence {
                    commit: predecessor.hex(),
                });
            }
            if by_change.contains_key(predecessor) {
                receipt_candidates
                    .entry(predecessor.clone())
                    .or_default()
                    .insert(id.clone());
            }
        }
    }
    for old in eligible {
        let Some(mut targets) = by_change.remove(old.id()) else {
            continue;
        };
        targets.extend(receipt_candidates.remove(old.id()).unwrap_or_default());
        if let Some(id) = exact_base_successor(
            repo,
            old,
            base,
            &targets,
            !pinned.contains(old.id()),
            deadline,
        )? {
            mapping.insert(old.id().clone(), id);
        }
    }
    retain_replay_boundaries(repo, commits, pinned, mapping, deadline).await
}

async fn retain_replay_boundaries(
    repo: &dyn jj_lib::repo::Repo,
    commits: &[Commit],
    potential_pins: HashSet<CommitId>,
    mut mapping: HashMap<CommitId, CommitId>,
    deadline: &Deadline,
) -> Result<(HashSet<CommitId>, HashMap<CommitId, CommitId>), AdvanceComputeError> {
    let range: HashSet<_> = commits.iter().map(|commit| commit.id().clone()).collect();
    let mut retained = HashSet::new();
    loop {
        deadline.check()?;
        let previous = mapping.len();
        let mut roots = HashSet::new();
        for commit in commits {
            deadline.check()?;
            if potential_pins.contains(commit.id()) || mapping.contains_key(commit.id()) {
                continue;
            }
            for parent in commit.parent_ids() {
                deadline.check()?;
                if potential_pins.contains(parent) && !mapping.contains_key(parent) {
                    roots.insert(parent.clone());
                }
            }
        }
        if !roots.is_empty() {
            let expression = ResolvedRevsetExpression::commits(roots.into_iter().collect())
                .ancestors()
                .intersection(&ResolvedRevsetExpression::commits(
                    range.iter().cloned().collect(),
                ));
            let ancestors = expression.evaluate(repo).map_err(compute_error)?;
            let mut stream = ancestors.stream();
            while let Some(id) = stream.next().await {
                deadline.check()?;
                retained.insert(id.map_err(compute_error)?);
            }
        }
        mapping.retain(|id, _| !retained.contains(id));
        for commit in commits {
            deadline.check()?;
            if !mapping.contains_key(commit.id()) {
                continue;
            }
            let mut complete = true;
            for parent in commit.parent_ids() {
                deadline.check()?;
                if range.contains(parent)
                    && !mapping.contains_key(parent)
                    && !retained.contains(parent)
                {
                    complete = false;
                    break;
                }
            }
            if !complete {
                mapping.remove(commit.id());
            }
        }
        if mapping.len() == previous {
            break;
        }
    }
    let pinned = potential_pins
        .into_iter()
        .filter(|id| !mapping.contains_key(id))
        .collect();
    Ok((pinned, mapping))
}

pub(super) fn exact_base_successor(
    repo: &dyn jj_lib::repo::Repo,
    old: &Commit,
    base: &Commit,
    targets: &HashSet<CommitId>,
    allow_temporal: bool,
    deadline: &Deadline,
) -> Result<Option<CommitId>, AdvanceComputeError> {
    let mut successor: Option<CommitId> = None;
    let mut ambiguous = false;
    for id in targets {
        deadline.check()?;
        if !repo
            .index()
            .checked_is_ancestor(id, base.id())
            .map_err(compute_error)?
        {
            continue;
        }
        let newer = match repo.store().get_commit(id) {
            Ok(commit) => commit,
            Err(jj_lib::backend::BackendError::ObjectNotFound { .. }) => continue,
            Err(error) => return Err(compute_error(error)),
        };
        if !receipts_of(repo, &newer)
            .map_err(compute_error)?
            .contains(old.id())
        {
            continue;
        }
        if let Some(chosen) = &successor {
            if repo
                .index()
                .checked_is_ancestor(id, chosen)
                .map_err(compute_error)?
            {
                successor = Some(id.clone());
            } else if !repo
                .index()
                .checked_is_ancestor(chosen, id)
                .map_err(compute_error)?
            {
                ambiguous = true;
            }
        } else {
            successor = Some(id.clone());
        }
    }
    let successor = if ambiguous { None } else { successor };
    if !allow_temporal {
        if let Some(id) = &successor {
            let newer = repo.store().get_commit(id).map_err(compute_error)?;
            if newer.change_id() == old.change_id() {
                return Ok(None);
            }
        }
    }
    Ok(successor)
}
