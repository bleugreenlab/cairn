use crate::ancestry::CheckedAncestry as _;
use std::collections::HashSet;
use std::path::Path;

use futures::StreamExt as _;
use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::RefName;
use jj_lib::repo::{MutableRepo, Repo as _};
use jj_lib::revset::ResolvedRevsetExpression;
use jj_lib::rewrite::CommitRewriter;

use super::budget::{ComputeBudget, Deadline};
use super::error::{compute_error, AdvanceComputeError, EvidenceDomain};
use super::snapshot::normal_target;
use crate::jj::landed_receipt::receipts_of;

#[cfg(test)]
thread_local! {
    pub(super) static REMOTE_PROOF_ANCESTOR_LIMIT: std::cell::Cell<usize> = const { std::cell::Cell::new(4095) };
}

pub(super) const SOURCE_HISTORY_LIMIT: usize = 4096;
pub(super) const RECEIPT_CAPACITY: usize = 32_768;
pub(super) const SQUASH_RECEIPT_LIMIT: usize = RECEIPT_CAPACITY;
pub(super) const REWRITE_RECEIPT_LIMIT: usize = RECEIPT_CAPACITY;
pub(super) const ACCEPTED_SOURCE_CLAIM_LIMIT: usize = 4096;
pub(super) const TEMPORAL_PREDECESSOR_LIMIT: usize = 64;

#[derive(Debug, Clone)]
pub struct AcceptedAdvanceDrops {
    pub head_after: String,
    pub dropped_commit_ids: Vec<String>,
}

pub fn origin_copy_is_superseded_with_accepted(
    jj: &crate::jj::JjEnv,
    store: &Path,
    branch: &str,
    local: &str,
    remote: &str,
    accepted: &[AcceptedAdvanceDrops],
    budget: impl Into<ComputeBudget>,
) -> Result<bool, AdvanceComputeError> {
    let deadline = Deadline::new(budget, jj.operation_deadline);
    deadline.check()?;
    let git_dir =
        crate::jj::store_git_dir(store).ok_or_else(|| compute_error("resolve proof store"))?;
    let _lease = crate::jj::object_lease::ObjectLease::acquire(&git_dir).map_err(compute_error)?;
    futures::executor::block_on(async {
        deadline.check()?;
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(compute_error)?;
        deadline.check()?;
        let local = indexed_evidence(repo.as_ref(), local)?;
        let tracked = repo.view().get_remote_bookmark(
            RefName::new(branch).to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
        );
        if !tracked.is_tracked()
            || tracked
                .target
                .as_normal()
                .is_none_or(|id| id.hex() != remote)
        {
            return Ok(false);
        }
        let remote = indexed_evidence(repo.as_ref(), remote)?;
        if !normal_target(&repo, branch).is_ok_and(|target| target == local) {
            return Err(AdvanceComputeError::CoordinatesChanged);
        }
        let origin_only = ResolvedRevsetExpression::commit(remote)
            .ancestors()
            .minus(&ResolvedRevsetExpression::commit(local.clone()).ancestors())
            .intersection(&ResolvedRevsetExpression::visible_heads().ancestors());
        let visible = origin_only.evaluate(repo.as_ref()).map_err(compute_error)?;
        let mut stream = visible.stream();
        let mut missing = HashSet::new();
        while let Some(id) = stream.next().await {
            deadline.check()?;
            missing.insert(id.map_err(compute_error)?);
        }
        for claim in accepted {
            deadline.check()?;
            let head_after = parsed_evidence(repo.as_ref(), &claim.head_after)?;
            if !repo.index().has_id(&head_after).map_err(compute_error)? {
                continue;
            }
            if !repo
                .index()
                .checked_is_ancestor(&head_after, &local)
                .map_err(compute_error)?
            {
                continue;
            }
            for dropped in &claim.dropped_commit_ids {
                deadline.check()?;
                if dropped.len() != repo.store().commit_id_length() * 2 {
                    return Err(AdvanceComputeError::UnknownEvidence {
                        commit: dropped.clone(),
                    });
                }
                let id = CommitId::try_from_hex(dropped).ok_or_else(|| {
                    AdvanceComputeError::UnknownEvidence {
                        commit: dropped.clone(),
                    }
                })?;
                missing.remove(&id);
            }
        }
        // WHY: an ordinary jj amendment may retain only one predecessor, so exact predecessor edges
        // are followed beside the flattened metadata.
        let ancestors = ResolvedRevsetExpression::commit(local.clone())
            .ancestors()
            .minus(&ResolvedRevsetExpression::commit(local.clone()))
            .evaluate(repo.as_ref())
            .map_err(compute_error)?;
        let mut stream = ancestors.stream();
        let mut direct_head = Some(repo.store().get_commit(&local).map_err(compute_error)?);
        #[cfg(not(test))]
        let ancestor_limit = 4095;
        #[cfg(test)]
        let ancestor_limit = REMOTE_PROOF_ANCESTOR_LIMIT.with(std::cell::Cell::get);
        let mut visited = HashSet::new();
        let mut edges = 0usize;
        let mut inspected = 0usize;
        while !missing.is_empty() {
            deadline.check()?;
            let commit = if let Some(head) = direct_head.take() {
                head
            } else {
                if inspected >= ancestor_limit {
                    break;
                }
                let Some(id) = stream.next().await else { break };
                inspected += 1;
                repo.store()
                    .get_commit(&id.map_err(compute_error)?)
                    .map_err(compute_error)?
            };
            let mut pending = Vec::new();
            for id in &receipts_of(repo.as_ref(), &commit).map_err(compute_error)? {
                deadline.check()?;
                missing.remove(id);
                if pending.len() < 16_384 {
                    pending.push((id.clone(), 1usize));
                }
            }
            while let Some((id, depth)) = pending.pop() {
                deadline.check()?;
                missing.remove(&id);
                if missing.is_empty() {
                    break;
                }
                if depth >= 64
                    || visited.len() >= 4096
                    || edges >= 16_384
                    || !visited.insert(id.clone())
                {
                    continue;
                }
                edges += 1;
                let Ok(predecessor) = repo.store().get_commit(&id) else {
                    continue;
                };
                for older in &receipts_of(repo.as_ref(), &predecessor).map_err(compute_error)? {
                    deadline.check()?;
                    missing.remove(older);
                    if pending.len() < 16_384 {
                        pending.push((older.clone(), depth + 1));
                    }
                }
            }
        }
        deadline.check()?;
        if missing.is_empty() {
            Ok(true)
        } else {
            let mut commits: Vec<_> = missing.into_iter().map(|id| id.hex()).collect();
            commits.sort();
            Err(AdvanceComputeError::UnaccountedRemoteCommits { commits })
        }
    })
}

pub(super) fn indexed_evidence(
    repo: &dyn jj_lib::repo::Repo,
    hex: &str,
) -> Result<CommitId, AdvanceComputeError> {
    let id = parsed_evidence(repo, hex)?;
    if !repo.index().has_id(&id).map_err(compute_error)? {
        return Err(AdvanceComputeError::UnknownEvidence {
            commit: hex.to_string(),
        });
    }
    Ok(id)
}

pub(super) fn parsed_evidence(
    repo: &dyn jj_lib::repo::Repo,
    hex: &str,
) -> Result<CommitId, AdvanceComputeError> {
    let unknown = || AdvanceComputeError::UnknownEvidence {
        commit: hex.to_string(),
    };
    if hex.len() != repo.store().commit_id_length() * 2 {
        return Err(unknown());
    }
    CommitId::try_from_hex(hex).ok_or_else(unknown)
}

pub(super) async fn branch_commits(
    repo: &dyn jj_lib::repo::Repo,
    head: &CommitId,
    base: &CommitId,
    deadline: &Deadline,
    limit: Option<usize>,
) -> Result<Vec<Commit>, AdvanceComputeError> {
    let expression = ResolvedRevsetExpression::commit(head.clone())
        .ancestors()
        .minus(&ResolvedRevsetExpression::commit(base.clone()).ancestors());
    let revset = expression.evaluate(repo).map_err(compute_error)?;
    let mut stream = revset.stream();
    let mut commits = Vec::new();
    while let Some(id) = stream.next().await {
        deadline.check()?;
        if let Some(limit) = limit {
            if commits.len() >= limit {
                return Err(AdvanceComputeError::EvidenceLimit {
                    domain: EvidenceDomain::SourceHistory,
                    limit,
                });
            }
        }
        commits.push(
            repo.store()
                .get_commit(&id.map_err(compute_error)?)
                .map_err(compute_error)?,
        );
    }
    // WHY: revsets stream reverse topologically; every parent must be processed before its child.
    commits.reverse();
    Ok(commits)
}

#[derive(Default)]
pub(super) struct ReceiptScanBudget {
    pub(super) commits: usize,
    pub(super) edges: usize,
}

impl ReceiptScanBudget {
    pub(super) fn record(
        &mut self,
        predecessor_count: usize,
        deadline: &Deadline,
    ) -> Result<(), AdvanceComputeError> {
        deadline.check()?;
        if predecessor_count == 0 {
            return Ok(());
        }
        self.commits = self.commits.saturating_add(1);
        if self.commits > 65_536 {
            return Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::ReceiptScanCommits,
                limit: 65_536,
            });
        }
        self.edges = self.edges.saturating_add(predecessor_count);
        if self.edges > 1_048_576 {
            return Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::ReceiptScanEdges,
                limit: 1_048_576,
            });
        }
        Ok(())
    }
}

pub(super) fn rewrite_predecessors(
    old: &Commit,
    deadline: &Deadline,
) -> Result<Vec<CommitId>, AdvanceComputeError> {
    let mut seen = HashSet::new();
    let mut structural = Vec::new();
    let mut temporal = vec![old.id().clone()];
    seen.insert(old.id().clone());
    for id in &old.store_commit().predecessors {
        deadline.check()?;
        if !seen.insert(id.clone()) {
            continue;
        }
        if id.hex().len() != old.store().commit_id_length() * 2 {
            return Err(AdvanceComputeError::UnknownEvidence { commit: id.hex() });
        }
        let loaded = old.store().get_commit(id);
        deadline.check()?;
        let structural_or_unknown = match loaded {
            Ok(commit) => commit.change_id() != old.change_id(),
            Err(jj_lib::backend::BackendError::ObjectNotFound { .. }) => true,
            Err(error) => return Err(compute_error(error)),
        };
        if structural_or_unknown {
            structural.push(id.clone());
            if structural.len() > REWRITE_RECEIPT_LIMIT {
                return Err(AdvanceComputeError::EvidenceLimit {
                    domain: EvidenceDomain::RewriteReceipts,
                    limit: REWRITE_RECEIPT_LIMIT,
                });
            }
        } else if temporal.len() < TEMPORAL_PREDECESSOR_LIMIT {
            temporal.push(id.clone());
        }
    }
    structural.extend(temporal);
    Ok(structural)
}

pub(super) async fn rewrite_hidden(
    repo: &mut MutableRepo,
    old: &Commit,
    parents: Vec<CommitId>,
    deadline: &Deadline,
) -> Result<Commit, AdvanceComputeError> {
    if parents == old.parent_ids() {
        return Ok(old.clone());
    }
    let commit = CommitRewriter::new(repo, old.clone(), parents)
        .rebase()
        .await
        .map_err(compute_error)?
        .set_predecessors(rewrite_predecessors(old, deadline)?)
        .detach()
        .write_hidden()
        .await
        .map_err(compute_error)?;
    repo.add_head(&commit).await.map_err(compute_error)?;
    Ok(commit)
}

pub(super) async fn exact_source_drops(
    repo: &MutableRepo,
    source: &[Commit],
    head: &Commit,
    base: &Commit,
    proven_base_versions: &HashSet<CommitId>,
    dropped_ids: &HashSet<CommitId>,
    deadline: &Deadline,
) -> Result<Vec<String>, AdvanceComputeError> {
    let mut predecessors = HashSet::new();
    for commit in branch_commits(repo, head.id(), base.id(), deadline, None).await? {
        deadline.check()?;
        predecessors.extend(commit.store_commit().predecessors.iter().cloned());
    }
    let mut dropped = Vec::new();
    for old in source {
        deadline.check()?;
        if proven_base_versions.contains(old.id())
            || predecessors.contains(old.id())
            || repo
                .index()
                .checked_is_ancestor(old.id(), head.id())
                .map_err(compute_error)?
        {
            continue;
        }
        if !dropped_ids.contains(old.id()) {
            return Err(compute_error(format!(
                "source commit {} has neither a successor nor an actual drop",
                old.id().hex()
            )));
        }
        dropped.push(old.id().hex());
    }
    Ok(dropped)
}

pub(super) const REMOVED_CLAIM_INVARIANT: &str = "[ADVANCE-CLAIM-INVARIANT]";

pub(super) fn validate_removed_claims(
    repo: &dyn jj_lib::repo::Repo,
    head: &Commit,
    claims: &[String],
    deadline: &Deadline,
) -> Result<(), AdvanceComputeError> {
    for claim in claims {
        deadline.check()?;
        let id = indexed_evidence(repo, claim)?;
        if repo
            .index()
            .checked_is_ancestor(&id, head.id())
            .map_err(compute_error)?
        {
            return Err(AdvanceComputeError::Repository(format!(
                "{REMOVED_CLAIM_INVARIANT} retained source {claim} cannot be claimed as removed"
            )));
        }
    }
    Ok(())
}

pub(super) fn accepted_source_claims(
    mut actual: Vec<String>,
    proven: &HashSet<CommitId>,
    deadline: &Deadline,
) -> Result<Vec<String>, AdvanceComputeError> {
    for id in proven {
        deadline.check()?;
        actual.push(id.hex());
    }
    actual.sort();
    actual.dedup();
    if actual.len() > ACCEPTED_SOURCE_CLAIM_LIMIT {
        return Err(AdvanceComputeError::EvidenceLimit {
            domain: EvidenceDomain::AcceptedClaims,
            limit: ACCEPTED_SOURCE_CLAIM_LIMIT,
        });
    }
    Ok(actual)
}
