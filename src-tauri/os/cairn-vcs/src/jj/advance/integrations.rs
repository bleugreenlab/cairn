use crate::ancestry::CheckedAncestry as _;

use futures::StreamExt as _;
use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::object_id::ObjectId as _;
use jj_lib::repo::{MutableRepo, Repo as _};

use super::budget::Deadline;
use super::error::{compute_error, AdvanceComputeError, UnverifiedIntegration};
use super::heal::write_with_tree;
use super::snapshot::{BranchAdvanceSnapshot, IntegrationClaim};

pub const RECORDED_MERGE_BASE_TRAILER: &str = "Merge base from recorded integration:";

pub(super) fn resolve_recorded_integrations(
    repo: &dyn jj_lib::repo::Repo,
    description: &str,
) -> Result<Vec<CommitId>, AdvanceComputeError> {
    let mut resolved = Vec::new();
    for written in crate::jj::recorded_integrations(description) {
        let Some(prefix) = jj_lib::object_id::HexPrefix::try_from_hex(written) else {
            continue;
        };
        match repo
            .index()
            .resolve_commit_id_prefix(&prefix)
            .map_err(compute_error)?
        {
            jj_lib::object_id::PrefixResolution::SingleMatch(id) => resolved.push(id),
            _ => log::warn!(
                "`{} {written}` names no single commit; ignored",
                crate::jj::INTEGRATES_TRAILER
            ),
        }
    }
    Ok(resolved)
}

pub(super) fn newest_recorded(
    repo: &dyn jj_lib::repo::Repo,
    ids: &[CommitId],
) -> Result<Option<CommitId>, AdvanceComputeError> {
    for candidate in ids {
        let mut contains_all = true;
        for other in ids {
            if !repo
                .index()
                .checked_is_ancestor(other, candidate)
                .map_err(compute_error)?
            {
                contains_all = false;
                break;
            }
        }
        if contains_all {
            return Ok(Some(candidate.clone()));
        }
    }
    if !ids.is_empty() {
        log::warn!(
            "recorded integrations {} are not on one line of history; using the graph's merge base",
            ids.iter().map(|id| id.hex()).collect::<Vec<_>>().join(", ")
        );
    }
    Ok(None)
}

pub(super) struct VerifiedIntegration {
    pub(super) claim: CommitId,
    pub(super) base: CommitId,
    pub(super) previous: Option<CommitId>,
}

fn previous_integration(
    repo: &dyn jj_lib::repo::Repo,
    verified: &[VerifiedIntegration],
    claim: &Commit,
    base: &CommitId,
    deadline: &Deadline,
) -> Result<Option<CommitId>, AdvanceComputeError> {
    let [parent] = claim.parent_ids() else {
        return Ok(None);
    };
    let index = repo.index();
    let mut candidates = Vec::new();
    for record in verified {
        deadline.check()?;
        if index
            .checked_is_ancestor(&record.claim, parent)
            .map_err(compute_error)?
            && index
                .checked_is_ancestor(&record.base, base)
                .map_err(compute_error)?
            && !index
                .checked_is_ancestor(&record.base, parent)
                .map_err(compute_error)?
        {
            candidates.push(record.base.clone());
        }
    }
    newest_recorded(repo, &candidates)
}

pub(super) async fn verified_integrations(
    repo: &dyn jj_lib::repo::Repo,
    commits: &[Commit],
    head: &CommitId,
    destination: &CommitId,
    snapshot: &BranchAdvanceSnapshot,
    deadline: &Deadline,
) -> Result<Vec<VerifiedIntegration>, AdvanceComputeError> {
    let (verified, refusal) = scan_integrations(repo, commits, head, destination, deadline).await?;
    let mut wanted = snapshot
        .withdrawal
        .as_ref()
        .map_or_else(Vec::new, |withdrawal| withdrawal.claims.clone());
    wanted.sort();
    if !refusal.claims.is_empty() && wanted != refusal.claims {
        return Err(AdvanceComputeError::UnverifiedIntegration(Box::new(
            refusal,
        )));
    }
    Ok(verified)
}

pub(super) async fn scan_integrations(
    repo: &dyn jj_lib::repo::Repo,
    commits: &[Commit],
    head: &CommitId,
    destination: &CommitId,
    deadline: &Deadline,
) -> Result<(Vec<VerifiedIntegration>, UnverifiedIntegration), AdvanceComputeError> {
    let mut verified = Vec::new();
    let mut refusal = UnverifiedIntegration {
        claims: Vec::new(),
        paths: Vec::new(),
        reasons: Vec::new(),
    };
    for claim in commits {
        for base in resolve_recorded_integrations(repo, claim.description())? {
            deadline.check()?;
            let index = repo.index();
            if !index
                .checked_is_ancestor(&base, destination)
                .map_err(compute_error)?
                || index
                    .checked_is_ancestor(&base, head)
                    .map_err(compute_error)?
            {
                continue;
            }
            let integrated = repo.store().get_commit(&base).map_err(compute_error)?;
            let previous = previous_integration(repo, &verified, claim, &base, deadline)?;
            match verify_recorded_integration(repo, claim, &integrated, previous.as_ref(), deadline)
                .await
            {
                Ok(previous) => verified.push(VerifiedIntegration {
                    claim: claim.id().clone(),
                    base,
                    previous,
                }),
                Err(AdvanceComputeError::UnverifiedIntegration(finding)) => {
                    refusal.claims.extend(finding.claims);
                    refusal.paths.extend(finding.paths);
                    refusal.reasons.extend(finding.reasons);
                }
                Err(error) => return Err(error),
            }
        }
    }
    refusal.claims.sort();
    refusal.claims.dedup();
    refusal.paths.sort();
    refusal.paths.dedup();
    refusal.reasons.sort();
    refusal.reasons.dedup();
    Ok((verified, refusal))
}

async fn verify_recorded_integration(
    repo: &dyn jj_lib::repo::Repo,
    claim: &Commit,
    base: &Commit,
    previous: Option<&CommitId>,
    deadline: &Deadline,
) -> Result<Option<CommitId>, AdvanceComputeError> {
    let refuse = |paths, reasons| {
        AdvanceComputeError::UnverifiedIntegration(Box::new(UnverifiedIntegration {
            claims: vec![IntegrationClaim {
                claim: claim.id().hex(),
                base: base.id().hex(),
            }],
            paths,
            reasons,
        }))
    };
    let [parent_id] = claim.parent_ids() else {
        return Err(refuse(
            Vec::new(),
            vec!["No single claiming parent".to_string()],
        ));
    };
    let forks = repo
        .index()
        .checked_common_ancestors(
            std::slice::from_ref(parent_id),
            std::slice::from_ref(base.id()),
        )
        .map_err(compute_error)?;
    let [fork_id] = forks.as_slice() else {
        return Err(refuse(
            Vec::new(),
            vec!["No single common ancestor".to_string()],
        ));
    };
    let previous = match previous {
        Some(previous)
            if repo
                .index()
                .checked_is_ancestor(fork_id, previous)
                .map_err(compute_error)? =>
        {
            Some(previous)
        }
        _ => None,
    };
    let fork = repo
        .store()
        .get_commit(previous.unwrap_or(fork_id))
        .map_err(compute_error)?
        .tree();
    let parent = repo
        .store()
        .get_commit(parent_id)
        .map_err(compute_error)?
        .tree();
    let base_tree = base.tree();
    let claim_tree = claim.tree();
    let mut changes = fork.diff_stream(&base_tree, &EverythingMatcher);
    let mut suspect = Vec::new();
    while let Some(entry) = changes.next().await {
        deadline.check()?;
        let values = entry.values.map_err(compute_error)?;
        let claimed = claim_tree
            .path_value(&entry.path)
            .await
            .map_err(compute_error)?;
        if claimed == values.after {
            continue;
        }
        let previous = parent
            .path_value(&entry.path)
            .await
            .map_err(compute_error)?;
        if !claimed.is_resolved()
            || previous == values.before
            || claimed == values.before
            || claimed == previous
        {
            suspect.push(entry.path.as_internal_file_string().to_string());
        }
    }
    if suspect.is_empty() {
        Ok(previous.cloned())
    } else {
        Err(refuse(suspect, Vec::new()))
    }
}

pub(super) async fn rewrite_recorded_integration(
    repo: &mut MutableRepo,
    old: &Commit,
    integrated: &Commit,
    previous: Option<&CommitId>,
    parents: Vec<CommitId>,
    deadline: &Deadline,
) -> Result<Commit, AdvanceComputeError> {
    let old_parent = repo
        .store()
        .get_commit(&old.parent_ids()[0])
        .map_err(compute_error)?;
    let stood_for = if let Some(previous) = previous {
        let previous = repo.store().get_commit(previous).map_err(compute_error)?;
        MergedTree::merge(Merge::from_vec(vec![
            (old_parent.tree(), "claim parent".to_string()),
            (previous.tree(), "previous verified integration".to_string()),
            (integrated.tree(), "recorded integration".to_string()),
        ]))
        .await
        .map_err(compute_error)?
    } else {
        jj_lib::rewrite::merge_commit_trees(&*repo, &[old_parent, integrated.clone()])
            .await
            .map_err(compute_error)?
    };
    let new_parents = parents
        .iter()
        .map(|id| repo.store().get_commit(id))
        .collect::<Result<Vec<_>, _>>()
        .map_err(compute_error)?;
    let destination = jj_lib::rewrite::merge_commit_trees(&*repo, &new_parents)
        .await
        .map_err(compute_error)?;
    deadline.check()?;
    let tree = MergedTree::merge(Merge::from_vec(vec![
        (destination, "replay destination".to_string()),
        (
            stood_for,
            format!("parent with recorded integration {}", integrated.id().hex()),
        ),
        (old.tree(), "content merge".to_string()),
    ]))
    .await
    .map_err(compute_error)?;
    write_with_tree(repo, old, parents, tree, deadline).await
}
