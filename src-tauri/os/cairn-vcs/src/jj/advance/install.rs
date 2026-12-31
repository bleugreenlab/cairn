use crate::ancestry::CheckedAncestry as _;
use std::path::Path;
use std::time::Instant;

use jj_lib::backend::CommitId;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::RefName;
use jj_lib::repo::Repo as _;

use super::block_on;
use super::budget::Deadline;
use super::compute::BranchAdvanceCandidate;
use super::evidence::indexed_evidence;
use super::snapshot::{normal_target, AdvanceCoordinate};

#[derive(Debug)]
pub struct InstalledBranchAdvance {
    pub coordinate: AdvanceCoordinate,
    pub head: String,
    pub tree: String,
    pub export: Result<(), String>,
    pub healing: crate::jj::AncestryHeal,
    pub dropped_commit_ids: Vec<String>,
    pub accepted_operation: Option<String>,
    pub recoveries: Vec<crate::jj::RecoveryCoordinates>,
}

pub struct LocallyInstalledBranchAdvance {
    pub coordinate: AdvanceCoordinate,
    pub head: String,
    pub tree: String,
    pub healing: crate::jj::AncestryHeal,
    pub dropped_commit_ids: Vec<String>,
    pub accepted_operation: Option<String>,
    candidate: BranchAdvanceCandidate,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdvanceInstallError {
    CoordinatesChanged,
    Expired,
    Repository(String),
}

impl std::fmt::Display for AdvanceInstallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CoordinatesChanged => {
                f.write_str("branch or base changed before detached advance installation")
            }
            Self::Expired => f.write_str(
                "detached branch advance installation timed out: operation budget exhausted",
            ),
            Self::Repository(error) => f.write_str(error),
        }
    }
}

impl std::error::Error for AdvanceInstallError {}

pub fn install_branch_advance_exported(
    jj: &crate::jj::JjEnv,
    candidate: BranchAdvanceCandidate,
) -> Result<InstalledBranchAdvance, AdvanceInstallError> {
    install_branch_advance_local(jj, candidate)
        .map(|local| export_installed_branch_advance(jj, local))
}

pub fn install_branch_advance_local(
    _jj: &crate::jj::JjEnv,
    candidate: BranchAdvanceCandidate,
) -> Result<LocallyInstalledBranchAdvance, AdvanceInstallError> {
    if candidate
        .expires_at
        .is_some_and(|end| end <= Instant::now())
    {
        return Err(AdvanceInstallError::Expired);
    }
    let tree = candidate.tree().map_err(AdvanceInstallError::Repository)?;
    let head = candidate.head();
    let accepted_operation = block_on(async {
        let snapshot = &candidate.snapshot;
        let repo = crate::load_repo_at_head(&snapshot.store)
            .await
            .map_err(|error| format!("reload detached advance store: {error}"))?;
        if !snapshot.matches_repo(&repo) {
            return Ok(None);
        }
        let mut transaction = repo.start_transaction();
        transaction
            .repo_mut()
            .add_head(&candidate.head)
            .await
            .map_err(|error| format!("index detached advance: {error}"))?;
        let base =
            CommitId::try_from_hex(&snapshot.coordinate.base).ok_or("invalid captured base")?;
        if !transaction
            .repo()
            .index()
            .checked_is_ancestor(&base, candidate.head.id())
            .map_err(|error| error.to_string())?
        {
            return Err("detached candidate does not include its captured base".to_string());
        }
        if head != snapshot.coordinate.head {
            transaction.repo_mut().set_local_bookmark_target(
                RefName::new(&snapshot.coordinate.branch),
                RefTarget::normal(candidate.head.id().clone()),
            );
            let old =
                CommitId::try_from_hex(&snapshot.coordinate.head).ok_or("invalid captured head")?;
            let old_commit = snapshot
                .repo
                .store()
                .get_commit(&old)
                .map_err(|error| error.to_string())?;
            if candidate.head.change_id() == old_commit.change_id() {
                let anchored = repo
                    .view()
                    .local_bookmarks_for_commit(&old)
                    .any(|(name, _)| name != RefName::new(&snapshot.coordinate.branch))
                    || repo
                        .view()
                        .local_tags()
                        .any(|(_, target)| target.added_ids().any(|id| id == &old))
                    || repo.view().wc_commit_ids().values().any(|id| id == &old);
                if !anchored {
                    transaction.repo_mut().remove_head(&old);
                }
            }
            crate::jj::reached_step("advance: before install commit");
            if candidate
                .expires_at
                .is_some_and(|end| Instant::now() >= end)
            {
                return Ok(Some(None));
            }
            let accepted = transaction
                .commit(format!(
                    "advance `{}` onto `{}`",
                    snapshot.coordinate.branch, snapshot.coordinate.base_branch
                ))
                .await
                .map_err(|error| format!("install detached advance: {error}"))?;
            return Ok(Some(Some(Some(accepted.op_id().hex()))));
        }
        if candidate
            .expires_at
            .is_some_and(|end| Instant::now() >= end)
        {
            return Ok(Some(None));
        }
        Ok(Some(Some(None)))
    })
    .map_err(AdvanceInstallError::Repository)?
    .ok_or(AdvanceInstallError::CoordinatesChanged)
    .and_then(|accepted| accepted.ok_or(AdvanceInstallError::Expired))?;
    Ok(LocallyInstalledBranchAdvance {
        coordinate: candidate.snapshot.coordinate.clone(),
        head,
        tree,
        healing: candidate.healing.clone(),
        dropped_commit_ids: candidate.dropped_commit_ids.clone(),
        accepted_operation,
        candidate,
    })
}

pub fn export_installed_branch_advance(
    jj: &crate::jj::JjEnv,
    local: LocallyInstalledBranchAdvance,
) -> InstalledBranchAdvance {
    let candidate = &local.candidate;
    let snapshot = &candidate.snapshot;
    crate::jj::reached_step("rebase: before export");
    let export_env = Deadline::at(candidate.expires_at).scope(jj).cleanup_env();
    let export = export_accepted_branch(
        &export_env,
        &snapshot.store,
        &snapshot.coordinate.branch,
        &local.head,
    );
    if !candidate.healing.dropped.is_empty() {
        log::info!(
            "accepted advance of `{}` dropped newly empty commits: {}",
            snapshot.coordinate.branch,
            candidate.healing.dropped.join(", ")
        );
    }
    let recoveries = export_env.take_recoveries();
    InstalledBranchAdvance {
        coordinate: local.coordinate,
        head: local.head,
        tree: local.tree,
        export,
        healing: local.healing,
        dropped_commit_ids: local.dropped_commit_ids,
        accepted_operation: local.accepted_operation,
        recoveries,
    }
}

pub fn export_accepted_branch(
    jj: &crate::jj::JjEnv,
    store: &Path,
    branch: &str,
    expected_head: &str,
) -> Result<(), String> {
    block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        let expected =
            indexed_evidence(repo.as_ref(), expected_head).map_err(|error| error.to_string())?;
        if normal_target(&repo, branch)? != expected {
            return Err("accepted advance head changed before export".to_string());
        }
        Ok(())
    })?;
    crate::jj::export::export_bookmark_advance(
        jj,
        store,
        true,
        branch,
        "export accepted branch advance",
    )
}
