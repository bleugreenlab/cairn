use crate::ancestry::CheckedAncestry as _;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use jj_lib::backend::CommitId;
use jj_lib::commit::Commit;
use jj_lib::object_id::ObjectId as _;
use jj_lib::ref_name::RefName;
use jj_lib::repo::{ReadonlyRepo, Repo as _};

use super::block_on;
use super::budget::{ComputeBudget, Deadline, ReplayCostObservation, ReplayCostProbe};
use super::content::RegenerablePaths;
use super::error::{compute_error, AdvanceComputeError, UnverifiedIntegration};
use super::evidence::{branch_commits, indexed_evidence, parsed_evidence};
use super::integrations::scan_integrations;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledOperations {
    pub before: Vec<String>,
    pub after: String,
}

pub fn settle_operation_heads(
    jj: &crate::jj::JjEnv,
    store: &Path,
) -> Result<SettledOperations, String> {
    jj.check_operation_budget("settle operation heads")?;
    let workspace = crate::load_workspace(store)?;
    let loader = workspace.repo_loader();
    block_on(async {
        let mut before: Vec<_> = loader
            .op_heads_store()
            .get_op_heads()
            .await
            .map_err(|error| format!("read operation heads: {error}"))?
            .into_iter()
            .map(|id| id.hex())
            .collect();
        before.sort();
        if before.is_empty() {
            return Err("cannot repair a store with no operation heads".to_string());
        }
        if before.len() == 1 {
            return Ok(SettledOperations {
                after: before[0].clone(),
                before,
            });
        }
        let repo = loader
            .load_at_head()
            .await
            .map_err(|error| format!("settle operation heads: {error}"))?;
        Ok(SettledOperations {
            before,
            after: repo.op_id().hex(),
        })
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvanceCoordinate {
    pub branch: String,
    pub head: String,
    pub base_branch: String,
    pub base: String,
    pub operation: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BaseRef {
    Bookmark,
    Symbol,
    Exact,
}

pub struct BranchAdvanceSnapshot {
    pub(super) store: PathBuf,
    pub(super) repo: Arc<ReadonlyRepo>,
    pub(super) coordinate: AdvanceCoordinate,
    base_ref: BaseRef,
    pub(super) dependent_bookmarks: Option<HashSet<String>>,
    pub(super) replay_floor: Option<CommitId>,
    pub(super) cost: Option<ReplayCostProbe>,
    pub(super) regenerable: Option<RegenerablePaths>,
    pub(super) withdrawal: Option<Box<IntegrationWithdrawal>>,
    _lease: crate::jj::object_lease::ObjectLease,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntegrationWithdrawal {
    pub claims: Vec<IntegrationClaim>,
    pub expected_head: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IntegrationClaim {
    pub claim: String,
    pub base: String,
}

impl BranchAdvanceSnapshot {
    pub fn with_integration_withdrawal(mut self, withdrawal: IntegrationWithdrawal) -> Self {
        self.withdrawal = Some(Box::new(withdrawal));
        self
    }

    pub(super) async fn verify_withdrawal(
        &self,
        deadline: &Deadline,
    ) -> Result<Option<UnverifiedIntegration>, AdvanceComputeError> {
        let Some(withdrawal) = &self.withdrawal else {
            return Ok(None);
        };
        deadline.check()?;
        if withdrawal.expected_head != self.coordinate.head {
            return Err(AdvanceComputeError::CoordinatesChanged);
        }
        let repo = self.repo.as_ref();
        let head = indexed_evidence(repo, &self.coordinate.head)?;
        let base = indexed_evidence(repo, &self.coordinate.base)?;
        let commits = branch_commits(repo, &head, &base, deadline, None).await?;
        let (_, refusal) = scan_integrations(repo, &commits, &head, &base, deadline).await?;
        if refusal.claims.is_empty()
            || !withdrawal
                .claims
                .iter()
                .all(|claim| refusal.claims.contains(claim))
        {
            return Err(compute_error(
                "the withdrawal includes a claim that is not unverified on this branch head",
            ));
        }
        Ok(Some(refusal))
    }

    pub(super) fn withdraws(&self, claim: &Commit, base: &CommitId) -> bool {
        self.withdrawal.as_ref().is_some_and(|withdrawal| {
            withdrawal
                .claims
                .iter()
                .any(|pair| pair.claim == claim.id().hex() && pair.base == base.hex())
        })
    }

    pub fn with_replay_floor(mut self, floor: &str) -> Result<Self, AdvanceComputeError> {
        self.replay_floor = Some(parsed_evidence(self.repo.as_ref(), floor)?);
        Ok(self)
    }

    pub fn with_regenerable_paths(mut self, paths: RegenerablePaths) -> Self {
        self.regenerable = Some(paths);
        self
    }

    pub fn with_cost_probe(mut self, probe: ReplayCostProbe) -> Self {
        self.cost = Some(probe);
        self
    }

    pub(super) fn note(&self, update: impl FnOnce(&mut ReplayCostObservation)) {
        if let Some(cost) = &self.cost {
            cost.record(update);
        }
    }

    pub fn with_dependent_bookmarks(mut self, names: Vec<String>) -> Self {
        self.dependent_bookmarks = Some(names.into_iter().collect());
        self
    }

    pub fn coordinate(&self) -> &AdvanceCoordinate {
        &self.coordinate
    }

    pub fn already_prepared(
        &self,
        budget: impl Into<ComputeBudget>,
    ) -> Result<Option<String>, AdvanceComputeError> {
        let deadline = Deadline::for_store(Deadline::new(budget, None).expires_at, &self.store);
        deadline.check()?;
        futures::executor::block_on(self.already_prepared_within(&deadline))
    }

    async fn already_prepared_within(
        &self,
        deadline: &Deadline,
    ) -> Result<Option<String>, AdvanceComputeError> {
        deadline.check()?;
        let head = CommitId::try_from_hex(&self.coordinate.head)
            .ok_or_else(|| compute_error("invalid captured head"))?;
        let base = CommitId::try_from_hex(&self.coordinate.base)
            .ok_or_else(|| compute_error("invalid captured base"))?;
        let ancestor = self
            .repo
            .index()
            .checked_is_ancestor(&base, &head)
            .map_err(compute_error)?;
        deadline.check()?;
        if !ancestor {
            return Ok(None);
        }
        let tip = self.repo.store().get_commit(&head).map_err(compute_error)?;
        let base_commit = self.repo.store().get_commit(&base).map_err(compute_error)?;
        deadline.check()?;
        if tip.has_conflict() || base_commit.has_conflict() {
            return Ok(None);
        }
        let roots = tip.tree().trees().await.map_err(compute_error)?;
        deadline.check()?;
        let Some(root) = roots.as_resolved() else {
            return Ok(None);
        };
        let mut names = Vec::new();
        for entry in root.entries_non_recursive() {
            deadline.check()?;
            names.push(entry.name().as_internal_str());
        }
        let scaffolded = !cairn_common::conflict_scaffolding::conflict_scaffolding_in_root_listing(
            &names.join("\n"),
        )
        .is_empty();
        deadline.check()?;
        if scaffolded {
            return Ok(None);
        }
        let commits = branch_commits(self.repo.as_ref(), &head, &base, deadline, None).await?;
        for commit in &commits {
            deadline.check()?;
            if commit.has_conflict() {
                return Ok(None);
            }
        }
        deadline.check()?;
        Ok(tip.tree_ids().as_resolved().map(|id| id.hex()))
    }

    pub fn reachable_from_head(
        &self,
        commits: &[String],
        budget: impl Into<ComputeBudget>,
    ) -> Result<Vec<String>, AdvanceComputeError> {
        let deadline = Deadline::for_store(Deadline::new(budget, None).expires_at, &self.store);
        deadline.check()?;
        let head = CommitId::try_from_hex(&self.coordinate.head)
            .ok_or_else(|| compute_error("invalid captured head"))?;
        let mut reachable = Vec::new();
        for commit in commits {
            deadline.check()?;
            let id = parsed_evidence(self.repo.as_ref(), commit)?;
            if !self.repo.index().has_id(&id).map_err(compute_error)? {
                continue;
            }
            if self
                .repo
                .index()
                .checked_is_ancestor(&id, &head)
                .map_err(compute_error)?
            {
                reachable.push(commit.clone());
            }
            deadline.check()?;
        }
        deadline.check()?;
        Ok(reachable)
    }

    pub fn coordinates_match(&self) -> Result<bool, String> {
        block_on(async {
            let current = crate::load_repo_at_head(&self.store)
                .await
                .map_err(|error| error.to_string())?;
            Ok(self.matches_repo(&current))
        })
    }

    pub(super) fn matches_repo(&self, current: &ReadonlyRepo) -> bool {
        let expected = &self.coordinate;
        normal_target(current, &expected.branch).is_ok_and(|id| id.hex() == expected.head)
            && match self.base_ref {
                BaseRef::Bookmark => base_target(current, &self.store, &expected.base_branch)
                    .is_ok_and(|id| id.hex() == expected.base),
                BaseRef::Symbol => crate::resolve_symbol_at(current, &expected.base_branch)
                    .is_ok_and(|id| id.hex() == expected.base),
                BaseRef::Exact => true,
            }
    }

    pub fn operation(&self) -> String {
        self.repo.op_id().hex()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdvanceCaptureError {
    UnsettledOperations {
        heads: usize,
    },
    UnresolvedCoordinate {
        name: String,
    },
    DestinationOffBase {
        destination: String,
        base_branch: String,
    },
    Repository(String),
}

impl std::fmt::Display for AdvanceCaptureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Repository(reason) => f.write_str(reason),
            Self::UnsettledOperations { heads } => write!(f, "the store has {heads} operation heads; literal inspection requires one settled operation"),
            Self::UnresolvedCoordinate { name } => write!(f, "advance coordinate `{name}` is missing or conflicted"),
            Self::DestinationOffBase { destination, base_branch } => write!(f, "`{destination}` is no longer in `{base_branch}`'s history"),
        }
    }
}

impl std::error::Error for AdvanceCaptureError {}

pub fn capture_branch_advance(
    store: &Path,
    branch: &str,
    base_branch: &str,
) -> Result<BranchAdvanceSnapshot, AdvanceCaptureError> {
    if branch.is_empty() || base_branch.is_empty() || branch == base_branch {
        return Err(AdvanceCaptureError::UnresolvedCoordinate {
            name: if branch.is_empty() {
                branch.into()
            } else {
                base_branch.into()
            },
        });
    }
    capture_replay_typed(store, branch, base_branch, true)
}

pub fn capture_branch_onto(
    store: &Path,
    branch: &str,
    base_branch: &str,
    destination: &str,
) -> Result<BranchAdvanceSnapshot, AdvanceCaptureError> {
    let unresolved = |name: &str| AdvanceCaptureError::UnresolvedCoordinate { name: name.into() };
    let Some(destination_id) = CommitId::try_from_hex(destination) else {
        return Err(unresolved(destination));
    };
    if branch.is_empty() || base_branch.is_empty() || branch == base_branch {
        return Err(unresolved(if branch.is_empty() {
            branch
        } else {
            base_branch
        }));
    }
    let mut snapshot = capture_replay_typed(store, branch, destination, false)?;
    if destination != snapshot.coordinate.base {
        return Err(unresolved(destination));
    }
    let live =
        base_target(&snapshot.repo, store, base_branch).map_err(|_| unresolved(base_branch))?;
    let on_base = snapshot
        .repo
        .index()
        .checked_is_ancestor(&destination_id, &live)
        .map_err(|error| AdvanceCaptureError::Repository(error.to_string()))?;
    if !on_base {
        return Err(AdvanceCaptureError::DestinationOffBase {
            destination: destination.to_string(),
            base_branch: base_branch.to_string(),
        });
    }
    snapshot.coordinate.base_branch = base_branch.to_string();
    snapshot.base_ref = BaseRef::Exact;
    Ok(snapshot)
}

pub(in crate::jj) fn capture_replay(
    store: &Path,
    branch: &str,
    base_branch: &str,
    local_base: bool,
) -> Result<BranchAdvanceSnapshot, String> {
    capture_replay_typed(store, branch, base_branch, local_base).map_err(|error| error.to_string())
}

fn capture_replay_typed(
    store: &Path,
    branch: &str,
    base_branch: &str,
    local_base: bool,
) -> Result<BranchAdvanceSnapshot, AdvanceCaptureError> {
    let git_dir = crate::jj::store_git_dir(store).ok_or_else(|| {
        AdvanceCaptureError::Repository(format!(
            "resolve backing Git directory for {}",
            store.display()
        ))
    })?;
    let lease = crate::jj::object_lease::ObjectLease::acquire(&git_dir)
        .map_err(AdvanceCaptureError::Repository)?;
    let repo =
        futures::executor::block_on(crate::repo_cache::settled_repo(store)).map_err(|error| {
            match error {
                crate::CoordinateResolutionError::Unsettled { heads } => {
                    AdvanceCaptureError::UnsettledOperations { heads: heads.len() }
                }
                error => AdvanceCaptureError::Repository(error.to_string()),
            }
        })?;
    let unresolved = |name: &str| AdvanceCaptureError::UnresolvedCoordinate { name: name.into() };
    let coordinate = AdvanceCoordinate {
        branch: branch.to_string(),
        head: normal_target(&repo, branch)
            .map_err(|_| unresolved(branch))?
            .hex(),
        base_branch: base_branch.to_string(),
        base: if local_base {
            base_target(&repo, store, base_branch).map_err(|_| unresolved(base_branch))?
        } else {
            crate::resolve_symbol_at(&repo, base_branch).map_err(|_| unresolved(base_branch))?
        }
        .hex(),
        operation: repo.op_id().hex(),
    };
    Ok(BranchAdvanceSnapshot {
        store: store.to_path_buf(),
        repo,
        coordinate,
        base_ref: if local_base {
            BaseRef::Bookmark
        } else {
            BaseRef::Symbol
        },
        dependent_bookmarks: None,
        replay_floor: None,
        cost: None,
        regenerable: None,
        withdrawal: None,
        _lease: lease,
    })
}

pub(super) fn normal_target(repo: &ReadonlyRepo, branch: &str) -> Result<CommitId, String> {
    repo.view()
        .get_local_bookmark(RefName::new(branch))
        .as_normal()
        .cloned()
        .ok_or_else(|| format!("advance bookmark `{branch}` is missing or conflicted"))
}

fn base_target(repo: &ReadonlyRepo, store: &Path, base_branch: &str) -> Result<CommitId, String> {
    let Some(upstream) = cairn_common::upstream_base::UpstreamBase::parse(base_branch) else {
        let revision = crate::jj::store_base_revision(store, base_branch);
        if revision.as_ref() != base_branch {
            return crate::resolve_symbol_at(repo, &revision).map_err(|error| error.to_string());
        }
        return normal_target(repo, base_branch);
    };
    repo.view()
        .get_remote_bookmark(RefName::new(upstream.branch()).to_remote_symbol(
            jj_lib::ref_name::RemoteName::new(cairn_common::upstream_base::UPSTREAM_REMOTE),
        ))
        .target
        .as_normal()
        .cloned()
        .ok_or_else(|| format!("upstream base `{base_branch}` is missing or conflicted"))
}
