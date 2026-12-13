//! Captured coordinates and object lifetime for detached branch advancement.
//!
//! Captures never reconcile operation heads or change bookmarks. The snapshot
//! owns a reclamation lease until computation and installation have finished.
use crate::ancestry::CheckedAncestry as _;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt as _;
use jj_lib::backend::{CommitId, CopyId, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::matchers::EverythingMatcher;
use jj_lib::merge::Merge;
use jj_lib::merged_tree::MergedTree;
use jj_lib::merged_tree_builder::MergedTreeBuilder;
use jj_lib::object_id::ObjectId as _;
use jj_lib::op_store::RefTarget;
use jj_lib::ref_name::RefName;
use jj_lib::repo::{MutableRepo, ReadonlyRepo, Repo as _};
use jj_lib::repo_path::RepoPathBuf;
use jj_lib::revset::ResolvedRevsetExpression;
use jj_lib::rewrite::CommitRewriter;

#[cfg(test)]
thread_local! {
    static REMOTE_PROOF_ANCESTOR_LIMIT: std::cell::Cell<usize> = const { std::cell::Cell::new(4095) };
}

/// The result of explicit, writer-locked operation-head repair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledOperations {
    pub before: Vec<String>,
    pub after: String,
}

/// Explicitly reconcile operation heads under the caller's canonical store
/// writer lock. Unlike literal loading, this function may publish a merged view.
/// A singleton is returned without loading, rewriting or publishing anything.
pub fn settle_operation_heads(
    jj: &super::JjEnv,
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

/// Both bookmark coordinates captured from one exact operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdvanceCoordinate {
    pub branch: String,
    pub head: String,
    pub base_branch: String,
    pub base: String,
    pub operation: String,
}

/// How a snapshot's base was named, and so how installation re-checks it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BaseRef {
    /// The base branch's local bookmark target.
    Bookmark,
    /// Any revision symbol the store resolves.
    Symbol,
    /// One exact commit on the base branch's history. `base_branch` keeps the
    /// relationship's name; a commit never moves, so only the branch is
    /// compared again.
    Exact,
}

/// An immutable repository snapshot, kept alive independently of bookmark
/// movement. Core must separately validate its declared integration relationship
/// under the canonical store lock before installing any computation from it.
pub struct BranchAdvanceSnapshot {
    store: PathBuf,
    repo: Arc<ReadonlyRepo>,
    coordinate: AdvanceCoordinate,
    base_ref: BaseRef,
    dependent_bookmarks: Option<HashSet<String>>,
    cost: Option<ReplayCostProbe>,
    regenerable: Option<RegenerablePaths>,
    _lease: super::object_lease::ObjectLease,
}

impl BranchAdvanceSnapshot {
    /// Let computation from this snapshot settle a conflict whose every path
    /// `paths` covers by taking the branch's side of each (see
    /// [`RegenerablePaths`]). Without it every conflict refuses.
    pub fn with_regenerable_paths(mut self, paths: RegenerablePaths) -> Self {
        self.regenerable = Some(paths);
        self
    }

    /// Report what computation from this snapshot costs into `probe`, phase by
    /// phase as it runs, so a computation that runs out of budget still leaves
    /// how far it got.
    pub fn with_cost_probe(mut self, probe: ReplayCostProbe) -> Self {
        self.cost = Some(probe);
        self
    }

    fn note(&self, update: impl FnOnce(&mut ReplayCostObservation)) {
        if let Some(cost) = &self.cost {
            cost.record(update);
        }
    }

    /// Supply the complete transitive declared-dependent closure captured under
    /// the same store guard. These names are not independent ownership anchors.
    /// They still protect older versions during literal divergence inspection.
    ///
    /// This is source-operation evidence, not another install CAS: a dependent
    /// created or retargeted later keeps its old content and its next preparation
    /// uses predecessor proof to catch up. No dependent is advanced here.
    pub fn with_dependent_bookmarks(mut self, names: Vec<String>) -> Self {
        self.dependent_bookmarks = Some(names.into_iter().collect());
        self
    }

    pub fn coordinate(&self) -> &AdvanceCoordinate {
        &self.coordinate
    }

    /// Return H's exact tree when the captured base is already an ancestor and
    /// neither H nor its branch-owned history needs conflict healing. This is a
    /// pure index/object query: no CLI, name repair or view writes. `budget`
    /// starts at entry and is checked around every index, object, tree and
    /// range step; expiry is [`AdvanceComputeError::TimedOut`], never `None`.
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
        // Every answer, `None` included, is given only inside the budget: a
        // probe that overran is a timeout, never "needs a replay".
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

    /// Return exact input commits reachable from the captured head, without
    /// loading objects or mutating the view. The caller supplies the remaining
    /// absolute-operation budget; expiry is never a partial subset. Well-formed
    /// unindexed IDs are excluded: every ancestor of indexed H is indexed.
    /// Malformed IDs refuse the whole query. Consumers must treat exclusion as
    /// withholding evidence, never as permission to discard or overwrite work.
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

    /// Compare BOTH bookmarks in a freshly loaded, settled repository.
    ///
    /// This is a preflight, not an installer or a replacement for the caller's
    /// canonical writer lock. Installation must perform this comparison in its
    /// own transaction immediately before publication.
    pub fn coordinates_match(&self) -> Result<bool, String> {
        block_on(async {
            let current = crate::load_repo_at_head(&self.store)
                .await
                .map_err(|error| error.to_string())?;
            Ok(self.matches_repo(&current))
        })
    }

    fn matches_repo(&self, current: &ReadonlyRepo) -> bool {
        let expected = &self.coordinate;
        normal_target(current, &expected.branch).is_ok_and(|id| id.hex() == expected.head)
            && match self.base_ref {
                BaseRef::Bookmark => base_target(current, &expected.base_branch)
                    .is_ok_and(|id| id.hex() == expected.base),
                BaseRef::Symbol => crate::resolve_symbol_at(current, &expected.base_branch)
                    .is_ok_and(|id| id.hex() == expected.base),
                BaseRef::Exact => true,
            }
    }

    /// The captured operation, never re-resolved through its former head name.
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
    /// An exact destination that is not in the base branch's history.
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

/// Capture a branch and its integration target from a single operation.
///
/// Runs synchronously on the caller's blocking worker. The caller captures its
/// declared base relationship under the canonical store lock; VCS knows only
/// bookmarks, not the host's relationship database. Garbage collection refuses
/// while a snapshot is alive, including after either bookmark moves.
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

/// Capture a branch against `destination`, one exact commit of `base_branch`'s
/// history, instead of the base's live target: an open conflict session's
/// recorded base, which stays the branch's next catch-up step until it lands.
///
/// The coordinate keeps `base_branch` as its base name, so every outcome is
/// keyed by the relationship (`main` at `destination`), never by a commit
/// standing in for a branch name. Only the source bookmark is mutable here:
/// later movement of the live base does not retarget the capture. The
/// destination must be a full commit id (symbols and abbreviations are
/// refused even when they resolve) and an ancestor of, or equal to, the base's
/// local target.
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
    let live = base_target(&snapshot.repo, base_branch).map_err(|_| unresolved(base_branch))?;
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

pub(super) fn capture_replay(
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
    let git_dir = super::store_git_dir(store).ok_or_else(|| {
        AdvanceCaptureError::Repository(format!(
            "resolve backing Git directory for {}",
            store.display()
        ))
    })?;
    let lease = super::object_lease::ObjectLease::acquire(&git_dir)
        .map_err(AdvanceCaptureError::Repository)?;
    let workspace = crate::load_workspace(store).map_err(AdvanceCaptureError::Repository)?;
    let loader = workspace.repo_loader();
    let repo = futures::executor::block_on(async {
        let heads = loader
            .op_heads_store()
            .get_op_heads()
            .await
            .map_err(|error| AdvanceCaptureError::Repository(error.to_string()))?;
        let [head] = heads.as_slice() else {
            return Err(AdvanceCaptureError::UnsettledOperations { heads: heads.len() });
        };
        let operation = loader
            .load_operation(head)
            .await
            .map_err(|error| AdvanceCaptureError::Repository(error.to_string()))?;
        loader
            .load_at(&operation)
            .await
            .map_err(|error| AdvanceCaptureError::Repository(error.to_string()))
    })?;
    let unresolved = |name: &str| AdvanceCaptureError::UnresolvedCoordinate { name: name.into() };
    let coordinate = AdvanceCoordinate {
        branch: branch.to_string(),
        head: normal_target(&repo, branch)
            .map_err(|_| unresolved(branch))?
            .hex(),
        base_branch: base_branch.to_string(),
        base: if local_base {
            base_target(&repo, base_branch).map_err(|_| unresolved(base_branch))?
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
        cost: None,
        regenerable: None,
        _lease: lease,
    })
}

/// A validated detached advancement. Construction is private to the VCS engines:
/// callers cannot turn an arbitrary commit into permission to advance a branch.
pub struct BranchAdvanceCandidate {
    snapshot: BranchAdvanceSnapshot,
    head: Commit,
    healing: super::AncestryHeal,
    dropped_commit_ids: Vec<String>,
    stale_regenerable: Vec<StaleRegenerable>,
    expires_at: Option<Instant>,
}

impl BranchAdvanceCandidate {
    pub fn coordinate(&self) -> &AdvanceCoordinate {
        self.snapshot.coordinate()
    }

    /// The regenerable paths this candidate carries with the branch's bytes
    /// in place of a conflict, each stale until it is regenerated. Empty for
    /// a candidate that settled no conflict that way.
    pub fn stale_regenerable(&self) -> &[StaleRegenerable] {
        &self.stale_regenerable
    }

    pub fn head(&self) -> String {
        self.head.id().hex()
    }

    /// Exact accepted removed-from-this-branch claims: actual drops and source
    /// identities superseded by proven base predecessors. The historical field
    /// name does not imply all their content was discarded.
    /// Available before install for a pending witness; publication authority only
    /// begins when this complete candidate is durably accepted.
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

/// Independently bounded evidence collections; exhaustion never permits partial proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvidenceDomain {
    SourceHistory,
    SquashReceipts,
    RewriteReceipts,
    AcceptedClaims,
    ReceiptScanCommits,
    ReceiptScanEdges,
}

impl std::fmt::Display for EvidenceDomain {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::SourceHistory => "source history",
            Self::SquashReceipts => "squash receipts",
            Self::RewriteReceipts => "rewrite structural/unknown receipts",
            Self::AcceptedClaims => "accepted source claims",
            Self::ReceiptScanCommits => "receipt scan predecessor-bearing commits",
            Self::ReceiptScanEdges => "receipt scan edges",
        })
    }
}

/// A refusal from detached computation. Conflict diagnostics refer only to the
/// captured immutable coordinates; the caller must revalidate before retaining
/// them or opening a conflict session.
#[derive(Debug, Clone)]
pub enum AdvanceComputeError {
    Conflict(Box<super::ConflictDiagnostic>),
    BaseConflicted {
        base: String,
    },
    TimedOut,
    CoordinatesChanged,
    AmbiguousOwnership {
        commit: String,
    },
    UnknownEvidence {
        commit: String,
    },
    UnaccountedRemoteCommits {
        commits: Vec<String>,
    },
    EvidenceLimit {
        domain: EvidenceDomain,
        limit: usize,
    },
    /// The rebase landed with a clean tip, and the ancestry heal's guard
    /// refused to clear the branch history's conflict flags. The diagnostic's
    /// condition is [`super::ConflictCondition::HealRefused`] and its
    /// `heal_refusal` names the guard. Boxed for the refusal's size.
    HealRefused(Box<super::ConflictDiagnostic>),
    Repository(String),
}

impl std::fmt::Display for AdvanceComputeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Conflict(diagnostic) => write!(
                f,
                "advance conflicts with base: {}",
                diagnostic.conflicting_paths().join(", ")
            ),
            Self::BaseConflicted { base } => {
                write!(f, "advance base `{base}` carries recorded conflicts")
            }
            Self::TimedOut => {
                f.write_str("detached branch advance timed out: operation budget exhausted")
            }
            Self::CoordinatesChanged => f.write_str("detached replay inputs changed"),
            Self::AmbiguousOwnership { commit } => write!(
                f,
                "merge `{commit}` requires complete declared-dependent ownership context"
            ),
            Self::EvidenceLimit { domain, limit } => write!(
                f,
                "{domain} exceeds the {limit}-entry bound; create a new branch from the current base while preserving its own changes"
            ),
            Self::UnaccountedRemoteCommits { commits } => {
                write!(f, "origin has unaccounted commits: {}", commits.join(", "))
            }
            Self::UnknownEvidence { commit } => write!(
                f,
                "advance evidence `{commit}` is not a full indexed commit"
            ),
            Self::HealRefused(diagnostic) => match &diagnostic.heal_refusal {
                Some(refusal) => refusal.fmt(f),
                None => write!(f, "{} refused", super::ANCESTRY_HEAL_GUARD),
            },
            Self::Repository(error) => f.write_str(error),
        }
    }
}

impl std::error::Error for AdvanceComputeError {}

fn compute_error(error: impl std::fmt::Display) -> AdvanceComputeError {
    let error = error.to_string();
    if super::is_jj_timeout_error(&error) {
        AdvanceComputeError::TimedOut
    } else {
        AdvanceComputeError::Repository(error)
    }
}

/// Removed-from-this-branch evidence from an accepted installation of this branch.
/// The caller must exclude pending/unaccepted records and validate project/store
/// provenance. Head ancestry is independently checked against the exact local T.
#[derive(Debug, Clone)]
pub struct AcceptedAdvanceDrops {
    pub head_after: String,
    pub dropped_commit_ids: Vec<String>,
}

/// Prove every origin-only commit using hidden status, exact predecessor
/// ancestry, or accepted drop evidence. This is not permission to rewrite an
/// unmanaged/default branch, nor a remote lease: those policies belong to the
/// publisher. Unknown evidence and exhausted budgets refuse the whole proof.
pub fn origin_copy_is_superseded_with_accepted(
    jj: &super::JjEnv,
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
        super::store_git_dir(store).ok_or_else(|| compute_error("resolve proof store"))?;
    let _lease = super::object_lease::ObjectLease::acquire(&git_dir).map_err(compute_error)?;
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
        // View visibility is independent of a ref's target: an earlier
        // branch-local operation may have removed an obsolete view head
        // while another bookmark still names its hidden ancestor. Cairn is
        // the sole view owner: hiding origin-only work is only a shortcut
        // over its own rewrite/drop evidence, never authority to abandon
        // arbitrary external commits.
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
            // A reclaimed historical head cannot be an ancestor of this
            // indexed T. Ignore the old row; inherited evidence lives on a
            // newer accepted row. Malformed IDs still refuse.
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
        // The direct flattened metadata is the common path. Ordinary jj
        // amendments may retain only one predecessor, so follow exact
        // predecessor edges too. Missing metadata never becomes evidence.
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
            for id in &commit.store_commit().predecessors {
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
                for older in &predecessor.store_commit().predecessors {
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

fn indexed_evidence(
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

fn parsed_evidence(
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

/// Compute allowance shared by native work and its subprocesses.
#[derive(Clone, Copy, Debug)]
pub enum ComputeBudget {
    Finite(Duration),
    #[cfg(any(test, feature = "test-utils"))]
    Unbounded,
}

impl From<Duration> for ComputeBudget {
    fn from(duration: Duration) -> Self {
        Self::Finite(duration)
    }
}

impl ComputeBudget {
    /// No duration means no wall-clock compute deadline, not a large timeout.
    pub fn duration(self) -> Option<Duration> {
        match self {
            Self::Finite(duration) => Some(duration),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Unbounded => None,
        }
    }

    /// Scope subprocess and cooperative merge work to the same allowance.
    /// Explicit unbounded test work also disables per-command timeout defaults.
    pub fn scope(self, jj: &super::JjEnv) -> super::JjEnv {
        match self {
            Self::Finite(duration) => jj.with_operation_budget(duration),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Unbounded => jj.with_unbounded_compute(),
        }
    }
}

struct Deadline {
    expires_at: Option<Instant>,
    #[cfg(any(test, feature = "test-utils"))]
    injected: Option<Arc<super::testing::ReplayBudgetState>>,
}

impl Deadline {
    fn new(budget: impl Into<ComputeBudget>, outer: Option<Instant>) -> Self {
        Self::at(budget.into().duration().map_or(outer, |duration| {
            let limit = Instant::now() + duration;
            Some(outer.map_or(limit, |end| end.min(limit)))
        }))
    }

    fn at(expires_at: impl Into<Option<Instant>>) -> Self {
        Self {
            expires_at: expires_at.into(),
            #[cfg(any(test, feature = "test-utils"))]
            injected: None,
        }
    }

    fn for_replay(
        jj: &super::JjEnv,
        snapshot: &BranchAdvanceSnapshot,
        budget: impl Into<ComputeBudget>,
    ) -> Self {
        Self::for_store(
            Self::new(budget, jj.operation_deadline).expires_at,
            &snapshot.store,
        )
    }

    fn for_store(expires_at: Option<Instant>, store: &Path) -> Self {
        let deadline = Self::at(expires_at);
        #[cfg(any(test, feature = "test-utils"))]
        let deadline = Self {
            injected: super::testing::replay_budget(store),
            ..deadline
        };
        let _ = store;
        deadline
    }

    fn scope(&self, jj: &super::JjEnv) -> super::JjEnv {
        #[cfg(any(test, feature = "test-utils"))]
        if self.injected.is_some() {
            // The injected budget, not elapsed host time, admits replay steps.
            // Subprocesses retain their ordinary per-command safety timeout.
            return jj.with_injected_operation_budget();
        }
        match self.expires_at {
            Some(end) => jj.with_operation_budget(end.saturating_duration_since(Instant::now())),
            None => {
                #[cfg(any(test, feature = "test-utils"))]
                {
                    jj.with_unbounded_compute()
                }
                #[cfg(not(any(test, feature = "test-utils")))]
                {
                    unreachable!("production compute is always finite")
                }
            }
        }
    }

    fn reached_step(&self, step: &str) {
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(budget) = &self.injected {
            budget.reached_step(step);
        }
        super::reached_step(step);
    }

    fn check(&self) -> Result<(), AdvanceComputeError> {
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(budget) = &self.injected {
            return if budget.expired() {
                Err(AdvanceComputeError::TimedOut)
            } else {
                Ok(())
            };
        }
        if self.expires_at.is_some_and(|end| Instant::now() >= end) {
            Err(AdvanceComputeError::TimedOut)
        } else {
            Ok(())
        }
    }
}

/// The version of the native replay and ancestry-heal algorithm a cost
/// measurement or a timeout describes.
///
/// Bump it whenever a change alters how much work the engine does for the same
/// branch and base: measurements and timeout evidence recorded under one
/// version are never compared with, or allowed to block, another. A rebuild
/// that leaves the algorithm alone keeps the version.
pub const REPLAY_ENGINE_VERSION: u32 = 2;

/// The step a detached computation last entered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputePhase {
    /// Reading the captured branch, its replay boundaries and their mutability.
    Scope,
    /// Rewriting the branch's own commits onto the base.
    Rebase,
    /// Carrying a resolution and passing the declared-merge, parse and
    /// conflict-scaffolding gates.
    Validate,
    /// Resolving the branch's conflict-flagged intermediate commits in place.
    Heal,
    /// Proving which source commits the candidate removed.
    Claims,
    /// Building a merge-mode catch-up commit.
    Merge,
    /// Computation finished.
    Done,
}

impl ComputePhase {
    pub fn label(self) -> &'static str {
        match self {
            Self::Scope => "scope",
            Self::Rebase => "rebase",
            Self::Validate => "validation",
            Self::Heal => "ancestry heal",
            Self::Claims => "drop claims",
            Self::Merge => "catch-up merge",
            Self::Done => "done",
        }
    }
}

/// What one detached computation observed about its own cost. Every count is
/// what this computation saw at its captured coordinate; `None` is a step it
/// never reached, never zero.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ReplayCostObservation {
    /// The step entered last: where a computation that ran out of budget was.
    pub phase: Option<ComputePhase>,
    /// The branch's own commits (head's ancestors not in the base's).
    pub branch_commits: Option<u64>,
    /// Of those, the commits already conflict-flagged in the captured history.
    pub flagged_in_history: Option<u64>,
    /// Commits conflict-flagged after the rebase onto this base, as the heal
    /// found them: the history's own flags plus any this base introduced. A
    /// different base may introduce more or fewer.
    pub flagged_after_rebase: Option<u64>,
    /// Commits whose conflicted paths the heal restored so far.
    pub restored_commits: u64,
    /// Distinct paths the heal restored in previously conflicted commits.
    pub affected_paths: Option<u64>,
    pub rebase_ms: Option<u64>,
    pub heal_ms: Option<u64>,
}

/// A shared sink a computation reports its [`ReplayCostObservation`] into as
/// it goes. The caller keeps a clone and reads it whatever the outcome.
#[derive(Debug, Clone, Default)]
pub struct ReplayCostProbe(Arc<std::sync::Mutex<ReplayCostObservation>>);

impl ReplayCostProbe {
    pub fn observation(&self) -> ReplayCostObservation {
        self.0
            .lock()
            .map(|observed| observed.clone())
            .unwrap_or_default()
    }

    fn record(&self, update: impl FnOnce(&mut ReplayCostObservation)) {
        if let Ok(mut observed) = self.0.lock() {
            update(&mut observed);
        }
    }
}

fn elapsed_ms(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Text already proven by a destination's declared structural merge rules.
/// This is distinct from a human conflict-session resolution carry. The host
/// validates rule authority; VCS validates coordinates, affected paths and trees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclaredMergeEdits {
    pub expected_head: String,
    pub expected_base: String,
    pub edits: Vec<(String, String)>,
}

/// The paths a destination declares regenerable: committed outputs a command
/// derives from sources, whose bytes no line merge can settle. The host reads
/// the declaration at the destination and hands only this predicate down, so
/// the engine decides nothing about commands or configuration.
///
/// A conflict whose EVERY path this covers settles by taking the branch's side
/// of each; one path outside it leaves the whole conflict standing.
#[derive(Clone)]
pub struct RegenerablePaths(Arc<dyn Fn(&str) -> bool + Send + Sync>);

impl RegenerablePaths {
    pub fn new(covers: impl Fn(&str) -> bool + Send + Sync + 'static) -> Self {
        Self(Arc::new(covers))
    }

    pub fn covers(&self, path: &str) -> bool {
        (self.0)(path)
    }
}

impl std::fmt::Debug for RegenerablePaths {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RegenerablePaths(..)")
    }
}

/// One regenerable path a candidate carries with the branch's bytes in place
/// of a conflict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleRegenerable {
    pub path: String,
    /// The branch's blob that was taken; `None` when the branch deleted the
    /// path. A later head holding a different blob was changed by someone, so
    /// a regeneration computed for this one no longer applies.
    pub blob: Option<String>,
}

/// The trailer a catch-up merge that took regenerable paths carries, so the
/// stale fact is in history as well as on the branch's record.
pub const STALE_REGENERATION_TRAILER: &str = "Stale (regeneration pending):";

/// When `regenerable` covers every conflicted path of `tree`, the tree with
/// each of them set to `ours`' value, and what was taken. `None` when nothing
/// is declared, nothing conflicts, or any conflict falls outside the
/// declaration: that conflict stands exactly as it would have.
async fn take_regenerable_side(
    regenerable: Option<&RegenerablePaths>,
    tree: &jj_lib::merged_tree::MergedTree,
    ours: &Commit,
    deadline: &Deadline,
) -> Result<Option<(jj_lib::merged_tree::MergedTree, Vec<StaleRegenerable>)>, AdvanceComputeError> {
    let Some(regenerable) = regenerable else {
        return Ok(None);
    };
    let mut paths = Vec::new();
    for (path, value) in tree.conflicts() {
        deadline.check()?;
        value.map_err(compute_error)?;
        let path = path.as_internal_file_string().to_string();
        if !regenerable.covers(&path) {
            return Ok(None);
        }
        paths.push(path);
    }
    if paths.is_empty() {
        return Ok(None);
    }
    let mut builder = MergedTreeBuilder::new(tree.clone());
    let mut taken = Vec::with_capacity(paths.len());
    for path in paths {
        deadline.check()?;
        let repo_path = RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
        let value = ours
            .tree()
            .path_value(&repo_path)
            .await
            .map_err(compute_error)?;
        let blob = match value.as_resolved() {
            Some(Some(TreeValue::File { id, .. })) => Some(id.hex()),
            Some(None) => None,
            Some(Some(_)) => {
                return Err(compute_error(format!(
                    "regenerable path `{path}` is not a file on the branch"
                )))
            }
            None => {
                return Err(compute_error(format!(
                    "regenerable path `{path}` is itself conflicted on the branch"
                )))
            }
        };
        builder.set_or_remove(repo_path, value);
        taken.push(StaleRegenerable { path, blob });
    }
    let tree = builder.write_tree().await.map_err(compute_error)?;
    deadline.check()?;
    if tree.has_conflict() {
        return Err(compute_error(
            "taking the branch's side of every regenerable path left a conflict",
        ));
    }
    Ok(Some((tree, taken)))
}

/// Compute a branch-local replay without publishing any operation or bookmark.
///
/// Run on a blocking worker and await that worker before releasing its lifetime.
/// The absolute deadline is checked between graph, merge and file operations;
/// no timed-out worker retains permission to install. `resolution` is an
/// already-authorized carry, not a request to compute a resolution basis.
pub fn compute_branch_advance(
    jj: &super::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&super::ResolutionCarry>,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    compute_branch_advance_with_declared(jj, snapshot, resolution, None, budget)
}

/// Replay with optional pre-proven declared structural merges. Repeating a
/// refused computation with these edits still publishes no live view; a fresh
/// capture is accepted only when the plan's exact H/B pair still matches.
pub fn compute_branch_advance_with_declared(
    jj: &super::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&super::ResolutionCarry>,
    declared: Option<&DeclaredMergeEdits>,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    compute_with_recovery(jj, snapshot, resolution, declared, budget, false)
}

/// Compute merge-mode catch-up without publishing an operation or bookmark.
/// Existing source commits are never rewritten, replayed, healed or dropped.
/// A divergent candidate has exact parents H then B; installation uses the same
/// snapshot lease, absolute deadline and two-coordinate CAS as replay candidates.
pub fn compute_branch_merge_advance(
    jj: &super::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&super::ResolutionCarry>,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    let message = super::catch_up_merge_message(
        &snapshot.coordinate.base_branch,
        &snapshot.coordinate.base,
        &snapshot.coordinate.branch,
    );
    compute_branch_merge_with_message(jj, snapshot, resolution, &message, budget)
}

pub(super) fn compute_branch_merge_with_message(
    jj: &super::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&super::ResolutionCarry>,
    message: &str,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    let deadline = Deadline::new(budget, jj.operation_deadline);
    deadline.check()?;
    let bounded = deadline.scope(jj);
    let head = super::packed_refs::with_packed_refs_patience_for(
        &bounded,
        super::PackedRefs::JjStore(&snapshot.store),
        "compute detached catch-up merge",
        || {
            let result = futures::executor::block_on(compute_merge_candidate(
                &snapshot, resolution, message, &deadline,
            ));
            match result {
                Err(AdvanceComputeError::Repository(error))
                    if super::packed_refs_lock_error(&error) =>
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
        healing: super::AncestryHeal {
            tip: head.id().hex(),
            ..Default::default()
        },
        head,
        dropped_commit_ids: Vec::new(),
        stale_regenerable,
        expires_at: deadline.expires_at,
    })
}

/// The canonical merge kernel of detached preparation. Only fresh objects are
/// written; its transaction is never committed.
async fn compute_merge_candidate(
    snapshot: &BranchAdvanceSnapshot,
    resolution: Option<&super::ResolutionCarry>,
    message: &str,
    deadline: &Deadline,
) -> Result<(Commit, Vec<StaleRegenerable>), AdvanceComputeError> {
    deadline.check()?;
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
            .any(|(_, content)| *content != super::CarriedContent::FromTip)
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
    // The recorded integration the merge was judged against, when one replaced
    // the graph's fork.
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
            return Err(compute_error(super::ambiguous_merge_base_refusal(
                &snapshot.coordinate.branch,
                &snapshot.coordinate.base,
                &ids,
            )));
        }
        let graph_fork = repo.store().get_commit(&bases[0]).map_err(compute_error)?;
        let own_commits =
            branch_commits(repo.as_ref(), ours.id(), graph_fork.id(), deadline, None).await?;
        let mut recorded = Vec::new();
        for commit in &own_commits {
            for id in resolve_recorded_integrations(repo.as_ref(), commit.description())? {
                deadline.check()?;
                let index = repo.index();
                if id != *graph_fork.id()
                    && index
                        .checked_is_ancestor(graph_fork.id(), &id)
                        .map_err(compute_error)?
                    && index
                        .checked_is_ancestor(&id, base.id())
                        .map_err(compute_error)?
                {
                    recorded.push(id);
                }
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
            .map(|finding: &super::ParseFailure| finding.path.clone())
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
        refusal.condition = super::ConflictCondition::Duplicated;
        refusal.validation = Some(super::ValidationRefusal {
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
        refusal.condition = super::ConflictCondition::Unparseable;
        refusal.validation = Some(super::ValidationRefusal {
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
        refusal.condition = super::ConflictCondition::ContentConflict;
        refusal.scaffolding = Some(super::ScaffoldingRefusal {
            commit: candidate.id().hex(),
            entries,
        });
        return Err(AdvanceComputeError::Conflict(Box::new(refusal)));
    }
    deadline.check()?;
    Ok((candidate, stale))
}

/// The trailer a catch-up merge carries when it took its merge base from an
/// [`super::INTEGRATES_TRAILER`] record instead of the graph's fork, naming
/// that commit, so a reader running `git merge-base` knows the base it used.
pub const RECORDED_MERGE_BASE_TRAILER: &str = "Merge base from recorded integration:";

/// The commits `description`'s `Integrates:` trailers name that the store
/// holds. A record that names nothing, or names an ambiguous abbreviation, is
/// skipped: it cannot say which base was integrated.
fn resolve_recorded_integrations(
    repo: &dyn jj_lib::repo::Repo,
    description: &str,
) -> Result<Vec<CommitId>, AdvanceComputeError> {
    let mut resolved = Vec::new();
    for written in super::recorded_integrations(description) {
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
                super::INTEGRATES_TRAILER
            ),
        }
    }
    Ok(resolved)
}

/// The one of `ids` that contains all the others. None when there are none, or
/// when two are unordered: then no single commit is what the branch holds.
fn newest_recorded(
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

/// The trailer a catch-up merge carries when it re-merged files against a
/// later version of the base than the fork; see [`guard_duplication`].
pub const INTEGRATED_BASE_TRAILER: &str = "Re-merged against base content the branch already held:";

/// The duplication guard's outcome for one catch-up merge.
struct DuplicationGuard {
    tree: MergedTree,
    /// Each re-merged path, with the base-side commit whose version of it was
    /// the merge base.
    remerged: Vec<(String, String)>,
    /// Paths that repeat an incoming block against every base tried.
    duplicated: Vec<super::ParseFailure>,
}

/// Keep a catch-up merge from inserting incoming content the branch already
/// holds.
///
/// jj judges the merge against the commit graph's fork point. A branch that
/// took the base's content without its ancestry (a content merge committed
/// with one parent, because publication flattens two-parent merges) still has
/// the old fork as its merge base, so every block the base added since reads
/// as new on the incoming side, and wherever the branch's copy sits beside
/// different neighbours the line merge inserts a second one. Nothing in the
/// graph records which base the branch did integrate, so each file recovers it
/// from content.
///
/// Every path both sides changed is checked with
/// [`super::duplicated_incoming_block`]. A path that repeats a block is merged
/// again on its own, against the base side's versions of it after the fork,
/// oldest first, and takes the first whose merge is clean and repeats nothing.
/// The oldest such version assumes the least: it treats as already held only
/// as much of the base's history as it must to stop the repeat, so the base's
/// later changes still arrive. A path that no version clears is returned as a
/// finding, and the merge is refused rather than committed.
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
        let [Ok(fork_side), Ok(super::FileContent::Text(ours_text)), Ok(super::FileContent::Text(theirs_text)), Ok(super::FileContent::Text(merged_text))] =
            <[_; 4]>::try_from(sides).expect("four sides")
        else {
            continue;
        };
        let Some(fork_text) = fork_side.mergeable().map(str::to_owned) else {
            continue;
        };
        if let Some(block) =
            super::duplicated_incoming_block(&fork_text, &ours_text, &theirs_text, &merged_text)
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
            let Ok(super::FileContent::Text(version)) =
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
            if super::duplicated_incoming_block(&fork_text, &ours_text, &theirs_text, &merged)
                .is_none()
            {
                cleared = Some((commit.id().hex(), merged));
                break;
            }
        }
        deadline.check()?;
        let Some((version, merged)) = cleared else {
            duplicated.push(super::ParseFailure {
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

/// The base side's commits after `fork` along its first-parent line, oldest
/// first and ending at `base`: the versions the base passed through after the
/// branch left it.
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

/// An edit to a detached landing tree. Renames retain the complete tree value,
/// including executable mode and copy identity.
pub enum LandingTreeEdit {
    Rename { from: String, to: String },
    Rewrite { path: String, content: String },
}

pub struct DetachedLanding {
    pub commit: String,
    /// An immutable index for validation, never published as an operation head.
    pub operation: String,
}

/// What a detached default landing makes of its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetachedShape<'a> {
    /// One new commit on the target with the source's tree.
    Squash,
    /// The source head itself, or with edits a child of it carrying them.
    Head,
    /// One new commit whose parents are the target and `second`, in that
    /// order, with the source's tree: the merge of upstream's commit `second`,
    /// which the source must contain.
    MergeWith(&'a str),
}

/// Compute a landing using the canonical squash factory, without installing its
/// source, target, descendants, working copies, or operation head. The caller
/// retains its object lease through validation and publication.
#[allow(clippy::too_many_arguments)]
pub fn compute_default_landing(
    jj: &super::JjEnv,
    store: &Path,
    branch: &str,
    expected_source: &str,
    target: &str,
    message: &str,
    shape: DetachedShape<'_>,
    edits: &[LandingTreeEdit],
) -> Result<DetachedLanding, String> {
    let squash = shape == DetachedShape::Squash;
    let budget = jj
        .operation_deadline
        .map(|deadline| deadline.saturating_duration_since(Instant::now()))
        .unwrap_or(super::JJ_DEFAULT_TIMEOUT);
    let deadline = Deadline::new(budget, jj.operation_deadline);
    let snapshot = capture_replay(store, branch, target, false)?;
    if snapshot.coordinate.head != expected_source {
        return Err("landing source moved; prepare the landing again".into());
    }
    let source_id = CommitId::try_from_hex(expected_source)
        .ok_or_else(|| "invalid landing source".to_string())?;
    let target_id =
        CommitId::try_from_hex(target).ok_or_else(|| "invalid landing target".to_string())?;
    if !snapshot
        .repo
        .index()
        .checked_is_ancestor(&target_id, &source_id)
        .map_err(|error| error.to_string())?
    {
        return Err("landing source does not contain its exact target".into());
    }
    let second_parent = match shape {
        DetachedShape::MergeWith(second) => {
            let second = CommitId::try_from_hex(second)
                .ok_or_else(|| "invalid landing merge parent".to_string())?;
            if !snapshot
                .repo
                .index()
                .checked_is_ancestor(&second, &source_id)
                .map_err(|error| error.to_string())?
            {
                return Err("landing source does not contain its merge parent".into());
            }
            Some(second)
        }
        DetachedShape::Squash | DetachedShape::Head => None,
    };
    let (repo, head) = if squash && (expected_source != target || !edits.is_empty()) {
        let (candidate, _) = compute_branch_squash(jj, snapshot, message, budget)
            .map_err(|error| error.to_string())?;
        (candidate.snapshot.repo, candidate.head)
    } else {
        let head = snapshot
            .repo
            .store()
            .get_commit(&source_id)
            .map_err(|error| error.to_string())?;
        (snapshot.repo, head)
    };
    futures::executor::block_on(async {
        deadline.check().map_err(|error| error.to_string())?;
        let tree = apply_landing_edits(repo.store(), head.tree(), edits, &|| {
            deadline
                .check()
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
        .await?;
        let mut tx = repo.start_transaction();
        let head = if let Some(second) = second_parent {
            tx.repo_mut()
                .new_commit(vec![target_id.clone(), second], tree)
                .set_description(message)
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())?
        } else if edits.is_empty() {
            head
        } else if squash {
            // Preserve the squash factory's exact predecessors and one-parent
            // shape; binding changes its tree, not its causal receipts.
            tx.repo_mut()
                .rewrite_commit(&head)
                .set_tree(tree)
                .set_predecessors(head.store_commit().predecessors.clone())
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())?
        } else {
            tx.repo_mut()
                .new_commit(vec![head.id().clone()], tree)
                .set_description(message)
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())?
        };
        tx.repo_mut()
            .add_head(&head)
            .await
            .map_err(|error| error.to_string())?;
        deadline.check().map_err(|error| error.to_string())?;
        let unpublished = tx
            .write("compute default landing")
            .await
            .map_err(|error| error.to_string())?;
        let result = DetachedLanding {
            commit: head.id().hex(),
            operation: unpublished.operation().id().hex(),
        };
        unpublished.leave_unpublished();
        Ok(result)
    })
}

/// `tree` with `edits` applied in order, writing rewritten content to `store`.
/// `check` runs before each edit, so a caller's deadline bounds the work.
async fn apply_landing_edits(
    store: &Arc<jj_lib::store::Store>,
    mut tree: MergedTree,
    edits: &[LandingTreeEdit],
    check: &dyn Fn() -> Result<(), String>,
) -> Result<MergedTree, String> {
    for edit in edits {
        check()?;
        let mut builder = MergedTreeBuilder::new(tree.clone());
        match edit {
            LandingTreeEdit::Rename { from, to } => {
                let from = RepoPathBuf::from_internal_string(from.clone())
                    .map_err(|error| error.to_string())?;
                let to = RepoPathBuf::from_internal_string(to.clone())
                    .map_err(|error| error.to_string())?;
                let value = tree
                    .path_value(&from)
                    .await
                    .map_err(|error| error.to_string())?;
                if !value.is_resolved() || value.as_resolved() == Some(&None) {
                    return Err("landing rename source is absent or conflicted".into());
                }
                if tree
                    .path_value(&to)
                    .await
                    .map_err(|error| error.to_string())?
                    .as_resolved()
                    != Some(&None)
                {
                    return Err("landing rename destination already exists".into());
                }
                builder.set_or_remove(from, Merge::absent());
                builder.set_or_remove(to, value);
            }
            LandingTreeEdit::Rewrite { path, content } => {
                let path = RepoPathBuf::from_internal_string(path.clone())
                    .map_err(|error| error.to_string())?;
                let current = tree
                    .path_value(&path)
                    .await
                    .map_err(|error| error.to_string())?;
                let (executable, copy_id) = match current.as_resolved() {
                    Some(Some(TreeValue::File {
                        executable,
                        copy_id,
                        ..
                    })) => (*executable, copy_id.clone()),
                    Some(None) => (false, CopyId::placeholder()),
                    _ => return Err("landing rewrite path is not a regular file".into()),
                };
                let id = store
                    .write_file(&path, &mut futures::io::Cursor::new(content.as_bytes()))
                    .await
                    .map_err(|error| error.to_string())?;
                builder.set_or_remove(
                    path,
                    Merge::resolved(Some(TreeValue::File {
                        id,
                        executable,
                        copy_id,
                    })),
                );
            }
        }
        tree = builder
            .write_tree()
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(tree)
}

/// Write one commit whose only parent is `parent` and whose tree is the
/// parent's with `edits` applied (as a landing applies them), and create the
/// local bookmark `branch` at it, in one operation. Refuses empty `edits` and a
/// `branch` that already exists. The caller holds the store's writer guard.
pub fn commit_edits_on_new_bookmark(
    store: &Path,
    branch: &str,
    parent: &str,
    message: &str,
    edits: &[LandingTreeEdit],
) -> Result<String, String> {
    if edits.is_empty() {
        return Err(format!("nothing to commit on `{branch}`"));
    }
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        if repo
            .view()
            .get_local_bookmark(RefName::new(branch))
            .is_present()
        {
            return Err(format!("bookmark `{branch}` already exists"));
        }
        let parent_id = CommitId::try_from_hex(parent)
            .ok_or_else(|| format!("`{parent}` is not a commit id"))?;
        let parent = repo
            .store()
            .get_commit(&parent_id)
            .map_err(|error| error.to_string())?;
        let tree = apply_landing_edits(repo.store(), parent.tree(), edits, &|| Ok(())).await?;
        let mut tx = repo.start_transaction();
        let commit = tx
            .repo_mut()
            .new_commit(vec![parent.id().clone()], tree)
            .set_description(message)
            .write()
            .await
            .map_err(|error| error.to_string())?;
        tx.repo_mut().set_local_bookmark_target(
            RefName::new(branch),
            RefTarget::normal(commit.id().clone()),
        );
        tx.commit("commit edits on a new bookmark")
            .await
            .map_err(|error| error.to_string())?;
        Ok(commit.id().hex())
    })
}

/// Create the local bookmark `branch` at the existing commit `commit`, in one
/// operation, indexing the commit first when only the backing repository holds
/// it (one `git commit-tree` wrote, such as [`super::plan_upstream_merge`]'s,
/// which [`super::create_bookmark_at`]'s revset cannot name). Refuses a
/// `branch` that already exists. The caller holds the store's writer guard.
pub fn create_bookmark_at_commit(store: &Path, branch: &str, commit: &str) -> Result<(), String> {
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        if repo
            .view()
            .get_local_bookmark(RefName::new(branch))
            .is_present()
        {
            return Err(format!("bookmark `{branch}` already exists"));
        }
        let id = CommitId::try_from_hex(commit)
            .ok_or_else(|| format!("`{commit}` is not a commit id"))?;
        let commit = repo
            .store()
            .get_commit(&id)
            .map_err(|error| error.to_string())?;
        let mut tx = repo.start_transaction();
        tx.repo_mut()
            .add_head(&commit)
            .await
            .map_err(|error| error.to_string())?;
        tx.repo_mut()
            .set_local_bookmark_target(RefName::new(branch), RefTarget::normal(id));
        tx.commit("create bookmark at commit")
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    })
}

/// Install all exact landing coordinates in one live view, including objects
/// that previously existed only in the detached validation index. The caller
/// has durably recorded publication intent and holds the canonical writer guard.
pub fn install_default_landing(store: &Path, moves: &[(&str, &str, &str)]) -> Result<(), String> {
    futures::executor::block_on(async {
        let repo = crate::load_repo_at_head(store)
            .await
            .map_err(|error| error.to_string())?;
        let mut tx = repo.start_transaction();
        for (name, expected, landing) in moves {
            let current = repo.view().get_local_bookmark(RefName::new(name));
            if current.as_normal().map(|id| id.hex()).as_deref() != Some(*expected) {
                return Err(format!(
                    "landing bookmark `{name}` moved; publication recovery is required"
                ));
            }
            let id = CommitId::try_from_hex(landing)
                .ok_or_else(|| "invalid landing object".to_string())?;
            let commit = repo
                .store()
                .get_commit(&id)
                .map_err(|error| error.to_string())?;
            tx.repo_mut()
                .add_head(&commit)
                .await
                .map_err(|error| error.to_string())?;
            tx.repo_mut()
                .set_local_bookmark_target(RefName::new(name), RefTarget::normal(id));
        }
        tx.commit("install default landing")
            .await
            .map_err(|error| error.to_string())?;
        Ok(())
    })
}

const SOURCE_HISTORY_LIMIT: usize = 4096;
const RECEIPT_CAPACITY: usize = 32_768;
const SQUASH_RECEIPT_LIMIT: usize = RECEIPT_CAPACITY;
const REWRITE_RECEIPT_LIMIT: usize = RECEIPT_CAPACITY;
const ACCEPTED_SOURCE_CLAIM_LIMIT: usize = 4096;
const TEMPORAL_PREDECESSOR_LIMIT: usize = 64;

/// Construct a fresh squash object without rewriting any existing commit or view.
/// A real merge would make every exact source-range commit an ancestor; these
/// predecessor receipts preserve that history under the squash's fresh change ID.
/// Ownership remains enforced by replay's pinning policy where receipts are used.
pub(super) fn compute_branch_squash(
    jj: &super::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    message: &str,
    budget: impl Into<ComputeBudget>,
) -> Result<(BranchAdvanceCandidate, usize), AdvanceComputeError> {
    let deadline = Deadline::new(budget, jj.operation_deadline);
    deadline.check()?;
    let bounded = deadline.scope(jj);
    let (head, collapsed) = super::packed_refs::with_packed_refs_patience_for(
        &bounded,
        super::PackedRefs::JjStore(&snapshot.store),
        "construct branch-only squash",
        || {
            let result = futures::executor::block_on(async {
                deadline.check()?;
                let source = snapshot.repo.store()
                    .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head)
                        .ok_or_else(|| compute_error("invalid squash source"))?)
                    .map_err(compute_error)?;
                let base = snapshot.repo.store()
                    .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base)
                        .ok_or_else(|| compute_error("invalid squash base"))?)
                    .map_err(compute_error)?;
                if !snapshot.repo.index().checked_is_ancestor(base.id(), source.id()).map_err(compute_error)? {
                    return Err(compute_error(format!(
                        "flatten guard: branch `{}` does not descend from dest `{}`; refusing to re-parent a stale tree",
                        snapshot.coordinate.branch, snapshot.coordinate.base,
                    )));
                }
                if base.has_conflict() || source.has_conflict() {
                    return Err(compute_error("squash guard: source and base tips must be conflict-free"));
                }
                let roots = source.tree().trees().await.map_err(compute_error)?;
                deadline.check()?;
                let root = roots.as_resolved()
                    .ok_or_else(|| compute_error("squash guard: source tree is unresolved"))?;
                let mut listing = String::new();
                for entry in root.entries_non_recursive() {
                    deadline.check()?;
                    listing.push_str(entry.name().as_internal_str());
                    listing.push('\n');
                }
                if !cairn_common::conflict_scaffolding::conflict_scaffolding_in_root_listing(&listing).is_empty() {
                    return Err(compute_error("squash guard: source tree contains conflict scaffolding"));
                }
                let commits = branch_commits(snapshot.repo.as_ref(), source.id(), base.id(), &deadline, Some(SOURCE_HISTORY_LIMIT)).await?;
                let collapsed = commits.iter().filter(|commit| commit.has_conflict()).count();
                let mut predecessors = Vec::new();
                let mut seen = HashSet::new();
                for commit in commits.iter().rev() {
                    deadline.check()?;
                    if seen.insert(commit.id().clone()) {
                        predecessors.push(commit.id().clone());
                    }
                }
                for commit in commits.iter().rev() {
                    for predecessor in &commit.store_commit().predecessors {
                        deadline.check()?;
                        if predecessor.hex().len() != snapshot.repo.store().commit_id_length() * 2 {
                            return Err(AdvanceComputeError::UnknownEvidence { commit: predecessor.hex() });
                        }
                        if snapshot.repo.index().has_id(predecessor).map_err(compute_error)?
                            && snapshot.repo.index().checked_is_ancestor(predecessor, base.id()).map_err(compute_error)?
                        {
                            continue;
                        }
                        if seen.insert(predecessor.clone()) {
                            predecessors.push(predecessor.clone());
                        }
                        if predecessors.len() > SQUASH_RECEIPT_LIMIT {
                            return Err(AdvanceComputeError::EvidenceLimit { domain: EvidenceDomain::SquashReceipts, limit: SQUASH_RECEIPT_LIMIT });
                        }
                    }
                }
                if predecessors.len() > SQUASH_RECEIPT_LIMIT {
                    return Err(AdvanceComputeError::EvidenceLimit { domain: EvidenceDomain::SquashReceipts, limit: SQUASH_RECEIPT_LIMIT });
                }
                let mut tx = snapshot.repo.start_transaction();
                let head = tx.repo_mut()
                    .new_commit(vec![base.id().clone()], source.tree())
                    .set_predecessors(predecessors)
                    .set_description(message)
                    .detach().write_hidden().await.map_err(compute_error)?;
                // With the same exact parent, tree identity proves the complete
                // pre/post footprint, including every deletion, is identical.
                if head.tree_ids() != source.tree_ids() || head.parent_ids() != [base.id().clone()] {
                    return Err(compute_error("flatten footprint guard: squash tree or exact parent changed"));
                }
                deadline.check()?;
                Ok((head, collapsed))
            });
            match result {
                Err(AdvanceComputeError::Repository(error)) if super::packed_refs_lock_error(&error) => Err(error),
                other => Ok(other),
            }
        },
    ).map_err(compute_error)??;
    deadline.check()?;
    Ok((
        BranchAdvanceCandidate {
            snapshot,
            healing: super::AncestryHeal {
                tip: head.id().hex(),
                ..Default::default()
            },
            head,
            dropped_commit_ids: Vec::new(),
            stale_regenerable: Vec::new(),
            expires_at: deadline.expires_at,
        },
        collapsed,
    ))
}

pub(super) fn compute_legacy_replay(
    jj: &super::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&super::ResolutionCarry>,
    budget: impl Into<ComputeBudget>,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    compute_with_recovery(jj, snapshot, resolution, None, budget, true)
}

fn compute_with_recovery(
    jj: &super::JjEnv,
    snapshot: BranchAdvanceSnapshot,
    resolution: Option<&super::ResolutionCarry>,
    declared: Option<&DeclaredMergeEdits>,
    budget: impl Into<ComputeBudget>,
    legacy: bool,
) -> Result<BranchAdvanceCandidate, AdvanceComputeError> {
    if declared.is_some_and(|plan| {
        plan.expected_head != snapshot.coordinate.head
            || plan.expected_base != snapshot.coordinate.base
    }) {
        return Err(AdvanceComputeError::CoordinatesChanged);
    }
    let deadline = Deadline::for_replay(jj, &snapshot, budget);
    // Legacy callers without an operation budget retain the canonical
    // maintenance-owned stale-lock proof. Finite detached callers always have
    // an absolute bound; explicit unbounded test work retains maintenance patience.
    let patience = if legacy {
        jj.clone()
    } else {
        deadline.scope(jj)
    };
    let (head, healing, dropped_commit_ids, stale_regenerable) =
        super::packed_refs::with_packed_refs_patience_for(
            &patience,
            super::PackedRefs::JjStore(&snapshot.store),
            "compute detached replay",
            || {
                let result = futures::executor::block_on(compute_candidate(
                    jj, &snapshot, resolution, declared, &deadline,
                ));
                match result {
                    Err(AdvanceComputeError::Repository(error))
                        if super::packed_refs_lock_error(&error) =>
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

async fn branch_commits(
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
    // Revsets stream reverse topologically. Every parent is processed before
    // its child, including both arms of branch-owned merges.
    commits.reverse();
    Ok(commits)
}

/// Aggregate discovery budget, independent of any single receipt's capacity.
/// Charge the complete commit before collecting candidates; no partial scan can
/// become mapping authority.
#[derive(Default)]
struct ReceiptScanBudget {
    commits: usize,
    edges: usize,
}

impl ReceiptScanBudget {
    fn record(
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

// Only positively classified same-change versions consume the temporal window.
// Structural and definitely missing predecessors retain their already-recorded
// exact edges without truncation. Unknown retention grants no new authority;
// direct proof consumers need the ID, not the reclaimed object's contents.
fn rewrite_predecessors(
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

/// Source-operation ownership is deliberate: a later foreign bookmark move
/// cannot invalidate candidate content and is not an extra installation CAS.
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
        // A working-copy commit has no branch-ownership identity in jj's view.
        // It can be this branch's own or stale checkout, not a foreign owner.
        // Installation still preserves workspace heads and their ancestry.
        .collect()
}

/// A literal branch target remains authoritative when another branch retains
/// an older version of the same change. Only unowned visible residue is repair.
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

async fn replay_boundaries(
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
    // Filter descendants of the demanded head once. They retain this branch's
    // old graph; they are not independent owners of its merge arms.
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
    // One indexed reachability union supplies the SAME ownership predicate to
    // primary-line selection and side pinning. No per-commit × anchor walks.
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
            // Parent order does not transfer ownership. In a reversed merge
            // (foreign side, own line), follow the uniquely unanchored own line.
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
    // Change-ID indexing is cheap, but only exact directional predecessors prove
    // incorporation. Fresh-identity squashes need the same proof via a receipt
    // index; build that only for identities not already proven by this pass.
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
    // Unlanded own commits also need this walk: absent a reverse predecessor
    // index, they cannot be distinguished from identities collapsed by a squash.
    // Plain history growth consumes the deadline, not the evidence quota.
    super::reached_step("advance: scan squash receipts");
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
        scan_budget.record(newer.store_commit().predecessors.len(), deadline)?;
        for predecessor in &newer.store_commit().predecessors {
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
    // Mapping only shrinks. Newly replayed own merges can require additional
    // literal foreign arms, whose entire in-range ancestry must remain intact.
    // Retained arms satisfy prefix closure; an unproven own ancestor does not.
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
        // branch_commits is oldest-first: removing one unproven prefix member
        // invalidates all dependent mappings in this pass, without guessing that
        // a descendant receipt also proves its missing ancestors.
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
    // A foreign object keeps its literal ancestors reachable. An own-line
    // ancestor may still replay onto the new base; treating that own version as
    // a replay pin could prevent the candidate from including the new base.
    let pinned = potential_pins
        .into_iter()
        .filter(|id| !mapping.contains_key(id))
        .collect();
    Ok((pinned, mapping))
}

fn exact_base_successor(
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
        if !newer.store_commit().predecessors.contains(old.id()) {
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
    // A pin only withholds the already-judged answer. Filtering temporal facts
    // before ambiguity would let the pin turn an ambiguous proof into authority.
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

async fn rewrite_hidden(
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

/// The base commit a one-parent commit being replayed records integrating
/// (an `Integrates:` trailer), when the replay's destination holds it and the
/// commit's own parent does not: the second parent it would have had.
fn recorded_integration_parent(
    repo: &dyn jj_lib::repo::Repo,
    old: &Commit,
    parents: &[CommitId],
    destination: &Commit,
    deadline: &Deadline,
) -> Result<Option<Commit>, AdvanceComputeError> {
    let [old_parent] = old.parent_ids() else {
        return Ok(None);
    };
    if parents == old.parent_ids() {
        return Ok(None);
    }
    let mut recorded = Vec::new();
    for id in resolve_recorded_integrations(repo, old.description())? {
        deadline.check()?;
        if repo
            .index()
            .checked_is_ancestor(&id, destination.id())
            .map_err(compute_error)?
            && !repo
                .index()
                .checked_is_ancestor(&id, old_parent)
                .map_err(compute_error)?
        {
            recorded.push(id);
        }
    }
    newest_recorded(repo, &recorded)?
        .map(|id| repo.store().get_commit(&id))
        .transpose()
        .map_err(compute_error)
}

/// Replay a one-parent content merge as the merge it stands for: its own
/// change is taken relative to its parent merged with the base commit it
/// recorded integrating, not to its parent alone. Against the parent alone,
/// the base content it carries reads as its own addition and is applied again
/// onto a destination that already holds it, beside the destination's copy
/// wherever the two sit among different lines. This is the tree jj gives a
/// real two-parent merge rebased the same way.
async fn rewrite_recorded_integration(
    repo: &mut MutableRepo,
    old: &Commit,
    integrated: &Commit,
    parents: Vec<CommitId>,
    deadline: &Deadline,
) -> Result<Commit, AdvanceComputeError> {
    let old_parent = repo
        .store()
        .get_commit(&old.parent_ids()[0])
        .map_err(compute_error)?;
    let stood_for = jj_lib::rewrite::merge_commit_trees(&*repo, &[old_parent, integrated.clone()])
        .await
        .map_err(compute_error)?;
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

/// A commit's tree as a refusal names it: the tree id, or a marker for a
/// conflicted tree, which has no single id.
fn tree_label(commit: &Commit) -> String {
    commit
        .tree_ids()
        .as_resolved()
        .map_or_else(|| "<conflicted>".to_string(), |tree| tree.hex())
}

fn conflict_paths(commit: &Commit) -> Result<Vec<String>, AdvanceComputeError> {
    commit
        .tree()
        .conflicts()
        .map(|(path, value)| {
            value.map_err(compute_error)?;
            Ok(path.as_internal_file_string().to_string())
        })
        .collect()
}

/// `tree` with each of `paths` holding `source`'s value, and a path `source`
/// lacks removed. Every other path keeps `tree`'s value.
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

/// `old` on `parents` holding exactly `tree`. A commit whose parents and tree
/// are both unchanged is `old` itself, so history below the first repaired
/// commit keeps its ids.
async fn write_with_tree(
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

/// The paths among `paths` at which `commit` differs from its first parent:
/// where a repaired commit now changes something itself, as opposed to a
/// conflict it only inherited and its parent's repair already settled.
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

struct ProvenMergeCollapse {
    source: CommitId,
    parent: CommitId,
}

fn prove_merge_collapse(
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

async fn newly_empty(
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
    // The guarded rebase has already integrated every old parent. A collapsed
    // merge with no remaining own change is now a newly empty linear commit.
    if collapsed_merge {
        return Ok(Some(parent.id().clone()));
    }
    let old_parent = repo
        .store()
        .get_commit(&before.parent_ids()[0])
        .map_err(compute_error)?;
    Ok((before.tree_ids() != old_parent.tree_ids()).then(|| parent.id().clone()))
}

async fn heal_branch(
    repo: &mut MutableRepo,
    head: &Commit,
    base: &Commit,
    pinned: &HashSet<CommitId>,
    dropped_ids: &mut HashSet<CommitId>,
    deadline: &Deadline,
    cost: Option<&ReplayCostProbe>,
) -> Result<(Commit, super::AncestryHeal), AdvanceComputeError> {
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
    let refused = |guard: super::HealGuard, healed: Option<&Commit>, paths: Vec<String>| {
        AdvanceComputeError::HealRefused(Box::new(super::ConflictDiagnostic::heal_refused(
            super::HealRefusal {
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
            super::AncestryHeal {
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
                    super::HealGuard::ForeignConflictedHistory {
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
        // Each commit is given the tree it must hold rather than its diff
        // rebased onto a healed parent. That rebase can leave a descendant
        // clean but different: an integrated resolution re-applied over its
        // repaired parent resolves without a conflict, so nothing repairs it,
        // and the commits above it then undo the base's change. Built
        // explicitly, a commit the rebase left clean keeps its exact tree and a
        // flagged one changes only at the paths it carries a conflict on.
        let mut resolved_paths = None;
        let current = if old.has_conflict() {
            let paths = conflict_paths(old)?;
            if paths.is_empty() {
                return Err(refused(
                    super::HealGuard::NoConflictedPaths {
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
                super::HealGuard::RemainsConflicted {
                    commit: old.id().hex(),
                },
                None,
                conflict_paths(&current)?,
            ));
        }
        if let Some(parent) = newly_empty(repo, old, &current, None).await? {
            dropped_ids.insert(old.id().clone());
            dropped_ids.extend(old.store_commit().predecessors.iter().cloned());
            dropped.push(super::emptied::dropped_label(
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
            super::HealGuard::TipTreeChanged,
            Some(&final_head),
            paths.into_iter().map(|(_, path)| path).collect(),
        ));
    }
    // Add provenance only to surviving healed commits, then rebase their
    // branch-owned descendants. Metadata-only rewrites cannot alter the tree.
    let final_commits = branch_commits(repo, final_head.id(), base.id(), deadline, None).await?;
    let healed_report = healed
        .iter()
        .map(|(id, paths)| {
            let commit = repo.store().get_commit(id).map_err(compute_error)?;
            Ok(super::HealedCommit {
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
            let note = super::heal::heal_note(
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
            super::HealGuard::AnnotatedTipTreeChanged,
            Some(&result),
            paths.into_iter().map(|(_, path)| path).collect(),
        ));
    }
    let report = super::AncestryHeal {
        tip: result.id().hex(),
        healed: healed_report,
        dropped,
    };
    note(&|_| {});
    Ok((result, report))
}

// Drop events during healing name hidden intermediate commits. Only original
// source commits absent from both ancestry and exact predecessor evidence become
// accepted-drop evidence; labels and tree equality are never publication proof.
async fn exact_source_drops(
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

const REMOVED_CLAIM_INVARIANT: &str = "[ADVANCE-CLAIM-INVARIANT]";

fn validate_removed_claims(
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

fn accepted_source_claims(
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

async fn changed(
    from: &Commit,
    to: &Commit,
    deadline: &Deadline,
) -> Result<Vec<(String, String)>, AdvanceComputeError> {
    let mut result = Vec::new();
    let mut stream = from.tree().diff_stream(&to.tree(), &EverythingMatcher);
    while let Some(entry) = stream.next().await {
        deadline.check()?;
        let values = entry.values.map_err(compute_error)?;
        let status = if values.before.as_resolved().is_some_and(Option::is_none) {
            "A"
        } else if values.after.as_resolved().is_some_and(Option::is_none) {
            "D"
        } else {
            "M"
        };
        result.push((
            status.to_string(),
            entry.path.as_internal_file_string().to_string(),
        ));
    }
    Ok(result)
}

async fn file_content(
    tree: &MergedTree,
    path: &str,
    deadline: &Deadline,
) -> Result<super::FileContent, String> {
    let path = RepoPathBuf::from_internal_string(path).map_err(|error| error.to_string())?;
    let value = tree
        .path_value(&path)
        .await
        .map_err(|error| error.to_string())?;
    match value.as_resolved() {
        Some(None) => Ok(super::FileContent::Absent),
        Some(Some(TreeValue::File { id, .. })) => {
            let bytes = super::three_way::read_file_bytes(tree.store(), &path, id, || {
                deadline
                    .check()
                    .map_err(|_| "candidate read deadline exhausted".to_string())
            })
            .await?;
            Ok(match String::from_utf8(bytes) {
                Ok(text) => super::FileContent::Text(text),
                Err(_) => super::FileContent::Binary,
            })
        }
        Some(Some(_)) => Ok(super::FileContent::Binary),
        None => Err("path contains a recorded conflict".to_string()),
    }
}

async fn diagnostic(
    snapshot: &BranchAdvanceSnapshot,
    merge_base: Option<&Commit>,
    ours: &Commit,
    base: &Commit,
    candidate: &Commit,
    paths: &[String],
    deadline: &Deadline,
) -> Result<super::ConflictDiagnostic, AdvanceComputeError> {
    // The base the merge was judged against when it was not the graph's: the
    // session and its previews must recompute the same merge.
    let fork = match merge_base {
        Some(merge_base) => Some(merge_base.id().clone()),
        None => crate::best_common_ancestor(snapshot.repo.as_ref(), ours.id(), base.id())
            .map_err(compute_error)?,
    };
    let mut incoming = BTreeMap::new();
    if let Some(fork) = &fork {
        let fork = snapshot
            .repo
            .store()
            .get_commit(fork)
            .map_err(compute_error)?;
        for (status, path) in changed(&fork, base, deadline).await? {
            incoming.insert(path, status);
        }
    }
    for path in paths {
        incoming
            .entry(path.clone())
            .or_insert_with(|| "C".to_string());
    }
    let mut equal = !paths.is_empty();
    for path in paths {
        deadline.check()?;
        let path = RepoPathBuf::from_internal_string(path.clone()).map_err(compute_error)?;
        equal &= ours.tree().path_value(&path).await.map_err(compute_error)?
            == base.tree().path_value(&path).await.map_err(compute_error)?;
    }
    Ok(super::ConflictDiagnostic {
        base: fork.map(|id| id.hex()),
        ours: Some(ours.id().hex()),
        theirs: Some(base.id().hex()),
        conflicted_tip: Some(candidate.id().hex()),
        condition: if equal {
            super::ConflictCondition::BaseDrift
        } else {
            super::ConflictCondition::ContentConflict
        },
        incoming: incoming
            .into_iter()
            .map(|(path, status)| {
                let classification = if paths.contains(&path) {
                    super::IncomingClassification::Conflicting
                } else {
                    super::IncomingClassification::CleanOnRetry
                };
                super::IncomingFile {
                    path,
                    status,
                    classification,
                }
            })
            .collect(),
        scaffolding: None,
        validation: None,
        heal_refusal: None,
    })
}

/// A heal refusal with the replay's own coordinates: `ours` the branch before
/// the replay, `theirs` the base, and every file the base's change carries,
/// which arrives cleanly once the branch lands. When the file set cannot be
/// read in time the refusal still stands on its three-way coordinates, which
/// a later take-committed-tip proof needs.
async fn heal_refusal_diagnostic(
    snapshot: &BranchAdvanceSnapshot,
    ours: &Commit,
    base: &Commit,
    candidate: &Commit,
    refused: super::ConflictDiagnostic,
    deadline: &Deadline,
) -> AdvanceComputeError {
    let mut diagnostic =
        match diagnostic(snapshot, None, ours, base, candidate, &[], deadline).await {
            Ok(diagnostic) => diagnostic,
            Err(error) => {
                log::warn!(
                    "the heal refusal for `{}` keeps only its own coordinates: {error}",
                    snapshot.coordinate.branch
                );
                super::ConflictDiagnostic {
                    base: crate::best_common_ancestor(snapshot.repo.as_ref(), ours.id(), base.id())
                        .ok()
                        .flatten()
                        .map(|fork| fork.hex()),
                    ours: Some(ours.id().hex()),
                    theirs: Some(base.id().hex()),
                    ..super::ConflictDiagnostic::default()
                }
            }
        };
    diagnostic.condition = super::ConflictCondition::HealRefused;
    diagnostic.conflicted_tip = refused.conflicted_tip;
    diagnostic.heal_refusal = refused.heal_refusal;
    AdvanceComputeError::HealRefused(Box::new(diagnostic))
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

async fn candidate_parse_failures(
    ours: &Commit,
    base: &Commit,
    candidate: &Commit,
    paths: &[String],
    deadline: &Deadline,
) -> Result<Vec<super::ParseFailure>, AdvanceComputeError> {
    let mut contents = HashMap::new();
    for commit in [ours, base, candidate] {
        for path in paths {
            deadline.check()?;
            contents.insert(
                (commit.id().hex(), path.clone()),
                file_content(&commit.tree(), path, deadline).await,
            );
        }
    }
    deadline.check()?;
    Ok(super::landing_gate::introduced_parse_failures_with(
        &candidate.id().hex(),
        &[&ours.id().hex(), &base.id().hex()],
        paths,
        |revision, path| {
            contents
                .get(&(revision.to_string(), path.to_string()))
                .cloned()
                .unwrap_or_else(|| Err("unreadable candidate path".to_string()))
        },
    ))
}

async fn compute_candidate(
    jj: &super::JjEnv,
    snapshot: &BranchAdvanceSnapshot,
    resolution: Option<&super::ResolutionCarry>,
    declared: Option<&DeclaredMergeEdits>,
    deadline: &Deadline,
) -> Result<
    (
        Commit,
        super::AncestryHeal,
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
    if resolution.is_some_and(|carry| carry.expected_pre_tip != snapshot.coordinate.head) {
        return Err(AdvanceComputeError::CoordinatesChanged);
    }
    // Ask jj's configured immutable policy at the captured operation, never at
    // the live operation head. This read cannot auto-reconcile concurrent ops.
    let needs_rebase = !repo
        .index()
        .checked_is_ancestor(base.id(), ours.id())
        .map_err(compute_error)?
        && !repo
            .index()
            .checked_is_ancestor(ours.id(), base.id())
            .map_err(compute_error)?;
    let commits = branch_commits(repo.as_ref(), ours.id(), base.id(), deadline, None).await?;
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
    let range = format!("({}..{})", base.id().hex(), ours.id().hex());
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
                super::reached_step("advance: before hidden rewrite");
                snapshot.note(|observed| observed.rebase_ms = Some(elapsed_ms(rebase_started)));
                deadline.check()?;
                let mut parents = Vec::new();
                for parent in old.parent_ids() {
                    let mut parent = mapping
                        .get(parent)
                        .cloned()
                        .unwrap_or_else(|| base.id().clone());
                    // A proven landed prefix is already supplied by the whole
                    // base, including its later commits, not just its successor.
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
                // Healing can absorb a resolution-only commit into its older
                // conflicted parent (a different change ID). When the old clean
                // tree is exactly the base and its sole parent was mapped, that
                // resolution is newly empty. Do not replay conflict bookkeeping
                // as a fresh patch. Originally empty commits are still retained.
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
                    replay_dropped.push(super::emptied::dropped_label(
                        &old.id().hex(),
                        old.description().lines().next().unwrap_or(""),
                    ));
                    candidate = base.clone();
                    mapping.insert(old.id().clone(), base.id().clone());
                    continue;
                }
                let current = match recorded_integration_parent(
                    transaction.repo(),
                    old,
                    &parents,
                    &base,
                    deadline,
                )? {
                    Some(integrated) => {
                        rewrite_recorded_integration(
                            transaction.repo_mut(),
                            old,
                            &integrated,
                            parents,
                            deadline,
                        )
                        .await?
                    }
                    None => rewrite_hidden(transaction.repo_mut(), old, parents, deadline).await?,
                };
                deadline.reached_step("advance: hidden commit written");
                deadline.check()?;
                candidate = if let Some(parent) =
                    newly_empty(transaction.repo(), old, &current, collapse.as_ref()).await?
                {
                    dropped_ids.insert(old.id().clone());
                    replay_dropped.push(super::emptied::dropped_label(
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
                    super::CarriedContent::FromTip => {
                        ours.tree().path_value(&path).await.map_err(compute_error)?
                    }
                    super::CarriedContent::Text(text) => {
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
            // Regenerable paths are settled by taking a side below, never by
            // a declared merge, so the plan covers exactly the rest.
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
    // Reuse the merge parse-blame policy with an unpublished object reader.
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
        refusal.condition = super::ConflictCondition::Unparseable;
        refusal.validation = Some(super::ValidationRefusal {
            commit: candidate.id().hex(),
            failures,
        });
        return Err(AdvanceComputeError::Conflict(Box::new(refusal)));
    }
    let backing = super::export::resolve_backing_checkout(&snapshot.store)
        .ok_or_else(|| compute_error("detached advance has no backing Git repository"))?;
    let bounded_jj = deadline.scope(jj);
    let entries = super::export::root_conflict_scaffolding(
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
        refusal.condition = super::ConflictCondition::ContentConflict;
        refusal.scaffolding = Some(super::ScaffoldingRefusal {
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
    // Replay/heal decisions retain their actual-drop set. Only the accepted
    // candidate's emitted evidence also retains its exact proven base mappings.
    let dropped_commit_ids = accepted_source_claims(actual_drops, &proven_base_versions, deadline)?;
    validate_removed_claims(transaction.repo(), &head, &dropped_commit_ids, deadline)?;
    deadline.check()?;
    snapshot.note(|observed| observed.phase = Some(ComputePhase::Done));
    Ok((head, healing, dropped_commit_ids, stale))
}

/// A successful local installation, with export failure kept distinct from
/// durable acceptance. A failed export must be recovered, never retried as a
/// second replay or reported as a fully published branch.
#[derive(Debug)]
pub struct InstalledBranchAdvance {
    pub coordinate: AdvanceCoordinate,
    pub head: String,
    pub tree: String,
    pub export: Result<(), String>,
    pub healing: super::AncestryHeal,
    pub dropped_commit_ids: Vec<String>,
    pub accepted_operation: Option<String>,
    /// What the export's budgeted transaction could not verify (a killed
    /// writer not proven gone). Its environment ends with this call, so the
    /// caller, still holding the store guard, persists these as a fence.
    pub recoveries: Vec<super::RecoveryCoordinates>,
}

/// Durable jj acceptance before backing-Git export. The candidate's object
/// lease remains held while the caller records acceptance under its store lock.
pub struct LocallyInstalledBranchAdvance {
    pub coordinate: AdvanceCoordinate,
    pub head: String,
    pub tree: String,
    pub healing: super::AncestryHeal,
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

/// Install only the candidate's branch into a freshly loaded transaction.
///
/// The caller MUST hold the canonical store writer lock through this function
/// and independently revalidate the declared base relationship under that lock.
/// There is no network I/O here. No operation or view from computation is
/// published; unrelated branch, workspace and remote updates survive.
pub fn install_branch_advance_exported(
    jj: &super::JjEnv,
    candidate: BranchAdvanceCandidate,
) -> Result<InstalledBranchAdvance, AdvanceInstallError> {
    install_branch_advance_local(jj, candidate)
        .map(|local| export_installed_branch_advance(jj, local))
}

pub(super) fn install_legacy_replay(
    jj: &super::JjEnv,
    candidate: BranchAdvanceCandidate,
) -> Result<InstalledBranchAdvance, AdvanceInstallError> {
    install_branch_advance_local(jj, candidate).map(|local| export_installed(jj, local, true))
}

/// Accept a detached candidate locally, without exporting any Git ref.
/// The caller holds the canonical writer lock and revalidates the relationship.
/// Record a durable acceptance witness before calling the export half.
pub fn install_branch_advance_local(
    _jj: &super::JjEnv,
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
        // Indexing is ephemeral even for an unchanged head. It validates the
        // base-inclusion invariant; only a changed branch commits this transaction.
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
            // A fresh-identity squash retains the old graph without inspecting
            // or changing riders. Maintenance can reclaim unowned residue later.
            // The only publication point. All expensive candidate work happened
            // before this fresh transaction, not in a previously captured view.
            super::reached_step("advance: before install commit");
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

/// Complete verified export after the caller has durably recorded acceptance.
/// The caller must retain the same canonical writer guard across both halves.
pub fn export_installed_branch_advance(
    jj: &super::JjEnv,
    local: LocallyInstalledBranchAdvance,
) -> InstalledBranchAdvance {
    export_installed(jj, local, false)
}

fn export_installed(
    jj: &super::JjEnv,
    local: LocallyInstalledBranchAdvance,
    legacy: bool,
) -> InstalledBranchAdvance {
    let candidate = &local.candidate;
    let snapshot = &candidate.snapshot;
    // The lease remains alive through verified export and all its repair
    // paths, even if the candidate expires after durable jj acceptance.
    super::reached_step("rebase: before export");
    let export_env = if legacy {
        jj.clone()
    } else {
        Deadline::at(candidate.expires_at).scope(jj).cleanup_env()
    };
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
    // A legacy export ran in the caller's own environment, whose ledger the
    // caller drains itself.
    let recoveries = if legacy {
        Vec::new()
    } else {
        export_env.take_recoveries()
    };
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

/// Re-export one already accepted exact head, including after process restart.
/// The caller MUST hold the canonical writer lock through the check and export.
/// This neither replays nor grants authority to a pending acceptance record.
pub fn export_accepted_branch(
    jj: &super::JjEnv,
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
    super::export::export_bookmark_advance(
        jj,
        store,
        true,
        branch,
        "export accepted branch advance",
    )
}

fn normal_target(repo: &ReadonlyRepo, branch: &str) -> Result<CommitId, String> {
    repo.view()
        .get_local_bookmark(RefName::new(branch))
        .as_normal()
        .cloned()
        .ok_or_else(|| format!("advance bookmark `{branch}` is missing or conflicted"))
}

/// Where a branch's base stands: the local bookmark, or for a read-only
/// upstream base (`<branch>@upstream`) the store's existing untracked remote
/// bookmark, read as it is. Only the branch ever moves; the base is read.
fn base_target(repo: &ReadonlyRepo, base_branch: &str) -> Result<CommitId, String> {
    let Some(upstream) = cairn_common::upstream_base::UpstreamBase::parse(base_branch) else {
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

fn block_on<T>(future: impl std::future::Future<Output = Result<T, String>>) -> Result<T, String> {
    // Local jj futures need no Tokio reactor. A blocking worker may still carry
    // an entered Tokio handle, where starting another Runtime would panic.
    futures::executor::block_on(future)
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::jj::testing::*;
    use crate::jj::*;
    use jj_lib::op_store::RefTarget;
    use std::time::SystemTime;
    use tempfile::TempDir;

    async fn fixture_commit(
        repo: &mut MutableRepo,
        parent: &Commit,
        path: &str,
        content: &str,
    ) -> Commit {
        let path = RepoPathBuf::from_internal_string(path).unwrap();
        let mut reader = futures::io::Cursor::new(content.as_bytes());
        let id = repo.store().write_file(&path, &mut reader).await.unwrap();
        let mut tree = MergedTreeBuilder::new(parent.tree());
        tree.set_or_remove(
            path,
            Merge::resolved(Some(TreeValue::File {
                id,
                executable: false,
                copy_id: CopyId::placeholder(),
            })),
        );
        let tree = tree.write_tree().await.unwrap();
        repo.new_commit(vec![parent.id().clone()], tree)
            .set_description(content)
            .detach()
            .write_hidden()
            .await
            .unwrap()
    }

    // Production entry points drive their own executor; async fixture setup must
    // cross a thread boundary before calling those synchronous APIs.
    fn quota_sync<T: Send>(work: impl FnOnce() -> T + Send) -> T {
        std::thread::scope(|scope| scope.spawn(work).join().unwrap())
    }

    #[test]
    fn independent_receipt_scan_budget_refuses_aggregate_exhaustion() {
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
        let mut scan = ReceiptScanBudget::default();
        for _ in 0..65_536 {
            scan.record(0, &deadline).unwrap();
        }
        assert_eq!((scan.commits, scan.edges), (0, 0));
        for _ in 0..65_536 {
            scan.record(1, &deadline).unwrap();
        }
        assert!(matches!(
            scan.record(1, &deadline),
            Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::ReceiptScanCommits,
                limit: 65_536
            })
        ));
        let mut scan = ReceiptScanBudget::default();
        for _ in 0..32 {
            scan.record(SQUASH_RECEIPT_LIMIT, &deadline).unwrap();
        }
        assert_eq!(scan.edges, 1_048_576);
        assert!(matches!(
            scan.record(1, &deadline),
            Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::ReceiptScanEdges,
                limit: 1_048_576
            })
        ));
        assert!(matches!(
            ReceiptScanBudget::default().record(1, &Deadline::at(Instant::now())),
            Err(AdvanceComputeError::TimedOut)
        ));
    }

    #[test]
    #[serial_test::serial(jj)]
    #[ignore = "manual backend quota acceptance; keeps large object workload out of review budget"]
    fn independent_receipt_boundaries_preserve_unknowns_without_installation() {
        let fixture = ReplayFixture::new(false).expect("bundled jj required for quota acceptance");
        let mut snapshot = fixture.snapshot();
        let original_head = snapshot.coordinate.head.clone();
        let bookmarks = snapshot
            .repo
            .view()
            .local_bookmarks()
            .map(|(name, target)| (name.as_str().to_owned(), target.clone()))
            .collect::<std::collections::BTreeMap<_, _>>();
        futures::executor::block_on(async {
            let base = snapshot
                .repo
                .store()
                .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
                .unwrap();
            let deadline = Deadline::at(Instant::now() + Duration::from_secs(120));
            let unknown = (1..=RECEIPT_CAPACITY + 1)
                .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
                .collect::<Vec<_>>();
            assert!(matches!(
                snapshot.repo.store().get_commit(&unknown[0]),
                Err(jj_lib::backend::BackendError::ObjectNotFound { .. })
            ));
            let mut tx = snapshot.repo.start_transaction();
            let structural = tx
                .repo_mut()
                .new_commit(vec![base.id().clone()], base.tree())
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let mut receipts = unknown[..REWRITE_RECEIPT_LIMIT - 1].to_vec();
            receipts.extend([structural.id().clone(), structural.id().clone()]);
            let maximum = tx
                .repo_mut()
                .new_commit(vec![base.id().clone()], base.tree())
                .set_predecessors(receipts)
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let mut temporal = maximum.clone();
            let mut versions = vec![maximum.id().clone()];
            for number in 0..TEMPORAL_PREDECESSOR_LIMIT + 5 {
                temporal = tx
                    .repo_mut()
                    .rewrite_commit(&temporal)
                    .set_predecessors(Vec::new())
                    .set_description(format!("temporal {number}"))
                    .detach()
                    .write_hidden()
                    .await
                    .unwrap();
                versions.push(temporal.id().clone());
            }
            versions.reverse();
            let mut combined = maximum.store_commit().predecessors.clone();
            combined.extend(versions);
            let temporal = tx
                .repo_mut()
                .rewrite_commit(&temporal)
                .set_predecessors(combined)
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let mixed = rewrite_predecessors(&temporal, &deadline).unwrap();
            assert_eq!(
                mixed.len(),
                REWRITE_RECEIPT_LIMIT + TEMPORAL_PREDECESSOR_LIMIT
            );
            assert!(mixed.contains(structural.id()));
            assert!(mixed.contains(&unknown[REWRITE_RECEIPT_LIMIT - 2]));
            assert!(
                !mixed.contains(maximum.id()),
                "only positively classified temporal evidence expires"
            );
            let retained = rewrite_predecessors(&maximum, &deadline).unwrap();
            assert_eq!(retained.len(), REWRITE_RECEIPT_LIMIT + 1);
            assert!(retained.contains(structural.id()));
            assert!(retained.contains(&unknown[REWRITE_RECEIPT_LIMIT - 2]));
            assert_eq!(retained.last(), Some(maximum.id()));
            let overflow = tx
                .repo_mut()
                .rewrite_commit(&maximum)
                .set_predecessors(unknown[..REWRITE_RECEIPT_LIMIT + 1].to_vec())
                .detach()
                .write_hidden()
                .await
                .unwrap();
            assert!(matches!(
                rewrite_predecessors(&overflow, &deadline),
                Err(AdvanceComputeError::EvidenceLimit {
                    domain: EvidenceDomain::RewriteReceipts,
                    limit: REWRITE_RECEIPT_LIMIT
                })
            ));
            assert!(matches!(
                rewrite_predecessors(&maximum, &Deadline::at(Instant::now())),
                Err(AdvanceComputeError::TimedOut)
            ));
            let malformed = tx
                .repo_mut()
                .rewrite_commit(&maximum)
                .set_predecessors(vec![CommitId::try_from_hex("abcd").unwrap()])
                .detach()
                .write_hidden()
                .await
                .unwrap();
            assert!(matches!(
                rewrite_predecessors(&malformed, &deadline),
                Err(AdvanceComputeError::UnknownEvidence { .. })
            ));
            for (count, succeeds) in [
                (SQUASH_RECEIPT_LIMIT - 1, true),
                (SQUASH_RECEIPT_LIMIT, false),
            ] {
                let mut inherited = unknown[..count].to_vec();
                inherited.extend([base.id().clone(), base.id().clone(), unknown[0].clone()]);
                let source = tx
                    .repo_mut()
                    .new_commit(vec![base.id().clone()], base.tree())
                    .set_predecessors(inherited)
                    .set_description(format!("boundary {count}"))
                    .detach()
                    .write_hidden()
                    .await
                    .unwrap();
                tx.repo_mut().add_head(&source).await.unwrap();
                snapshot.repo = tx.commit("seed bounded receipts").await.unwrap();
                snapshot.coordinate.head = source.id().hex();
                let mut captured = quota_sync(|| fixture.snapshot());
                captured.repo = snapshot.repo.clone();
                captured.coordinate = snapshot.coordinate.clone();
                let result = quota_sync(|| {
                    compute_branch_squash(
                        &fixture.jj,
                        captured,
                        "bounded",
                        Duration::from_secs(120),
                    )
                });
                if succeeds {
                    let (candidate, _) = result.unwrap();
                    let actual = &candidate.head.store_commit().predecessors;
                    assert_eq!(actual.len(), SQUASH_RECEIPT_LIMIT);
                    assert!(actual.contains(source.id()));
                    assert!(!actual.contains(base.id()));
                    assert_eq!(candidate.head.parent_ids(), &[base.id().clone()]);
                    assert_eq!(candidate.head.tree_ids(), source.tree_ids());
                    assert!(candidate.dropped_commit_ids().is_empty());
                } else {
                    assert!(matches!(
                        result,
                        Err(AdvanceComputeError::EvidenceLimit {
                            domain: EvidenceDomain::SquashReceipts,
                            limit: SQUASH_RECEIPT_LIMIT
                        })
                    ));
                }
                tx = snapshot.repo.start_transaction();
            }
            let source = tx
                .repo_mut()
                .new_commit(vec![base.id().clone()], base.tree())
                .set_predecessors(vec![CommitId::try_from_hex("abcd").unwrap()])
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&source).await.unwrap();
            let mut captured = quota_sync(|| fixture.snapshot());
            captured.repo = tx.commit("seed malformed receipt").await.unwrap();
            captured.coordinate.head = source.id().hex();
            captured.coordinate.base = base.id().hex();
            assert!(matches!(
                quota_sync(|| compute_branch_squash(
                    &fixture.jj,
                    captured,
                    "malformed",
                    Duration::from_secs(120)
                )),
                Err(AdvanceComputeError::UnknownEvidence { .. })
            ));
        });
        let after = fixture.snapshot();
        assert_eq!(
            after
                .repo
                .view()
                .local_bookmarks()
                .map(|(name, target)| (name.as_str().to_owned(), target.clone()))
                .collect::<std::collections::BTreeMap<_, _>>(),
            bookmarks
        );
        assert_eq!(after.coordinate.head, original_head);
    }

    #[test]
    #[serial_test::serial(jj)]
    #[ignore = "manual backend quota acceptance; keeps large object workload out of review budget"]
    fn independent_source_history_limit_is_not_the_receipt_capacity() {
        let fixture = ReplayFixture::new(false).expect("bundled jj required for quota acceptance");
        let snapshot = fixture.snapshot();
        futures::executor::block_on(async {
            let base = snapshot
                .repo
                .store()
                .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
                .unwrap();
            let mut tx = snapshot.repo.start_transaction();
            let mut tip = base.clone();
            let deadline = Deadline::at(Instant::now() + Duration::from_secs(120));
            for number in 1..=SOURCE_HISTORY_LIMIT + 1 {
                tip = tx
                    .repo_mut()
                    .new_commit(vec![tip.id().clone()], base.tree())
                    .set_description(format!("source {number}"))
                    .detach()
                    .write_hidden()
                    .await
                    .unwrap();
                if number == SOURCE_HISTORY_LIMIT {
                    tx.repo_mut().add_head(&tip).await.unwrap();
                    assert_eq!(
                        branch_commits(
                            tx.repo(),
                            tip.id(),
                            base.id(),
                            &deadline,
                            Some(SOURCE_HISTORY_LIMIT)
                        )
                        .await
                        .unwrap()
                        .len(),
                        SOURCE_HISTORY_LIMIT
                    );
                }
            }
            tx.repo_mut().add_head(&tip).await.unwrap();
            assert!(matches!(
                branch_commits(
                    tx.repo(),
                    tip.id(),
                    base.id(),
                    &deadline,
                    Some(SOURCE_HISTORY_LIMIT)
                )
                .await,
                Err(AdvanceComputeError::EvidenceLimit {
                    domain: EvidenceDomain::SourceHistory,
                    limit: SOURCE_HISTORY_LIMIT
                })
            ));
            assert!(matches!(
                branch_commits(
                    tx.repo(),
                    tip.id(),
                    base.id(),
                    &Deadline::at(Instant::now()),
                    Some(SOURCE_HISTORY_LIMIT)
                )
                .await,
                Err(AdvanceComputeError::TimedOut)
            ));
        });
        assert_eq!(fixture.snapshot().coordinate, snapshot.coordinate);
    }

    #[test]
    #[serial_test::serial(jj)]
    #[ignore = "manual aggregate evidence acceptance; million-edge scan"]
    fn independent_aggregate_receipt_scan_never_returns_partial_mapping() {
        let fixture = ReplayFixture::new(false).expect("bundled jj required for quota acceptance");
        let mut snapshot = fixture.snapshot();
        let bookmarks = snapshot
            .repo
            .view()
            .local_bookmarks()
            .map(|(name, target)| (name.as_str().to_owned(), target.clone()))
            .collect::<std::collections::BTreeMap<_, _>>();
        futures::executor::block_on(async {
            let old = snapshot
                .repo
                .store()
                .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
                .unwrap();
            let base = snapshot
                .repo
                .store()
                .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
                .unwrap();
            let mut tx = snapshot.repo.start_transaction();
            let unknown = (1..SQUASH_RECEIPT_LIMIT)
                .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
                .collect::<Vec<_>>();
            let deadline = Deadline::at(Instant::now() + Duration::from_secs(120));
            let decoy = tx
                .repo_mut()
                .rewrite_commit(&old)
                .set_parents(vec![base.id().clone()])
                .set_predecessors(unknown.clone())
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&decoy).await.unwrap();
            assert!(
                exact_base_successor(
                    tx.repo(),
                    &old,
                    &decoy,
                    &HashSet::from([decoy.id().clone()]),
                    true,
                    &deadline
                )
                .unwrap()
                .is_none(),
                "same identity plus retained unknown IDs does not invent an exact edge"
            );
            let mut tip = base.clone();
            let mut receipts = unknown;
            receipts.push(old.id().clone());
            for number in 0..33 {
                tip = tx
                    .repo_mut()
                    .new_commit(vec![tip.id().clone()], base.tree())
                    .set_predecessors(receipts.clone())
                    .set_description(format!("aggregate receipt {number}"))
                    .detach()
                    .write_hidden()
                    .await
                    .unwrap();
            }
            tx.repo_mut().add_head(&tip).await.unwrap();
            snapshot.repo = tx.commit("seed aggregate evidence").await.unwrap();
            snapshot.coordinate.base = tip.id().hex();
            let commits =
                branch_commits(snapshot.repo.as_ref(), old.id(), tip.id(), &deadline, None)
                    .await
                    .unwrap();
            assert!(matches!(
                replay_boundaries(&snapshot, &commits, &old, &tip, &deadline).await,
                Err(AdvanceComputeError::EvidenceLimit {
                    domain: EvidenceDomain::ReceiptScanEdges,
                    limit: 1_048_576
                })
            ));
            assert!(matches!(
                quota_sync(|| compute_branch_advance(
                    &fixture.jj,
                    snapshot,
                    None,
                    Duration::from_secs(120)
                )),
                Err(AdvanceComputeError::EvidenceLimit {
                    domain: EvidenceDomain::ReceiptScanEdges,
                    limit: 1_048_576
                })
            ));
        });
        let after = fixture.snapshot();
        assert_eq!(
            after
                .repo
                .view()
                .local_bookmarks()
                .map(|(name, target)| (name.as_str().to_owned(), target.clone()))
                .collect::<std::collections::BTreeMap<_, _>>(),
            bookmarks
        );
    }

    #[test]
    fn accepted_source_claims_are_exact_sorted_complete_or_typed_refusal() {
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
        let proven = (1..=ACCEPTED_SOURCE_CLAIM_LIMIT)
            .map(|number| CommitId::try_from_hex(format!("{number:040x}")).unwrap())
            .collect::<HashSet<_>>();
        let first = format!("{:040x}", 1);
        let claims = accepted_source_claims(vec![first.clone()], &proven, &deadline).unwrap();
        assert_eq!(claims.len(), ACCEPTED_SOURCE_CLAIM_LIMIT);
        assert_eq!(claims.first(), Some(&first));
        assert!(claims.windows(2).all(|pair| pair[0] < pair[1]));
        let overflow = format!("{:040x}", ACCEPTED_SOURCE_CLAIM_LIMIT + 1);
        assert!(matches!(
            accepted_source_claims(vec![overflow], &proven, &deadline),
            Err(AdvanceComputeError::EvidenceLimit {
                domain: EvidenceDomain::AcceptedClaims,
                limit: ACCEPTED_SOURCE_CLAIM_LIMIT
            })
        ));
        assert!(matches!(
            accepted_source_claims(Vec::new(), &proven, &Deadline::at(Instant::now())),
            Err(AdvanceComputeError::TimedOut)
        ));
    }

    #[test]
    #[serial_test::serial(jj)]
    fn removed_claim_guard_checks_both_actual_drops_and_proven_mappings() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let snapshot = fixture.snapshot();
        let head = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
            .unwrap();
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
        for claims in [
            accepted_source_claims(vec![head.id().hex()], &HashSet::new(), &deadline).unwrap(),
            accepted_source_claims(
                Vec::new(),
                &HashSet::from([head.parent_ids()[0].clone()]),
                &deadline,
            )
            .unwrap(),
        ] {
            assert!(
                matches!(validate_removed_claims(snapshot.repo.as_ref(), &head, &claims, &deadline),
                Err(AdvanceComputeError::Repository(ref message)) if message.starts_with(REMOVED_CLAIM_INVARIANT))
            );
        }
        assert!(matches!(
            validate_removed_claims(
                snapshot.repo.as_ref(),
                &head,
                &[head.id().hex()[..12].to_string()],
                &deadline
            ),
            Err(AdvanceComputeError::UnknownEvidence { .. })
        ));
    }

    #[test]
    #[serial_test::serial(jj)]
    fn branch_only_squash_refuses_stale_source_and_expired_entry_without_writes() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let snapshot = fixture.snapshot();
        let source = snapshot.coordinate.head.clone();
        let base = snapshot.coordinate.base.clone();
        let before = operation_id(&fixture.jj, &fixture.store).unwrap();
        assert!(matches!(
            squash_branch_onto(
                &fixture.jj,
                &fixture.store,
                "feature",
                &base,
                &base,
                "stale"
            ),
            Err(SquashError::CoordinatesChanged)
        ));
        assert!(matches!(
            squash_branch_onto(
                &fixture.jj.with_operation_budget(Duration::ZERO),
                &fixture.store,
                "feature",
                &source,
                &base,
                "expired"
            ),
            Err(SquashError::TimedOut)
        ));
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
            source
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_pin_can_only_withhold_an_exact_base_successor() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let old = repo
                .store()
                .get_commit(&normal_target(&repo, "feature").unwrap())
                .unwrap();
            let mut tx = repo.start_transaction();
            let temporal = tx
                .repo_mut()
                .rewrite_commit(&old)
                .set_predecessors(vec![old.id().clone()])
                .set_description("temporal proof")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let structural = tx
                .repo_mut()
                .new_commit(old.parent_ids().to_vec(), old.tree())
                .set_predecessors(vec![old.id().clone()])
                .set_description("structural proof")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let base = tx
                .repo_mut()
                .new_commit(
                    vec![temporal.id().clone(), structural.id().clone()],
                    old.tree(),
                )
                .set_description("base containing incomparable proofs")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&base).await.unwrap();
            let deadline = Deadline::at(Instant::now() + Duration::from_secs(30));
            for mask in 0..4 {
                let mut targets = HashSet::new();
                if mask & 1 != 0 {
                    targets.insert(temporal.id().clone());
                }
                if mask & 2 != 0 {
                    targets.insert(structural.id().clone());
                }
                let unpinned =
                    exact_base_successor(tx.repo(), &old, &base, &targets, true, &deadline)
                        .unwrap();
                let pinned =
                    exact_base_successor(tx.repo(), &old, &base, &targets, false, &deadline)
                        .unwrap();
                assert!(
                    pinned.is_none() || pinned == unpinned,
                    "a pin cannot resolve ambiguity or add authority"
                );
                match mask {
                    0 | 3 => {
                        assert!(unpinned.is_none());
                        assert!(pinned.is_none());
                    }
                    1 => {
                        assert_eq!(unpinned, Some(temporal.id().clone()));
                        assert!(pinned.is_none());
                    }
                    2 => {
                        assert_eq!(unpinned, Some(structural.id().clone()));
                        assert_eq!(pinned, unpinned);
                    }
                    _ => unreachable!(),
                }
            }
        });
    }

    #[test]
    #[serial_test::serial(jj)]
    fn branch_only_squash_receipts_keep_foreign_reverts_but_never_absorb_an_amendment() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let (base, source, foreign, foreign_owner) = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let base = repo
                .store()
                .get_commit(&normal_target(&repo, "main").unwrap())
                .unwrap();
            let mut tx = repo.start_transaction();
            let foreign =
                fixture_commit(tx.repo_mut(), &base, "foreign.txt", "old foreign effect\n").await;
            let owner = fixture_commit(
                tx.repo_mut(),
                &foreign,
                "foreign-owner.txt",
                "new owner delta\n",
            )
            .await;
            let ours = fixture_commit(tx.repo_mut(), &base, "source.txt", "source delta\n").await;
            let combined =
                fixture_commit(tx.repo_mut(), &ours, "foreign.txt", "old foreign effect\n").await;
            let merged = tx
                .repo_mut()
                .new_commit(
                    vec![ours.id().clone(), foreign.id().clone()],
                    combined.tree(),
                )
                .set_description("merge exact foreign identity")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let mut tree = MergedTreeBuilder::new(merged.tree());
            tree.set_or_remove(
                RepoPathBuf::from_internal_string("foreign.txt").unwrap(),
                Merge::resolved(None),
            );
            let tree = tree.write_tree().await.unwrap();
            let source = tx
                .repo_mut()
                .new_commit(vec![merged.id().clone()], tree)
                .set_description("revert foreign effect")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            for (name, commit) in [("feature", &source), ("foreign-owner", &owner)] {
                tx.repo_mut().add_head(commit).await.unwrap();
                tx.repo_mut().set_local_bookmark_target(
                    RefName::new(name),
                    RefTarget::normal(commit.id().clone()),
                );
            }
            tx.repo_mut().set_remote_bookmark(
                RefName::new("feature")
                    .to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
                jj_lib::op_store::RemoteRef {
                    target: RefTarget::normal(source.id().clone()),
                    state: jj_lib::op_store::RemoteRefState::Tracked,
                },
            );
            tx.commit("seed source merge and later revert with an independent owner")
                .await
                .unwrap();
            (base, source, foreign, owner)
        });
        let report = squash_branch_onto(
            &fixture.jj,
            &fixture.store,
            "feature",
            &source.id().hex(),
            &base.id().hex(),
            "land net source tree",
        )
        .unwrap();
        origin_copy_is_superseded_with_accepted(
            &fixture.jj,
            &fixture.store,
            "feature",
            &report.squashed_commit,
            &source.id().hex(),
            &[],
            Duration::from_secs(60),
        )
        .unwrap();
        let snapshot = capture_branch_advance(&fixture.store, "foreign-owner", "feature").unwrap();
        let candidate =
            compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(60)).unwrap();
        assert_eq!(candidate.dropped_commit_ids(), &[foreign.id().hex()]);
        assert_eq!(candidate.head.change_id(), foreign_owner.change_id());
        let path = RepoPathBuf::from_internal_string("foreign.txt").unwrap();
        assert!(
            futures::executor::block_on(candidate.head.tree().path_value(&path))
                .unwrap()
                .as_resolved()
                .is_some_and(Option::is_none)
        );
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{}:foreign-owner.txt", candidate.head())]
            ),
            "new owner delta"
        );
        let foreign_candidate = candidate;
        let amended = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let mut tx = repo.start_transaction();
            let tree =
                fixture_commit(tx.repo_mut(), &base, "foreign.txt", "new owner amendment\n").await;
            let amended = tx
                .repo_mut()
                .rewrite_commit(&foreign)
                .set_predecessors(vec![foreign.id().clone()])
                .set_tree(tree.tree())
                .set_description("amend old foreign identity")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&amended).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("amended-owner"),
                RefTarget::normal(amended.id().clone()),
            );
            tx.commit("owner authors a new version absent from the squash receipt")
                .await
                .unwrap();
            amended
        });
        let snapshot = capture_branch_advance(&fixture.store, "amended-owner", "feature").unwrap();
        let candidate =
            compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(60)).unwrap();
        assert_eq!(candidate.head.change_id(), amended.change_id());
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{}:foreign.txt", candidate.head())]
            ),
            "new owner amendment"
        );
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "foreign-owner").unwrap(),
            foreign_owner.id().hex()
        );
        futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let mut tx = repo.start_transaction();
            let own = fixture_commit(
                tx.repo_mut(),
                &source,
                "child.txt",
                "child-owned merge work\n",
            )
            .await;
            let child = tx
                .repo_mut()
                .new_commit(vec![own.id().clone(), foreign.id().clone()], own.tree())
                .set_description("child retains foreign merge arm")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&child).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("source-child"),
                RefTarget::normal(child.id().clone()),
            );
            tx.repo_mut().set_remote_bookmark(
                RefName::new("feature")
                    .to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
                jj_lib::op_store::RemoteRef {
                    target: RefTarget::normal(amended.id().clone()),
                    state: jj_lib::op_store::RemoteRefState::Tracked,
                },
            );
            tx.commit("retain a foreign arm and observe outside origin amendment")
                .await
                .unwrap();
        });
        let snapshot = capture_branch_advance(&fixture.store, "source-child", "feature").unwrap();
        futures::executor::block_on(async {
            let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
            let head = snapshot
                .repo
                .store()
                .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
                .unwrap();
            let base = snapshot
                .repo
                .store()
                .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
                .unwrap();
            let commits = branch_commits(
                snapshot.repo.as_ref(),
                head.id(),
                base.id(),
                &deadline,
                None,
            )
            .await
            .unwrap();
            let (pinned, mapping) = replay_boundaries(&snapshot, &commits, &head, &base, &deadline)
                .await
                .unwrap();
            assert!(!pinned.contains(foreign.id()));
            assert!(
                mapping.contains_key(foreign.id()),
                "the exact receipt governs this merge parent"
            );
        });
        let error = origin_copy_is_superseded_with_accepted(
            &fixture.jj,
            &fixture.store,
            "feature",
            &report.squashed_commit,
            &amended.id().hex(),
            &[],
            Duration::from_secs(60),
        )
        .unwrap_err();
        let AdvanceComputeError::UnaccountedRemoteCommits { commits } = error else {
            panic!("outside owner amendment must have a named refusal: {error}");
        };
        assert!(commits.contains(&amended.id().hex()));

        // The child's publication is proven by L's structural receipts and
        // the rewritten child's own predecessor. Accepted mappings retain proof
        // when the bounded ancestry walk cannot reach L.
        let origin = TempDir::new().unwrap();
        git(origin.path(), &["init", "--bare", "-q", "-b", "main"]);
        git(
            fixture.project.path(),
            &["remote", "add", "origin", origin.path().to_str().unwrap()],
        );
        git(
            fixture.project.path(),
            &[
                "push",
                "--quiet",
                "origin",
                &format!("{}:refs/heads/foreign-owner", foreign_owner.id().hex()),
            ],
        );
        futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let mut tx = repo.start_transaction();
            tx.repo_mut().set_remote_bookmark(
                RefName::new("foreign-owner")
                    .to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
                jj_lib::op_store::RemoteRef {
                    target: RefTarget::normal(foreign_owner.id().clone()),
                    state: jj_lib::op_store::RemoteRefState::Tracked,
                },
            );
            tx.commit("record the child's exact old origin coordinate")
                .await
                .unwrap();
        });
        let unchanged_child = bookmark_commit(&fixture.jj, &fixture.store, "source-child").unwrap();
        let installed = install_branch_advance_exported(&fixture.jj, foreign_candidate).unwrap();
        installed.export.unwrap();
        assert_eq!(installed.dropped_commit_ids, [foreign.id().hex()]);
        origin_copy_is_superseded_with_accepted(
            &fixture.jj,
            &fixture.store,
            "foreign-owner",
            &installed.head,
            &foreign_owner.id().hex(),
            &[],
            Duration::from_secs(60),
        )
        .unwrap();
        let claims = [AcceptedAdvanceDrops {
            head_after: installed.head.clone(),
            dropped_commit_ids: installed.dropped_commit_ids.clone(),
        }];
        struct RestoreAncestorLimit(usize);
        impl Drop for RestoreAncestorLimit {
            fn drop(&mut self) {
                REMOTE_PROOF_ANCESTOR_LIMIT.with(|limit| limit.set(self.0));
            }
        }
        let limit_scope =
            RestoreAncestorLimit(REMOTE_PROOF_ANCESTOR_LIMIT.with(|limit| limit.replace(0)));
        let missing = origin_copy_is_superseded_with_accepted(
            &fixture.jj,
            &fixture.store,
            "foreign-owner",
            &installed.head,
            &foreign_owner.id().hex(),
            &[],
            Duration::from_secs(60),
        )
        .unwrap_err();
        assert!(
            matches!(missing, AdvanceComputeError::UnaccountedRemoteCommits { ref commits }
            if commits == &[foreign.id().hex()])
        );
        origin_copy_is_superseded_with_accepted(
            &fixture.jj,
            &fixture.store,
            "foreign-owner",
            &installed.head,
            &foreign_owner.id().hex(),
            &claims,
            Duration::from_secs(60),
        )
        .unwrap();
        let accepted = push_managed_branch_unrecorded(
            &fixture.jj,
            &fixture.store,
            "foreign-owner",
            Some(&foreign_owner.id().hex()),
            &installed.head,
            Some(&claims),
        )
        .unwrap();
        drop(limit_scope);
        readback_leased_push(&fixture.jj, &fixture.store, &accepted).unwrap();
        record_leased_push(&fixture.jj, &fixture.store, &accepted).unwrap();
        assert_eq!(
            git_stdout(origin.path(), &["rev-parse", "refs/heads/foreign-owner"]),
            installed.head
        );
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "source-child").unwrap(),
            unchanged_child
        );
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "amended-owner").unwrap(),
            amended.id().hex()
        );
        git(
            fixture.project.path(),
            &[
                "push",
                "--quiet",
                "--force",
                "origin",
                &format!("{}:refs/heads/foreign-owner", amended.id().hex()),
            ],
        );
        futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let mut tx = repo.start_transaction();
            tx.repo_mut().set_remote_bookmark(
                RefName::new("foreign-owner")
                    .to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
                jj_lib::op_store::RemoteRef {
                    target: RefTarget::normal(amended.id().clone()),
                    state: jj_lib::op_store::RemoteRefState::Tracked,
                },
            );
            tx.commit("observe an outside owner's exact amendment on origin")
                .await
                .unwrap();
        });
        let outside = origin_copy_is_superseded_with_accepted(
            &fixture.jj,
            &fixture.store,
            "foreign-owner",
            &installed.head,
            &amended.id().hex(),
            &claims,
            Duration::from_secs(60),
        )
        .unwrap_err();
        assert!(
            matches!(outside, AdvanceComputeError::UnaccountedRemoteCommits { ref commits }
            if commits.contains(&amended.id().hex()))
        );
        let refused = push_managed_branch_unrecorded(
            &fixture.jj,
            &fixture.store,
            "foreign-owner",
            Some(&amended.id().hex()),
            &installed.head,
            Some(&claims),
        )
        .unwrap_err();
        assert!(matches!(
            refused,
            LeasedPushError::RemoteRewriteUnproven { .. }
        ));
        assert_eq!(
            git_stdout(origin.path(), &["rev-parse", "refs/heads/foreign-owner"]),
            amended.id().hex()
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn branch_only_squash_export_failure_cannot_rollback_over_a_new_owner_commit() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        // First make the source descend from the exact current base.
        let candidate = compute_branch_advance(
            &fixture.jj,
            fixture.snapshot(),
            None,
            Duration::from_secs(60),
        )
        .unwrap();
        let prepared = install_branch_advance_exported(&fixture.jj, candidate).unwrap();
        prepared.export.unwrap();
        let source = prepared.head;
        let base = bookmark_commit(&fixture.jj, &fixture.store, "main").unwrap();
        let store = fixture.store.clone();
        let owner_head = std::rc::Rc::new(std::cell::RefCell::new(None));
        let recorded = owner_head.clone();
        at_step("rebase: before export", move || {
            let head = futures::executor::block_on(async {
                let repo = crate::load_repo_at_head(&store).await.unwrap();
                let parent = repo
                    .store()
                    .get_commit(&normal_target(&repo, "feature").unwrap())
                    .unwrap();
                let mut tx = repo.start_transaction();
                let own = fixture_commit(
                    tx.repo_mut(),
                    &parent,
                    "owner-new.txt",
                    "sealed during export\n",
                )
                .await;
                tx.repo_mut().add_head(&own).await.unwrap();
                tx.repo_mut().set_local_bookmark_target(
                    RefName::new("feature"),
                    RefTarget::normal(own.id().clone()),
                );
                tx.commit("owner seals after squash acceptance")
                    .await
                    .unwrap();
                own.id().hex()
            });
            *recorded.borrow_mut() = Some(head);
        });
        squash_branch_onto(
            &fixture.jj,
            &fixture.store,
            "feature",
            &source,
            &base,
            "landing",
        )
        .unwrap_err();
        let own = owner_head.borrow().clone().unwrap();
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
            own
        );
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{own}:owner-new.txt")]
            ),
            "sealed during export"
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn a_conflict_wholly_inside_regenerable_paths_takes_the_branch_side() {
        let Some(bin) = jj_bin() else { return };
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        init_project(project.path());
        let write = |path: &str, text: &str| {
            let path = project.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        };
        write("gen/out", "derived from nothing\n");
        write("src/shared", "shared\n");
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "ancestor"]);
        git(project.path(), &["checkout", "-qb", "feature"]);
        write("src/b", "b\n");
        write("gen/out", "derived from b\n");
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "owner regenerates"]);
        git(project.path(), &["checkout", "-qb", "feature-shared"]);
        write("src/shared", "owner's shared\n");
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "owner edits shared"]);
        git(project.path(), &["checkout", "-q", "main"]);
        write("src/a", "a\n");
        write("gen/out", "derived from a\n");
        write("src/shared", "main's shared\n");
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "incoming regenerates"]);
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("store");
        ensure_project_store(&jj, &store, project.path()).unwrap();
        let regenerable = || RegenerablePaths::new(|path| path.starts_with("gen/"));
        let capture = |branch: &str| {
            capture_branch_advance(&store, branch, "main")
                .unwrap()
                .with_regenerable_paths(regenerable())
        };
        let show = |commit: &str, path: &str| {
            git_stdout(project.path(), &["show", &format!("{commit}:{path}")])
        };
        let before = operation_id(&jj, &store).unwrap();

        // Undeclared, the same replay is an ordinary conflict.
        let undeclared = capture_branch_advance(&store, "feature", "main").unwrap();
        let Err(AdvanceComputeError::Conflict(diagnostic)) =
            compute_branch_advance(&jj, undeclared, None, Duration::from_secs(30))
        else {
            panic!("an undeclared regenerable conflict is a conflict")
        };
        assert_eq!(diagnostic.conflicting_paths(), ["gen/out"]);

        let candidate =
            compute_branch_advance(&jj, capture("feature"), None, Duration::from_secs(30))
                .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(show(&candidate.head(), "gen/out"), "derived from b");
        assert_eq!(show(&candidate.head(), "src/a"), "a");
        assert_eq!(show(&candidate.head(), "src/b"), "b");
        let [stale] = candidate.stale_regenerable() else {
            panic!("one stale path: {:?}", candidate.stale_regenerable())
        };
        assert_eq!(stale.path, "gen/out");
        assert_eq!(
            stale.blob.as_deref(),
            Some(git_stdout(project.path(), &["rev-parse", "feature:gen/out"]).as_str())
        );

        let merged =
            compute_branch_merge_advance(&jj, capture("feature"), None, Duration::from_secs(30))
                .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(show(&merged.head(), "gen/out"), "derived from b");
        assert_eq!(merged.stale_regenerable().len(), 1);

        // One conflict outside the declaration leaves the whole conflict.
        for compute in [compute_branch_advance, compute_branch_merge_advance] {
            let Err(AdvanceComputeError::Conflict(diagnostic)) = compute(
                &jj,
                capture("feature-shared"),
                None,
                Duration::from_secs(30),
            ) else {
                panic!("a conflict outside the globs stands")
            };
            let mut paths = diagnostic.conflicting_paths();
            paths.sort();
            assert_eq!(paths, ["gen/out", "src/shared"]);
        }
        assert_eq!(operation_id(&jj, &store).unwrap(), before);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn declared_registry_merge_is_detached_and_coordinate_bound() {
        let Some(bin) = jj_bin() else { return };
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        init_project(project.path());
        let original = "pub const ITEMS: &[&str] = &[\n    \"base\",\n];\n";
        let ours = "pub const ITEMS: &[&str] = &[\n    \"base\",\n    \"owner\",\n];\n";
        let theirs = "pub const ITEMS: &[&str] = &[\n    \"base\",\n    \"incoming\",\n];\n";
        let combined =
            "pub const ITEMS: &[&str] = &[\n    \"base\",\n    \"owner\",\n    \"incoming\",\n];\n";
        std::fs::write(project.path().join("registry.rs"), original).unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "registry ancestor"]);
        git(project.path(), &["checkout", "-qb", "feature"]);
        std::fs::write(project.path().join("registry.rs"), ours).unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "owner registry"]);
        git(project.path(), &["checkout", "-q", "main"]);
        std::fs::write(project.path().join("registry.rs"), theirs).unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-qm", "incoming registry"]);
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("store");
        ensure_project_store(&jj, &store, project.path()).unwrap();
        let capture = || capture_branch_advance(&store, "feature", "main").unwrap();
        let snapshot = capture();
        let coordinate = snapshot.coordinate().clone();
        let before = operation_id(&jj, &store).unwrap();
        let outcome = compute_branch_advance(&jj, snapshot, None, Duration::from_secs(30));
        let Err(AdvanceComputeError::Conflict(diagnostic)) = outcome else {
            panic!("expected list conflict")
        };
        assert_eq!(diagnostic.conflicting_paths(), ["registry.rs"]);
        let plan = DeclaredMergeEdits {
            expected_head: coordinate.head.clone(),
            expected_base: coordinate.base.clone(),
            edits: vec![("registry.rs".into(), combined.into())],
        };
        let candidate = compute_branch_advance_with_declared(
            &jj,
            capture(),
            None,
            Some(&plan),
            Duration::from_secs(30),
        )
        .unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(operation_id(&jj, &store).unwrap(), before);
        assert_eq!(
            bookmark_commit(&jj, &store, "feature").unwrap(),
            coordinate.head
        );
        assert_eq!(
            git_stdout(
                project.path(),
                &["show", &format!("{}:registry.rs", candidate.head())]
            ),
            combined.trim_end()
        );
        let mut stale = plan.clone();
        stale.expected_base = "0".repeat(coordinate.base.len());
        assert!(matches!(
            compute_branch_advance_with_declared(
                &jj,
                capture(),
                None,
                Some(&stale),
                Duration::from_secs(30)
            ),
            Err(AdvanceComputeError::CoordinatesChanged)
        ));
        assert_eq!(operation_id(&jj, &store).unwrap(), before);
        let mut malformed = plan;
        malformed.edits[0].1 = "pub const ITEMS: &[&str] = &[".into();
        assert!(compute_branch_advance_with_declared(
            &jj,
            capture(),
            None,
            Some(&malformed),
            Duration::from_secs(30)
        )
        .is_err());
        assert_eq!(operation_id(&jj, &store).unwrap(), before);
        let installed = install_branch_advance_exported(&jj, candidate).unwrap();
        installed.export.unwrap();
        assert_eq!(
            git_stdout(project.path(), &["show", "feature:registry.rs"]),
            combined.trim_end()
        );
        assert_eq!(
            bookmark_commit(&jj, &store, "main").unwrap(),
            coordinate.base
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn prepared_detection_and_operation_repair_are_explicit() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let snapshot = fixture.snapshot();
        let malformed = snapshot.coordinate.head[..12].to_string();
        assert!(matches!(
            snapshot.reachable_from_head(std::slice::from_ref(&malformed), Duration::from_secs(10)),
            Err(AdvanceComputeError::UnknownEvidence { commit }) if commit == malformed
        ));
        assert!(snapshot
            .reachable_from_head(&["a".repeat(40)], Duration::from_secs(10))
            .unwrap()
            .is_empty());
        let queries = vec![
            snapshot.coordinate.head.clone(),
            snapshot.coordinate.base.clone(),
            "a".repeat(40),
        ];
        assert_eq!(
            snapshot
                .reachable_from_head(&queries, Duration::from_secs(10))
                .unwrap(),
            std::slice::from_ref(&snapshot.coordinate.head)
        );
        assert!(matches!(
            snapshot.reachable_from_head(&queries, Duration::ZERO),
            Err(AdvanceComputeError::TimedOut)
        ));
        assert!(
            matches!(
                snapshot.already_prepared(Duration::ZERO),
                Err(AdvanceComputeError::TimedOut)
            ),
            "an expired budget is a timeout even when the base is not an ancestor"
        );
        assert_eq!(
            snapshot.already_prepared(Duration::from_secs(10)).unwrap(),
            None
        );
        fixture.run(&[
            "bookmark",
            "set",
            "feature",
            "-r",
            "main",
            "--allow-backwards",
        ]);
        let snapshot = fixture.snapshot();
        let before = operation_id(&fixture.jj, &fixture.store).unwrap();
        assert!(
            matches!(
                snapshot.already_prepared(Duration::ZERO),
                Err(AdvanceComputeError::TimedOut)
            ),
            "an expired budget is a timeout, not an answer"
        );
        assert!(snapshot
            .already_prepared(Duration::from_secs(10))
            .unwrap()
            .is_some());
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
        block_on(async {
            for branch in ["one", "two"] {
                let mut transaction = snapshot.repo.start_transaction();
                transaction.repo_mut().set_local_bookmark_target(
                    RefName::new(branch),
                    jj_lib::op_store::RefTarget::normal(
                        CommitId::try_from_hex(&snapshot.coordinate.head).unwrap(),
                    ),
                );
                transaction
                    .commit("divergent snapshot fixture")
                    .await
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        })
        .unwrap();
        let error = match capture_branch_advance(&fixture.store, "feature", "main") {
            Ok(_) => panic!("literal capture must refuse split operations"),
            Err(error) => error,
        };
        assert!(
            matches!(error, AdvanceCaptureError::UnsettledOperations { heads: 2 }),
            "{error}"
        );
        let settled = settle_operation_heads(&fixture.jj, &fixture.store).unwrap();
        assert_eq!(settled.before.len(), 2);
        let again = settle_operation_heads(&fixture.jj, &fixture.store).unwrap();
        assert_eq!(
            again.before.as_slice(),
            std::slice::from_ref(&settled.after)
        );
        assert_eq!(again.after, settled.after);
        let snapshot = fixture.snapshot();
        assert!(normal_target(&snapshot.repo, "one").is_ok());
        assert!(normal_target(&snapshot.repo, "two").is_ok());
    }

    #[test]
    #[serial_test::serial(jj)]
    fn replay_names_newly_empty_commits_but_retains_intentional_empty_commits() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let first = git_stdout(fixture.project.path(), &["rev-parse", "feature^"]);
        git(fixture.project.path(), &["cherry-pick", &first]);
        import_git(&fixture.jj, &fixture.store).unwrap();
        fixture.run(&["new", "feature", "--no-edit", "-m", "intentional empty"]);
        let empty = fixture.run(&[
            "log",
            "-r",
            "latest(children(feature))",
            "--no-graph",
            "-T",
            "commit_id",
        ]);
        fixture.run(&["bookmark", "set", "feature", "-r", &empty]);
        let snapshot = fixture.snapshot();
        let empty_commit = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&empty).unwrap())
            .unwrap();
        let candidate =
            compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(30)).unwrap();
        assert_eq!(candidate.head.change_id(), empty_commit.change_id());
        assert_eq!(candidate.dropped_commit_ids(), std::slice::from_ref(&first));
        assert!(!candidate.dropped_commit_ids().contains(&empty));
        assert_eq!(
            candidate.head.tree_ids(),
            candidate
                .head
                .store()
                .get_commit(&candidate.head.parent_ids()[0])
                .unwrap()
                .tree_ids()
        );
        let installed = install_branch_advance_exported(&fixture.jj, candidate).unwrap();
        installed.export.unwrap();
        assert_eq!(installed.dropped_commit_ids, [first]);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn an_older_same_change_base_does_not_discard_an_owner_amendment() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let snapshot = fixture.snapshot();
        let old_tip = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
            .unwrap();
        let older = snapshot
            .repo
            .store()
            .get_commit(&old_tip.parent_ids()[0])
            .unwrap();
        block_on(async {
            let mut tx = snapshot.repo.start_transaction();
            let path = RepoPathBuf::from_internal_string("amendment.txt").unwrap();
            let mut reader = futures::io::Cursor::new(b"owner amendment\n".as_slice());
            let id = tx
                .repo()
                .store()
                .write_file(&path, &mut reader)
                .await
                .unwrap();
            let mut tree = MergedTreeBuilder::new(older.tree());
            tree.set_or_remove(
                path,
                Merge::resolved(Some(TreeValue::File {
                    id,
                    executable: false,
                    copy_id: CopyId::placeholder(),
                })),
            );
            let tree = tree.write_tree().await.unwrap();
            let amended = tx
                .repo_mut()
                .rewrite_commit(&older)
                .set_predecessors(
                    rewrite_predecessors(
                        &older,
                        &Deadline::at(Instant::now() + Duration::from_secs(60)),
                    )
                    .unwrap(),
                )
                .set_tree(tree)
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let child = tx
                .repo_mut()
                .new_commit(vec![amended.id().clone()], amended.tree())
                .set_description("owner's intentional empty child")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&child).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("main"),
                jj_lib::op_store::RefTarget::normal(older.id().clone()),
            );
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                jj_lib::op_store::RefTarget::normal(child.id().clone()),
            );
            tx.commit("older base with owner amendment").await.unwrap();
            Ok(())
        })
        .unwrap();
        let snapshot = fixture.snapshot();
        let candidate =
            compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(30)).unwrap();
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{}:amendment.txt", candidate.head())]
            ),
            "owner amendment"
        );
        install_branch_advance_exported(&fixture.jj, candidate)
            .unwrap()
            .export
            .unwrap();
    }

    #[test]
    #[serial_test::serial(jj)]
    fn missing_predecessor_evidence_replays_instead_of_skipping() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let source = fixture.snapshot();
        let original = source
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&source.coordinate.head).unwrap())
            .unwrap();
        fixture.run(&["bookmark", "set", "old-feature", "-r", &original.id().hex()]);
        let mut candidate = compute_branch_advance(
            &fixture.jj,
            fixture.snapshot(),
            None,
            Duration::from_secs(30),
        )
        .unwrap();
        candidate.head = block_on(async {
            let mut tx = candidate.snapshot.repo.start_transaction();
            tx.repo_mut()
                .rewrite_commit(&candidate.head)
                .set_predecessors(Vec::new())
                .set_description(candidate.head.description())
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())
        })
        .unwrap();
        install_branch_advance_exported(&fixture.jj, candidate)
            .unwrap()
            .export
            .unwrap();
        let snapshot = capture_branch_advance(&fixture.store, "old-feature", "feature").unwrap();
        let candidate =
            compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(30)).unwrap();
        assert!(
            candidate
                .healing
                .dropped
                .iter()
                .any(|label| label.contains("owner two")),
            "missing proof executes replay and canonical empty-drop, not a provenance skip"
        );
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{}:owner.txt", candidate.head())]
            ),
            "owner two"
        );
        install_branch_advance_exported(&fixture.jj, candidate)
            .unwrap()
            .export
            .unwrap();
    }

    #[test]
    #[serial_test::serial(jj)]
    fn flattened_hidden_predecessors_are_capped_and_keep_newest_versions() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let snapshot = fixture.snapshot();
        block_on(async {
            let mut tx = snapshot.repo.start_transaction();
            let original = snapshot
                .repo
                .store()
                .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
                .unwrap();
            let mut current = original.clone();
            let mut previous = current.id().clone();
            for number in 0..70 {
                previous = current.id().clone();
                current = tx
                    .repo_mut()
                    .rewrite_commit(&current)
                    .set_predecessors(
                        rewrite_predecessors(
                            &current,
                            &Deadline::at(Instant::now() + Duration::from_secs(60)),
                        )
                        .unwrap(),
                    )
                    .set_description(format!("hidden version {number}"))
                    .detach()
                    .write_hidden()
                    .await
                    .unwrap();
            }
            assert_eq!(current.store_commit().predecessors.len(), 64);
            assert_eq!(current.store_commit().predecessors[0], previous);
            assert!(
                !current.store_commit().predecessors.contains(original.id()),
                "expired evidence falls back to replay instead of growing forever"
            );
            Ok(())
        })
        .unwrap();
    }

    /// Normal maintenance does not reclaim replay generations today: the
    /// operation-log truncation links the old head's index to the rewritten head,
    /// so every hidden generation stays an index head with a keep ref, and the
    /// exported branch's reflog reaches each old tip as well. This test shows
    /// that, then forces a real reclaim the scheduled pass does not perform
    /// (unreachable reflog entries expired and the index rebuilt from the
    /// truncated operation log) before the production collection and reclaim.
    /// Reclaimed temporal IDs are then definitely missing at the next production
    /// carry: they stay exact unknown receipts outside the newest-64 window and
    /// accumulate one per reclaimed generation, with no lifetime bound. A tip
    /// carrying exactly the rewrite receipt limit still carries; the reclaim that
    /// pushes it past the limit makes the next carry refuse with nothing
    /// installed.
    #[test]
    #[ignore = "lifecycle evidence: production carries with truncation, collection and reclaim between rewrites"]
    #[serial_test::serial(jj)]
    fn reclaimed_temporal_receipts_stay_unknown_and_accumulate_to_refusal() {
        let fixture =
            ReplayFixture::new(false).expect("bundled jj required for reclaim lifecycle evidence");
        let started = Instant::now();
        let git_dir = store_git_dir(&fixture.store).unwrap();
        let budget = Duration::from_secs(120);
        let original = CommitId::try_from_hex(&fixture.snapshot().coordinate.head).unwrap();
        // A live local ref: the reclaim never drops the ancestry a ref reaches.
        git(
            fixture.project.path(),
            &["update-ref", "refs/dormant/original", &original.hex()],
        );
        let repo_at_head =
            || futures::executor::block_on(crate::load_repo_at_head(&fixture.store)).unwrap();
        let predecessors_of = |id: &CommitId| {
            repo_at_head()
                .store()
                .get_commit(id)
                .unwrap()
                .store_commit()
                .predecessors
                .clone()
        };
        let missing_of = |ids: &[CommitId]| -> Vec<CommitId> {
            let repo = repo_at_head();
            ids.iter()
                .filter(|id| match repo.store().get_commit(id) {
                    Ok(_) => false,
                    Err(jj_lib::backend::BackendError::ObjectNotFound { .. }) => true,
                    Err(error) => panic!("{error}"),
                })
                .cloned()
                .collect()
        };
        let advance_base = |n: usize| {
            futures::executor::block_on(async {
                let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
                let base = repo
                    .store()
                    .get_commit(&normal_target(&repo, "main").unwrap())
                    .unwrap();
                let mut tx = repo.start_transaction();
                let base = fixture_commit(
                    tx.repo_mut(),
                    &base,
                    "base.txt",
                    &format!("base carry {n}\n"),
                )
                .await;
                tx.repo_mut().add_head(&base).await.unwrap();
                tx.repo_mut().set_local_bookmark_target(
                    RefName::new("main"),
                    RefTarget::normal(base.id().clone()),
                );
                tx.commit("advance base for reclaim lifecycle")
                    .await
                    .unwrap();
            });
        };
        let carry = |n: usize| -> CommitId {
            advance_base(n);
            let candidate =
                compute_branch_advance(&fixture.jj, fixture.snapshot(), None, budget).unwrap();
            install_branch_advance_exported(&fixture.jj, candidate)
                .unwrap()
                .export
                .unwrap();
            CommitId::try_from_hex(&fixture.snapshot().coordinate.head).unwrap()
        };
        // The scheduled pass with every cutoff collapsed to now: truncate the
        // operation log, collect, reclaim. `force` adds what the pass never does.
        let maintain = |force: bool| {
            std::thread::sleep(Duration::from_millis(30));
            let cutoff = SystemTime::now();
            std::thread::sleep(Duration::from_millis(30));
            fixture.run(&[
                "bookmark",
                "set",
                "maintenance-marker",
                "-r",
                "main",
                "--allow-backwards",
            ]);
            let deadline = Instant::now() + Duration::from_secs(600);
            if let Some(mut prepared) =
                prepare_operation_log_truncation(&fixture.store, cutoff, deadline).unwrap()
            {
                prepared.finish(deadline, &()).unwrap();
            }
            if force {
                git(
                    fixture.project.path(),
                    &["reflog", "expire", "--expire-unreachable=now", "--all"],
                );
                fixture.run(&["debug", "reindex"]);
            }
            let future = SystemTime::now() + Duration::from_secs(60);
            collect_store_garbage(&fixture.store, future, future, future).unwrap();
            reclaim_unreachable_objects(&git_dir, future, Duration::ZERO).unwrap();
        };

        let mut generations = vec![original.clone()];
        for n in 0..3 {
            generations.push(carry(n));
            maintain(false);
        }
        assert!(
            missing_of(&generations).is_empty(),
            "normal maintenance keeps every replay generation reachable; if this fails, \
             reclaimed temporal IDs are now routine and accumulate on every carry"
        );

        maintain(true);
        let retired = missing_of(&generations);
        assert_eq!(
            retired,
            generations[1..generations.len() - 1].to_vec(),
            "a forced reclaim drops hidden generations, never the ref-protected original \
             or the live tip"
        );
        let live = generations.last().unwrap().clone();
        let mut unknown: Vec<CommitId> = retired.iter().rev().cloned().collect();
        let tip = carry(3);
        assert_eq!(
            predecessors_of(&tip),
            [unknown.clone(), vec![live, original.clone()]].concat(),
            "reclaimed temporal IDs are kept exactly, ahead of the loadable temporal window"
        );
        generations.push(tip);

        for n in 4..4 + TEMPORAL_PREDECESSOR_LIMIT {
            maintain(true);
            let previous = generations[generations.len() - 2].clone();
            assert_eq!(
                missing_of(std::slice::from_ref(&previous)),
                vec![previous.clone()]
            );
            unknown.push(previous);
            let live = generations.last().unwrap().clone();
            let tip = carry(n);
            assert_eq!(
                predecessors_of(&tip),
                [unknown.clone(), vec![live, original.clone()]].concat()
            );
            generations.push(tip);
        }
        assert!(
            unknown.len() > TEMPORAL_PREDECESSOR_LIMIT,
            "unknown receipts accumulate past the temporal window: {}",
            unknown.len()
        );
        let cycles_elapsed = started.elapsed();

        // Stand in for a long reclaim history: fill the live tip's unknown
        // receipts to exactly the limit with well-formed, definitely missing IDs.
        let live = generations.last().unwrap().clone();
        let filler: Vec<CommitId> = (1..=REWRITE_RECEIPT_LIMIT - unknown.len())
            .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
            .collect();
        let seeded = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let tip = repo.store().get_commit(&live).unwrap();
            let predecessors = [filler.clone(), tip.store_commit().predecessors.clone()].concat();
            let mut tx = repo.start_transaction();
            let seeded = tx
                .repo_mut()
                .rewrite_commit(&tip)
                .set_predecessors(predecessors)
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&seeded).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                RefTarget::normal(seeded.id().clone()),
            );
            tx.commit("seed unknown receipts to the rewrite limit")
                .await
                .unwrap();
            seeded.id().clone()
        });
        let at_limit = carry(4 + TEMPORAL_PREDECESSOR_LIMIT);
        let receipts = predecessors_of(&at_limit);
        assert_eq!(
            receipts[..REWRITE_RECEIPT_LIMIT],
            [filler, unknown.clone()].concat()[..],
            "exactly the limit of unknown receipts still carries"
        );
        assert_eq!(
            receipts[REWRITE_RECEIPT_LIMIT..],
            [
                seeded.clone(),
                generations[generations.len() - 2].clone(),
                original.clone()
            ][..]
        );

        // The reclaim retires the seeded and previous generations; the next
        // carry would need more than the limit and must install nothing.
        maintain(true);
        assert_eq!(missing_of(std::slice::from_ref(&seeded)), vec![seeded]);
        advance_base(5 + TEMPORAL_PREDECESSOR_LIMIT);
        let operation = operation_id(&fixture.jj, &fixture.store).unwrap();
        let bookmark = bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap();
        let exported = git_stdout(fixture.project.path(), &["rev-parse", "feature"]);
        assert_eq!(bookmark, at_limit.hex());
        let refused = compute_branch_advance(&fixture.jj, fixture.snapshot(), None, budget).err();
        assert!(
            matches!(
                refused,
                Some(AdvanceComputeError::EvidenceLimit {
                    domain: EvidenceDomain::RewriteReceipts,
                    limit: REWRITE_RECEIPT_LIMIT,
                })
            ),
            "{refused:?}"
        );
        assert_eq!(
            operation_id(&fixture.jj, &fixture.store).unwrap(),
            operation
        );
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
            bookmark
        );
        assert_eq!(
            git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
            exported
        );
        eprintln!(
            "reclaim-lifecycle carries={} unknown_after_cycles={} cycles={cycles_elapsed:?} total={:?}",
            generations.len() + 1,
            unknown.len(),
            started.elapsed()
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn routine_receipts_outlive_temporal_window_and_source_history_limit() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let snapshot = fixture.snapshot();
        let store = snapshot.repo.store().clone();
        let base = store
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.base).unwrap())
            .unwrap();
        let original = store
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
            .unwrap();
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
        futures::executor::block_on(async {
            let mut tx = snapshot.repo.start_transaction();
            let structural = tx
                .repo_mut()
                .new_commit(vec![base.id().clone()], base.tree())
                .set_description("different change receipt")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let missing = (1..=3)
                .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
                .collect::<Vec<_>>();
            for id in &missing {
                assert!(matches!(
                    store.get_commit(id),
                    Err(jj_lib::backend::BackendError::ObjectNotFound { .. })
                ));
            }
            let mut versions = vec![original.clone()];
            for number in 0..TEMPORAL_PREDECESSOR_LIMIT + 2 {
                let next = tx
                    .repo_mut()
                    .rewrite_commit(versions.last().unwrap())
                    .set_predecessors(Vec::new())
                    .set_description(format!("same change {number}"))
                    .detach()
                    .write_hidden()
                    .await
                    .unwrap();
                versions.push(next);
            }
            let newest_first = versions
                .iter()
                .rev()
                .map(|commit| commit.id().clone())
                .collect::<Vec<_>>();
            // Unknown IDs both before and after the first loadable same-change
            // version, plus duplicates, against an overfull temporal window.
            let mut recorded = vec![
                missing[0].clone(),
                structural.id().clone(),
                newest_first[0].clone(),
                missing[1].clone(),
            ];
            recorded.extend(newest_first[1..].iter().cloned());
            recorded.extend([
                missing[2].clone(),
                structural.id().clone(),
                missing[0].clone(),
            ]);
            let tip = tx
                .repo_mut()
                .rewrite_commit(versions.last().unwrap())
                .set_predecessors(recorded)
                .set_description("mixed receipt tip")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let mut expected = vec![
                missing[0].clone(),
                structural.id().clone(),
                missing[1].clone(),
                missing[2].clone(),
                tip.id().clone(),
            ];
            expected.extend(
                newest_first[..TEMPORAL_PREDECESSOR_LIMIT - 1]
                    .iter()
                    .cloned(),
            );
            assert_eq!(rewrite_predecessors(&tip, &deadline).unwrap(), expected);
            assert!(!expected.contains(original.id()));
        });

        let fabricated = (1..=SOURCE_HISTORY_LIMIT + 1)
            .map(|n| CommitId::try_from_hex(format!("{:040x}", 0x1000_0000 + n)).unwrap())
            .collect::<Vec<_>>();
        let source = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let mut tx = repo.start_transaction();
            let source = tx
                .repo_mut()
                .new_commit(vec![base.id().clone()], base.tree())
                .set_predecessors(fabricated.clone())
                .set_description("one source carrying inherited receipts")
                .write()
                .await
                .unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                RefTarget::normal(source.id().clone()),
            );
            tx.commit("seed inherited receipts beyond source history limit")
                .await
                .unwrap();
            source
        });
        let before = operation_id(&fixture.jj, &fixture.store).unwrap();
        let (candidate, _) = compute_branch_squash(
            &fixture.jj,
            fixture.snapshot(),
            "receipts beyond source history limit",
            Duration::from_secs(30),
        )
        .unwrap();
        let actual = &candidate.head.store_commit().predecessors;
        assert_eq!(actual.len(), SOURCE_HISTORY_LIMIT + 2);
        let mut expected = fabricated.into_iter().collect::<HashSet<_>>();
        expected.insert(source.id().clone());
        assert_eq!(actual.iter().cloned().collect::<HashSet<_>>(), expected);
        assert_eq!(candidate.head.parent_ids(), &[base.id().clone()]);
        assert_eq!(candidate.head.tree_ids(), source.tree_ids());
        assert!(candidate.dropped_commit_ids().is_empty());
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
    }

    #[test]
    #[serial_test::serial(jj)]
    fn transitive_dependents_do_not_pin_the_parents_merged_lineage() {
        let Some(fixture) = ReplayFixture::new(true) else {
            return;
        };
        let old = bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap();
        fixture.run(&["rebase", "-b", "feature", "-o", "main"]);
        fixture.run(&[
            "restore",
            "--from",
            &old,
            "--into",
            "feature",
            "--",
            "common.txt",
        ]);
        let snapshot = fixture.snapshot();
        let (child, grandchild) = block_on(async {
            let head = snapshot
                .repo
                .store()
                .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
                .unwrap();
            let fork = snapshot
                .repo
                .store()
                .get_commit(&head.parent_ids()[0])
                .unwrap();
            let mut tx = snapshot.repo.start_transaction();
            let child = tx
                .repo_mut()
                .new_commit(vec![fork.id().clone()], fork.tree())
                .set_description("child forked before parent tip")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            let grandchild = tx
                .repo_mut()
                .new_commit(vec![child.id().clone()], child.tree())
                .set_description("grandchild forked from child")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            tx.repo_mut().add_head(&grandchild).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("child"),
                jj_lib::op_store::RefTarget::normal(child.id().clone()),
            );
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("grandchild"),
                jj_lib::op_store::RefTarget::normal(grandchild.id().clone()),
            );
            tx.commit("declare dependent fixture heads").await.unwrap();
            Ok((child.id().hex(), grandchild.id().hex()))
        })
        .unwrap();
        fixture.run(&[
            "new",
            "feature",
            "main",
            "--no-edit",
            "-m",
            "owner merges its base",
        ]);
        let merged = fixture.run(&[
            "log",
            "-r",
            "latest(children(feature) & children(main))",
            "--no-graph",
            "-T",
            "commit_id",
        ]);
        fixture.run(&["bookmark", "set", "feature", "-r", &merged]);
        std::fs::write(
            fixture.project.path().join("later.txt"),
            "later base work\n",
        )
        .unwrap();
        git(fixture.project.path(), &["add", "-A"]);
        git(
            fixture.project.path(),
            &["commit", "-qm", "base advances again"],
        );
        import_git(&fixture.jj, &fixture.store).unwrap();
        let snapshot = fixture
            .snapshot()
            .with_dependent_bookmarks(vec!["child".into(), "grandchild".into()]);
        let candidate =
            compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(30)).unwrap();
        assert!(
            !candidate.healing.healed.is_empty(),
            "the owner's conflicted lineage must be healed, not pinned"
        );
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{}:common.txt", candidate.head())]
            ),
            "owner two"
        );
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{}:later.txt", candidate.head())]
            ),
            "later base work"
        );
        let installed = install_branch_advance_exported(&fixture.jj, candidate).unwrap();
        installed.export.unwrap();
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "child").unwrap(),
            child
        );
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "grandchild").unwrap(),
            grandchild
        );
        assert!(conflicted_commits(&fixture.jj, &fixture.store, "main..feature").is_empty());
    }

    #[test]
    #[ignore = "explicit maximum-receipt publication and resource workload"]
    #[serial_test::serial(jj)]
    fn remote_proof_checks_large_direct_receipt_and_missing_transitive_path() {
        let fixture =
            ReplayFixture::new(false).expect("bundled jj required for remote capacity proof");
        let started = Instant::now();
        let (local, remote) = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let remote = repo
                .store()
                .get_commit(&normal_target(&repo, "feature").unwrap())
                .unwrap();
            let mut predecessors = (1..32_768)
                .map(|n| CommitId::try_from_hex(format!("{n:040x}")).unwrap())
                .collect::<Vec<_>>();
            predecessors.push(remote.id().clone());
            let mut tx = repo.start_transaction();
            let local = tx
                .repo_mut()
                .new_commit(vec![remote.parent_ids()[0].clone()], remote.tree())
                .set_predecessors(predecessors.clone())
                .set_description("maximum direct proof")
                .write()
                .await
                .unwrap();
            let local_id = local.id().hex();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                RefTarget::normal(local.id().clone()),
            );
            tx.repo_mut().set_remote_bookmark(
                RefName::new("feature")
                    .to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
                jj_lib::op_store::RemoteRef {
                    target: RefTarget::normal(remote.id().clone()),
                    state: jj_lib::op_store::RemoteRefState::Tracked,
                },
            );
            tx.commit("maximum remote receipt fixture").await.unwrap();
            (local_id, remote.id().hex())
        });
        super::super::export_git_verified(
            &fixture.jj,
            &fixture.store,
            true,
            "capacity export",
            &[("feature", &local)],
        )
        .unwrap();
        // Import must observe the same remote coordinate as the tracked jj ref.
        git(
            fixture.project.path(),
            &[
                "remote",
                "add",
                "origin",
                fixture.project.path().to_str().unwrap(),
            ],
        );
        git(
            fixture.project.path(),
            &["update-ref", "refs/remotes/origin/feature", &remote],
        );
        fixture.run(&["git", "import"]);
        let reopened =
            futures::executor::block_on(crate::load_repo_at_head(&fixture.store)).unwrap();
        let stored = reopened
            .store()
            .get_commit(&CommitId::try_from_hex(&local).unwrap())
            .unwrap();
        let tracked = reopened.view().get_remote_bookmark(
            RefName::new("feature").to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
        );
        assert!(tracked.is_tracked(), "named import must preserve tracking");
        assert_eq!(tracked.target.as_normal().unwrap().hex(), remote);
        assert_eq!(stored.store_commit().predecessors.len(), 32_768);
        assert_eq!(stored.store_commit().predecessors[32_767].hex(), remote);
        let old_remote = reopened
            .store()
            .get_commit(&CommitId::try_from_hex(&remote).unwrap())
            .unwrap();
        let rewrite_started = Instant::now();
        let retained = rewrite_predecessors(
            &stored,
            &Deadline::at(Instant::now() + Duration::from_secs(30)),
        )
        .unwrap();
        let rewrite_elapsed = rewrite_started.elapsed();
        assert_eq!(retained.len(), 32_769);
        let discovery_started = Instant::now();
        assert_eq!(
            exact_base_successor(
                reopened.as_ref(),
                &old_remote,
                &stored,
                &HashSet::from([stored.id().clone()]),
                true,
                &Deadline::at(Instant::now() + Duration::from_secs(30))
            )
            .unwrap(),
            Some(stored.id().clone())
        );
        let discovery_elapsed = discovery_started.elapsed();
        use jj_lib::stacked_table::{TableSegment, TableStore};
        let table = TableStore::load(fixture.store.join(".jj/repo/store/extra"), 20)
            .get_head()
            .unwrap();
        let encoded = table.get_value(stored.id().as_bytes()).unwrap().len();
        eprintln!("maximum receipt rewrite={rewrite_elapsed:?} exact_successor={discovery_elapsed:?} encoded_extras_bytes={encoded}");
        let proof_started = Instant::now();
        assert!(origin_copy_is_superseded_with_accepted(
            &fixture.jj,
            &fixture.store,
            "feature",
            &local,
            &remote,
            &[],
            Duration::from_secs(30)
        )
        .unwrap());
        eprintln!(
            "maximum receipt export/import/reopen={:?}; direct remote proof={:?}",
            started.elapsed(),
            proof_started.elapsed()
        );
        let unavailable = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let mut tx = repo.start_transaction();
            let unknown =
                CommitId::try_from_hex("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee").unwrap();
            assert!(repo.store().get_commit(&unknown).is_err());
            let local = tx
                .repo_mut()
                .new_commit(stored.parent_ids().to_vec(), stored.tree())
                .set_predecessors(vec![unknown])
                .set_description("unavailable intermediate is not proof")
                .write()
                .await
                .unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                RefTarget::normal(local.id().clone()),
            );
            let id = local.id().hex();
            tx.commit("unavailable intermediate").await.unwrap();
            id
        });
        assert!(
            matches!(origin_copy_is_superseded_with_accepted(&fixture.jj, &fixture.store, "feature", &unavailable, &remote, &[], Duration::from_secs(30)),
            Err(AdvanceComputeError::UnaccountedRemoteCommits { commits }) if commits.contains(&remote))
        );
    }

    #[test]
    #[ignore = "explicit capacity/resource evidence workload"]
    #[serial_test::serial(jj)]
    fn deterministic_300_by_64_squash_capacity() {
        let fixture = ReplayFixture::new(false).expect("bundled jj required");
        let started = Instant::now();
        let expected = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let base = repo
                .store()
                .get_commit(&normal_target(&repo, "main").unwrap())
                .unwrap();
            let mut tx = repo.start_transaction();
            let mut head = base;
            let mut expected = HashSet::new();
            for source in 0..300 {
                let predecessors = (0..64)
                    .map(|version| {
                        CommitId::try_from_hex(format!("{:040x}", 1 + source * 64 + version))
                            .unwrap()
                    })
                    .collect::<Vec<_>>();
                expected.extend(predecessors.iter().cloned());
                head = tx
                    .repo_mut()
                    .new_commit(vec![head.id().clone()], head.tree())
                    .set_description(format!("source {source}"))
                    .set_predecessors(predecessors)
                    .write()
                    .await
                    .unwrap();
                expected.insert(head.id().clone());
            }
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                RefTarget::normal(head.id().clone()),
            );
            tx.commit("deterministic 300 source capacity fixture")
                .await
                .unwrap();
            expected
        });
        let construction = started.elapsed();
        let squash_started = Instant::now();
        let (candidate, _) = compute_branch_squash(
            &fixture.jj,
            fixture.snapshot(),
            "300 by 64 capacity",
            Duration::from_secs(30),
        )
        .unwrap();
        let squash_elapsed = squash_started.elapsed();
        assert_eq!(
            candidate
                .head
                .store_commit()
                .predecessors
                .iter()
                .cloned()
                .collect::<HashSet<_>>(),
            expected
        );
        assert_eq!(expected.len(), 19_500);
        let rewrite_started = Instant::now();
        let retained = rewrite_predecessors(
            &candidate.head,
            &Deadline::at(Instant::now() + Duration::from_secs(30)),
        )
        .unwrap();
        let rewrite_elapsed = rewrite_started.elapsed();
        let retained = retained.into_iter().collect::<HashSet<_>>();
        assert!(expected.is_subset(&retained));
        let old = fixture.snapshot().coordinate.head;
        let squash_id = candidate.head.id().clone();
        install_branch_advance_local(&fixture.jj, candidate).unwrap();
        let repo = futures::executor::block_on(crate::load_repo_at_head(&fixture.store)).unwrap();
        let base = repo.store().get_commit(&squash_id).unwrap();
        let old = repo
            .store()
            .get_commit(&CommitId::try_from_hex(&old).unwrap())
            .unwrap();
        let discovery_started = Instant::now();
        assert_eq!(
            exact_base_successor(
                repo.as_ref(),
                &old,
                &base,
                &HashSet::from([squash_id.clone()]),
                true,
                &Deadline::at(Instant::now() + Duration::from_secs(30))
            )
            .unwrap(),
            Some(squash_id.clone())
        );
        let discovery_elapsed = discovery_started.elapsed();
        use jj_lib::stacked_table::{TableSegment, TableStore};
        let table = TableStore::load(fixture.store.join(".jj/repo/store/extra"), 20)
            .get_head()
            .unwrap();
        let encoded = table.get_value(squash_id.as_bytes()).unwrap().len();
        eprintln!("300x64 construction={construction:?} squash={squash_elapsed:?} rewrite={rewrite_elapsed:?} exact_successor={discovery_elapsed:?} receipt_count={} encoded_extras_bytes={encoded}", expected.len());
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            eprintln!(
                "resource {}",
                status
                    .lines()
                    .find(|line| line.starts_with("VmHWM:"))
                    .unwrap_or("VmHWM unavailable")
            );
        }
    }

    struct ReplayFixture {
        _home: TempDir,
        project: TempDir,
        jj: JjEnv,
        store: PathBuf,
    }

    impl ReplayFixture {
        fn new(conflict: bool) -> Option<Self> {
            let bin = jj_bin()?;
            let home = TempDir::new().unwrap();
            let project = TempDir::new().unwrap();
            init_project(project.path());
            std::fs::write(project.path().join("common.txt"), "original\n").unwrap();
            git(project.path(), &["add", "-A"]);
            git(project.path(), &["commit", "-qm", "common ancestor"]);
            git(project.path(), &["checkout", "-qb", "feature"]);
            let own_path = if conflict { "common.txt" } else { "owner.txt" };
            for (content, message) in [("owner one\n", "owner one"), ("owner two\n", "owner two")] {
                std::fs::write(project.path().join(own_path), content).unwrap();
                git(project.path(), &["add", "-A"]);
                git(project.path(), &["commit", "-qm", message]);
            }
            git(project.path(), &["checkout", "-q", "main"]);
            let base_path = if conflict { "common.txt" } else { "base.txt" };
            std::fs::write(project.path().join(base_path), "incoming\n").unwrap();
            git(project.path(), &["add", "-A"]);
            git(project.path(), &["commit", "-qm", "advanced base"]);
            let jj = JjEnv::resolve(&bin, home.path());
            let store = home.path().join("store");
            ensure_project_store(&jj, &store, project.path()).unwrap();
            Some(Self {
                _home: home,
                project,
                jj,
                store,
            })
        }

        fn run(&self, args: &[&str]) -> String {
            let mut args = args.to_vec();
            args.push("--ignore-working-copy");
            self.jj
                .run(&self.store, &args, "detached replay fixture")
                .unwrap()
        }

        fn snapshot(&self) -> BranchAdvanceSnapshot {
            capture_branch_advance(&self.store, "feature", "main").unwrap()
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn detached_replay_preserves_stack_and_never_publishes_during_compute() {
        let Some(fixture) = ReplayFixture::new(false) else {
            return;
        };
        let snapshot = fixture.snapshot();
        let head_before = snapshot.coordinate.head.clone();
        let base = snapshot.coordinate.base.clone();
        let old_tip = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&head_before).unwrap())
            .unwrap();
        let old_parent = snapshot
            .repo
            .store()
            .get_commit(&old_tip.parent_ids()[0])
            .unwrap();
        let before = operation_id(&fixture.jj, &fixture.store).unwrap();
        let candidate =
            compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(60))
                .unwrap_or_else(|error| panic!("{error:?}"));
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
            head_before
        );
        assert_eq!(
            git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
            head_before
        );
        assert_eq!(candidate.head.change_id(), old_tip.change_id());
        // Exercise Cairn's real settings loader, not jj-lib's test defaults.
        assert!(candidate
            .head
            .store_commit()
            .predecessors
            .contains(old_tip.id()));
        let parent = candidate
            .head
            .store()
            .get_commit(&candidate.head.parent_ids()[0])
            .unwrap();
        assert_eq!(parent.change_id(), old_parent.change_id());
        assert_eq!(
            parent.parent_ids(),
            &[CommitId::try_from_hex(&base).unwrap()]
        );
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{}:owner.txt", candidate.head())]
            ),
            "owner two"
        );
        assert_eq!(
            git_stdout(
                fixture.project.path(),
                &["show", &format!("{}:base.txt", candidate.head())]
            ),
            "incoming"
        );
        let local = install_branch_advance_local(&fixture.jj, candidate).unwrap();
        assert_eq!(
            operation_id(&fixture.jj, &fixture.store).unwrap(),
            local.accepted_operation.clone().unwrap()
        );
        assert_ne!(local.accepted_operation.as_deref(), Some(before.as_str()));
        assert_eq!(
            git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
            head_before,
            "local acceptance must not export before the durable witness is recorded"
        );
        assert!(
            super::super::object_lease::Reclamation::for_store(
                &fixture.store,
                std::time::Duration::ZERO
            )
            .is_err(),
            "the accepted install still holds its lease, so a reclamation waits for it"
        );
        let installed = export_installed_branch_advance(&fixture.jj, local);
        installed.export.unwrap();
        assert_ne!(installed.head, head_before);
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "main").unwrap(),
            base
        );
    }

    #[test]
    #[serial_test::serial(jj)]
    fn detached_conflict_and_timeout_leave_live_views_unchanged() {
        let Some(fixture) = ReplayFixture::new(true) else {
            return;
        };
        let before = operation_id(&fixture.jj, &fixture.store).unwrap();
        let snapshot = fixture.snapshot();
        let coordinate = snapshot.coordinate().clone();
        let outcome = compute_branch_advance(&fixture.jj, snapshot, None, Duration::from_secs(60));
        let Err(AdvanceComputeError::Conflict(diagnostic)) = outcome else {
            panic!("expected exact conflict refusal")
        };
        assert_eq!(diagnostic.ours.as_deref(), Some(coordinate.head.as_str()));
        assert_eq!(diagnostic.theirs.as_deref(), Some(coordinate.base.as_str()));
        assert_eq!(diagnostic.conflicting_paths(), vec!["common.txt"]);
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
            coordinate.head
        );
        assert_eq!(
            git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
            coordinate.head
        );
        assert!(matches!(
            compute_branch_advance(&fixture.jj, fixture.snapshot(), None, Duration::ZERO),
            Err(AdvanceComputeError::TimedOut)
        ));
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
    }

    /// Heal `branch` in place over `base_branch` with the detached heal engine
    /// alone (no rebase), then install and export the healed head.
    fn heal_and_install(jj: &JjEnv, store: &Path, branch: &str, base_branch: &str) -> AncestryHeal {
        let snapshot = capture_branch_advance(store, branch, base_branch).unwrap();
        let repo = snapshot.repo.clone();
        let commit = |hex: &str| {
            repo.store()
                .get_commit(&CommitId::try_from_hex(hex).unwrap())
                .unwrap()
        };
        let head = commit(&snapshot.coordinate.head);
        let base = commit(&snapshot.coordinate.base);
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
        let mut transaction = repo.start_transaction();
        let mut dropped = HashSet::new();
        let (healed, healing) = futures::executor::block_on(heal_branch(
            transaction.repo_mut(),
            &head,
            &base,
            &HashSet::new(),
            &mut dropped,
            &deadline,
            None,
        ))
        .unwrap();
        let mut dropped_commit_ids: Vec<String> = dropped.iter().map(CommitId::hex).collect();
        dropped_commit_ids.sort();
        let installed = install_branch_advance_exported(
            jj,
            BranchAdvanceCandidate {
                snapshot,
                head: healed,
                healing,
                dropped_commit_ids,
                stale_regenerable: Vec::new(),
                expires_at: deadline.expires_at,
            },
        )
        .unwrap();
        installed.export.unwrap();
        installed.healing
    }

    /// A child built on a hub's conflict-flagged commit that carries its OWN
    /// resolution (the CAIRN-2288 topology) must come through the hub's heal with
    /// its tree exactly as it was: the heal rewrites only the hub's own history,
    /// and never leaves the child newly conflicted.
    #[test]
    #[serial_test::serial(jj)]
    fn healing_a_hub_keeps_a_childs_own_resolution() {
        let Some(bin) = jj_bin() else {
            eprintln!("skipping healing_a_hub_keeps_a_childs_own_resolution: jj not resolvable");
            return;
        };
        let hub = crate::jj::tests::setup_wedged_hub(&bin);
        let child_tip = bookmark_commit(&hub.jj, &hub.store, hub.child).unwrap();
        let main_tip = bookmark_commit(&hub.jj, &hub.store, "main").unwrap();

        let heal = heal_and_install(&hub.jj, &hub.store, hub.int, "main");
        assert_eq!(heal.healed.len(), 1, "{heal:?}");
        assert!(conflicted_commits(
            &hub.jj,
            &hub.store,
            &format!("{main_tip}..bookmarks(exact:{:?})", hub.int)
        )
        .is_empty());
        assert!(
            !branch_has_conflict(&hub.jj, &hub.store, hub.child).unwrap(),
            "the child is not left conflicted"
        );
        assert_eq!(
            String::from_utf8_lossy(
                &file_show(&hub.jj, &hub.store, hub.child, "shared.rs").unwrap()
            ),
            "hub-resolved\n"
        );
        assert_eq!(
            String::from_utf8_lossy(
                &file_show(&hub.jj, &hub.store, hub.child, "child.rs").unwrap()
            ),
            "child-work\n"
        );
        assert!(
            hub.jj
                .run(
                    &hub.store,
                    &[
                        "diff",
                        "--from",
                        &child_tip,
                        "--to",
                        &format!("bookmarks(exact:{:?})", hub.child),
                        "--summary",
                        "--ignore-working-copy",
                    ],
                    "child tree",
                )
                .unwrap()
                .trim()
                .is_empty(),
            "the child's tree is exactly what it was"
        );
    }

    /// cairn/5326's specimen in miniature. A take-committed-tip replay restores
    /// the resolution into the TIP, so the commit where the conflict first arose
    /// stays conflict-flagged below it. Five commits, the third conflicting with
    /// main and the fifth the agent's committed resolution: the heal keeps
    /// commits one and two as the very same commits, puts the resolution in the
    /// third under its own message plus a note saying so, leaves the fourth's
    /// change and message alone, and drops and names the fifth, left empty once
    /// its content lives in the third.
    #[test]
    #[serial_test::serial(jj)]
    fn a_take_committed_tip_replay_heals_a_five_commit_branch_in_place() {
        use crate::jj::tests::{
            advance_main_shared, commit_summary, commits_oldest_first, description_of,
        };
        let Some(bin) = jj_bin() else {
            eprintln!("skipping a_take_committed_tip_replay_heals_a_five_commit_branch_in_place: jj not resolvable");
            return;
        };
        let home = TempDir::new().unwrap();
        let proj = TempDir::new().unwrap();
        let wts = TempDir::new().unwrap();
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("jj-stores").join("proj");
        provisioned_project(&bin, proj.path(), &store, &[]);

        let branch = "agent/cairn-5326-builder-0";
        let at = format!("bookmarks(exact:{branch:?})");
        let ws = wts.path().join("agent");
        add_workspace(&jj, &store, &ws, branch, "main", None).unwrap();
        for (file, content, message) in [
            ("one.rs", "one\n", "first: add one"),
            ("two.rs", "two\n", "second: add two"),
            ("shared.rs", "BRANCH-SIDE\n", "third: reword shared"),
            ("four.rs", "four\n", "fourth: add four"),
            (
                "shared.rs",
                "MAIN-SIDE plus branch\n",
                "fifth: take main's wording for shared",
            ),
        ] {
            std::fs::write(ws.join(file), content).unwrap();
            seal(&jj, &ws, message, None).unwrap();
        }
        let resolved_tip = bookmark_commit(&jj, &store, branch).unwrap();
        advance_main_shared(&jj, &store, wts.path(), "MAIN-SIDE\n");

        // The take-committed-tip replay, before any heal: every commit rebased
        // onto main, then the committed resolution restored into the tip alone.
        let run = |args: &[&str], context: &str| {
            let mut args = args.to_vec();
            args.push("--ignore-working-copy");
            jj.run(&store, &args, context).unwrap();
        };
        run(&["rebase", "-b", &at, "-o", "main"], "raw replay");
        run(
            &[
                "restore",
                "--from",
                &resolved_tip,
                "--into",
                &at,
                "--",
                "shared.rs",
            ],
            "restore the resolution into the tip",
        );
        let dest = bookmark_commit(&jj, &store, "main").unwrap();
        let range = format!("{dest}..{at}");
        let replayed = commits_oldest_first(&jj, &store, &range);
        assert_eq!(replayed.len(), 5);
        assert!(
            !conflicted_commits(&jj, &store, &range).is_empty(),
            "precondition: the replay leaves conflict-flagged history"
        );
        assert!(
            !branch_has_conflict(&jj, &store, branch).unwrap(),
            "precondition: under a clean tip"
        );

        let heal = heal_and_install(&jj, &store, branch, "main");
        assert_eq!(heal.healed.len(), 1, "{heal:?}");
        assert_eq!(heal.healed[0].paths, vec!["shared.rs".to_string()]);
        assert_eq!(heal.dropped.len(), 1, "{heal:?}");

        let healed = commits_oldest_first(&jj, &store, &range);
        let subjects: Vec<&str> = healed.iter().map(|(_, subject)| subject.as_str()).collect();
        assert_eq!(
            subjects,
            vec![
                "first: add one",
                "second: add two",
                "third: reword shared",
                "fourth: add four"
            ],
            "nothing is collapsed: every commit that still changes something keeps its place and message"
        );
        assert!(conflicted_commits(&jj, &store, &range).is_empty());

        for (commit, subject) in [&healed[0], &healed[1], &healed[3]] {
            assert_eq!(
                description_of(&jj, &store, commit).trim_end(),
                subject.as_str(),
                "a commit the heal did not change carries no note"
            );
        }
        assert_eq!(
            String::from_utf8_lossy(&file_show(&jj, &store, &healed[2].0, "shared.rs").unwrap()),
            "MAIN-SIDE plus branch\n",
            "the resolution lives in the commit where the conflict arose"
        );
        assert_eq!(commit_summary(&jj, &store, &healed[3].0), "A four.rs");
    }

    /// A branch of `prefix` commits touching only their own files, then `hot`
    /// commits that each rewrite one of `hot_paths` paths the base also changes
    /// AND a file of their own, then `tail` commits touching only their own
    /// files. Every commit keeps a change of its own, so a healed commit is never
    /// emptied away and retained history is paid for in full.
    ///
    /// The store holds the branch rebased onto `prior` (the base that changed the
    /// hot paths) with the original tip's resolution restored into the last hot
    /// commit: `hot - 1` conflict-flagged intermediate commits under a clean tip,
    /// which is how an owner's resolved branch is left. `main` is one unrelated
    /// commit past `prior`, so a replay onto `main` is a divergent-base replay
    /// that rebases every commit and then heals.
    struct HealFixture {
        _home: TempDir,
        project: TempDir,
        jj: JjEnv,
        store: PathBuf,
        total: usize,
        flagged: usize,
    }

    impl HealFixture {
        fn new(prefix: usize, hot: usize, tail: usize, hot_paths: usize) -> Option<Self> {
            assert!(hot >= 2 && hot_paths >= 1);
            let bin = jj_bin()?;
            let home = TempDir::new().unwrap();
            let project = TempDir::new().unwrap();
            let root = project.path();
            init_project(root);
            let hot_path = |index: usize| format!("hot{}.txt", index % hot_paths);
            for path in 0..hot_paths {
                std::fs::write(root.join(hot_path(path)), "original\n").unwrap();
            }
            git(root, &["add", "-A"]);
            git(root, &["commit", "-qm", "common ancestor"]);
            git(root, &["checkout", "-qb", "feature"]);
            let total = prefix + hot + tail;
            for index in 0..total {
                let hot_index = index.checked_sub(prefix).filter(|at| *at < hot);
                if let Some(at) = hot_index {
                    std::fs::write(root.join(hot_path(at)), format!("owner {at}\n")).unwrap();
                }
                std::fs::write(
                    root.join(format!("own{index}.txt")),
                    format!("own {index}\n"),
                )
                .unwrap();
                git(root, &["add", "-A"]);
                git(root, &["commit", "-qm", &format!("feature {index}")]);
            }
            git(root, &["checkout", "-q", "main"]);
            for path in 0..hot_paths {
                std::fs::write(root.join(hot_path(path)), "incoming\n").unwrap();
            }
            git(root, &["add", "-A"]);
            git(root, &["commit", "-qm", "advanced base"]);
            git(root, &["branch", "prior"]);
            std::fs::write(root.join("later.txt"), "later\n").unwrap();
            git(root, &["add", "-A"]);
            git(root, &["commit", "-qm", "unrelated later base"]);
            let jj = JjEnv::resolve(&bin, home.path());
            let store = home.path().join("store");
            ensure_project_store(&jj, &store, root).unwrap();
            let fixture = Self {
                _home: home,
                project,
                jj,
                store,
                total,
                flagged: hot - 1,
            };
            let original = bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap();
            fixture.run(&["rebase", "-b", "feature", "-o", "prior"]);
            // jj's revset parent operator, never Git's `~N`.
            let last_hot = format!("feature{}", "-".repeat(tail));
            let mut restore = vec![
                "restore".to_string(),
                "--from".to_string(),
                original,
                "--into".to_string(),
                last_hot,
                "--".to_string(),
            ];
            restore.extend((0..hot_paths).map(hot_path));
            fixture.run(&restore.iter().map(String::as_str).collect::<Vec<_>>());
            assert_eq!(
                conflicted_commits(&fixture.jj, &fixture.store, "prior..feature").len(),
                fixture.flagged,
                "the fixture leaves exactly the intermediate hot commits conflict-flagged"
            );
            Some(fixture)
        }

        fn run(&self, args: &[&str]) -> String {
            let mut args = args.to_vec();
            args.push("--ignore-working-copy");
            self.jj.run(&self.store, &args, "heal fixture").unwrap()
        }

        fn commands_built() -> usize {
            super::super::env::COMMANDS_BUILT.with(std::cell::Cell::get)
        }

        /// The heal alone on the already-rebased branch, as the engine runs it,
        /// asserting the heal contract. (milliseconds, jj commands, observation)
        fn direct_heal(&self) -> (f64, usize, ReplayCostObservation) {
            let snapshot = capture_branch_advance(&self.store, "feature", "prior").unwrap();
            let repo = snapshot.repo.clone();
            let commit = |hex: &str| {
                repo.store()
                    .get_commit(&CommitId::try_from_hex(hex).unwrap())
                    .unwrap()
            };
            let head = commit(&snapshot.coordinate.head);
            let base = commit(&snapshot.coordinate.base);
            let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
            let before = futures::executor::block_on(branch_commits(
                repo.as_ref(),
                head.id(),
                base.id(),
                &deadline,
                None,
            ))
            .unwrap();
            let clean_prefix: Vec<_> = before
                .iter()
                .take_while(|commit| !commit.has_conflict())
                .map(|commit| commit.id().clone())
                .collect();
            let mut transaction = repo.start_transaction();
            let probe = ReplayCostProbe::default();
            let commands = Self::commands_built();
            let started = Instant::now();
            let (healed, report) = futures::executor::block_on(heal_branch(
                transaction.repo_mut(),
                &head,
                &base,
                &HashSet::new(),
                &mut HashSet::new(),
                &deadline,
                Some(&probe),
            ))
            .unwrap();
            let millis = started.elapsed().as_secs_f64() * 1000.0;
            let commands = Self::commands_built() - commands;
            assert_eq!(healed.tree_ids(), head.tree_ids(), "the tip tree is exact");
            let after = futures::executor::block_on(branch_commits(
                transaction.repo(),
                healed.id(),
                base.id(),
                &deadline,
                None,
            ))
            .unwrap();
            assert!(after.iter().all(|commit| !commit.has_conflict()));
            assert_eq!(
                after.len(),
                self.total,
                "no commit with its own change is dropped"
            );
            assert_eq!(
                after[..clean_prefix.len()]
                    .iter()
                    .map(|commit| commit.id().clone())
                    .collect::<Vec<_>>(),
                clean_prefix,
                "the clean prefix keeps its commit ids"
            );
            // A commit whose conflict was only inherited is cured by rewriting
            // it onto its healed parent and needs no restore of its own.
            assert!(
                (1..=self.flagged).contains(&report.healed.len()),
                "{} healed of {} flagged",
                report.healed.len(),
                self.flagged
            );
            assert!(report.dropped.is_empty(), "{:?}", report.dropped);
            (millis, commands, probe.observation())
        }

        /// A divergent-base replay onto `main` under `budget`, from a fresh
        /// capture: (milliseconds, jj commands, observation, candidate).
        fn divergent_compute(
            &self,
            budget: impl Into<ComputeBudget>,
        ) -> (
            f64,
            usize,
            ReplayCostObservation,
            Result<BranchAdvanceCandidate, AdvanceComputeError>,
        ) {
            let probe = ReplayCostProbe::default();
            let snapshot = capture_branch_advance(&self.store, "feature", "main")
                .unwrap()
                .with_cost_probe(probe.clone());
            let commands = Self::commands_built();
            let started = Instant::now();
            let candidate = compute_branch_advance(&self.jj, snapshot, None, budget);
            let millis = started.elapsed().as_secs_f64() * 1000.0;
            (
                millis,
                Self::commands_built() - commands,
                probe.observation(),
                candidate,
            )
        }

        /// Install and export `candidate`, asserting the published branch:
        /// (milliseconds, jj commands).
        fn install_and_verify(&self, candidate: BranchAdvanceCandidate) -> (f64, usize) {
            let commands = Self::commands_built();
            let started = Instant::now();
            let local = install_branch_advance_local(&self.jj, candidate).unwrap();
            let installed = export_installed_branch_advance(&self.jj, local);
            let millis = started.elapsed().as_secs_f64() * 1000.0;
            let commands = Self::commands_built() - commands;
            installed.export.unwrap();
            let root = self.project.path();
            assert_eq!(
                git_stdout(root, &["rev-parse", "feature"]),
                installed.head,
                "the exported Git ref is the installed head"
            );
            assert!(
                conflicted_commits(&self.jj, &self.store, "main..feature").is_empty(),
                "no conflict-flagged commit remains in the published ancestry"
            );
            assert_eq!(
                self.run(&[
                    "log",
                    "-r",
                    "main..feature & empty()",
                    "--no-graph",
                    "-T",
                    "commit_id"
                ])
                .trim(),
                "",
                "no retained commit was emptied"
            );
            for index in 0..self.total {
                let back = self.total - 1 - index;
                assert_eq!(
                    git_stdout(root, &["show", &format!("feature~{back}:own{index}.txt")]),
                    format!("own {index}"),
                    "commit {index} keeps its unrelated change"
                );
            }
            assert_eq!(git_stdout(root, &["show", "feature:later.txt"]), "later");
            (millis, commands)
        }
    }

    /// The native heal on a realistic shape: conflict-flagged commits that each
    /// keep a change of their own, a clean prefix, two hot paths, and a base
    /// that diverged again since. It never spawns a jj command per commit, keeps
    /// the exact tip tree and the clean prefix's ids, preserves every
    /// intermediate commit's unrelated change, reports each healed commit, and
    /// publishes a conflict-free ancestry whose Git ref is the installed head.
    #[test]
    #[serial_test::serial(jj)]
    fn native_heal_keeps_retained_history_exact_and_spawns_no_cli_per_commit() {
        let Some(fixture) = HealFixture::new(2, 6, 2, 2) else {
            return;
        };
        let (_, heal_commands, healed) = fixture.direct_heal();
        assert_eq!(heal_commands, 0, "the heal is native: no jj command at all");
        assert_eq!(healed.flagged_after_rebase, Some(5));
        assert_eq!(healed.affected_paths, Some(2));
        assert!((1..=5).contains(&healed.restored_commits), "{healed:?}");
        assert_eq!(healed.phase, Some(ComputePhase::Heal));

        let (_, compute_commands, observed, candidate) =
            fixture.divergent_compute(Duration::from_secs(60));
        let candidate = candidate.unwrap_or_else(|error| panic!("{error:?}"));
        assert!(
            compute_commands <= 2,
            "computation spawns a constant handful of jj commands, not one per commit: \
             {compute_commands}"
        );
        assert_eq!(observed.phase, Some(ComputePhase::Done));
        assert_eq!(observed.branch_commits, Some(10));
        assert_eq!(observed.flagged_in_history, Some(5));
        assert_eq!(observed.flagged_after_rebase, Some(5));
        assert_eq!(observed.affected_paths, Some(2));
        assert!(observed.rebase_ms.is_some() && observed.heal_ms.is_some());
        assert!((1..=5).contains(&candidate.healing.healed.len()));
        assert!(candidate.healing.dropped.is_empty());
        fixture.install_and_verify(candidate);
    }

    /// A computation that runs out of budget still reports where it was.
    #[test]
    #[serial_test::serial(jj)]
    fn an_exhausted_computation_reports_the_phase_it_reached() {
        let Some(fixture) = HealFixture::new(0, 3, 0, 1) else {
            return;
        };
        let before = operation_id(&fixture.jj, &fixture.store).unwrap();
        let live = bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap();
        let git_before = git_stdout(fixture.project.path(), &["rev-parse", "feature"]);
        for (step, phase) in [
            ("advance: hidden commit written", ComputePhase::Rebase),
            ("advance: before classification", ComputePhase::Validate),
            ("ancestry heal: commit resolved", ComputePhase::Heal),
        ] {
            let budget = ReplayBudget::expire_at(&fixture.store, step);
            // Even a zero wall-clock allowance cannot expire before the step:
            // only the injected budget decides when this computation expires.
            let (_, _, observed, outcome) = fixture.divergent_compute(Duration::ZERO);
            assert!(
                budget.reached(),
                "the injected boundary was not reached: {step}"
            );
            let error = match outcome {
                Err(AdvanceComputeError::TimedOut) => AdvanceComputeError::TimedOut,
                Err(other) => panic!("{step}: expected timeout, got {other:?}"),
                Ok(_) => panic!("{step}: an expired replay must not produce a candidate"),
            };
            assert_eq!(
                reconcile_failure_kind(&error.to_string()),
                RECONCILE_TIMEOUT
            );
            assert_eq!(observed.phase, Some(phase), "{step}");
            assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
            assert_eq!(
                bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
                live,
                "{step}: no partially replayed or healed tip is installed"
            );
            assert_eq!(
                git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
                git_before,
                "{step}: no partial result is exported"
            );
        }
        // The live replay adapter must preserve the native timeout,
        // not turn an interrupted ancestry heal into a conflict diagnostic.
        let budget = ReplayBudget::expire_at(&fixture.store, "ancestry heal: commit resolved");
        let error =
            super::super::rebase_branch_onto(&fixture.jj, &fixture.store, "feature", "main")
                .unwrap_err();
        assert!(budget.reached());
        assert_eq!(reconcile_failure_kind(&error), RECONCILE_TIMEOUT);
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "feature").unwrap(),
            live
        );
        assert_eq!(
            git_stdout(fixture.project.path(), &["rev-parse", "feature"]),
            git_before
        );
        assert_eq!(
            conflicted_commits(&fixture.jj, &fixture.store, "prior..feature").len(),
            2,
            "the original history is untouched"
        );
    }

    /// cairn/6019's specimen in miniature. The branch changes a file main also
    /// changed, then integrates main's version by content (one parent, not a
    /// merge), then carries an empty commit and one unrelated commit. Rebased
    /// onto main with the committed tip taken, the branch's change and its
    /// integration are both conflict-flagged under a clean tip. Rebasing each
    /// commit's diff onto its healed parent turned the integration clean (its
    /// diff re-applied over the resolution resolves to the resolution) and so
    /// left it unrepaired, and the descendants then re-applied main's change in
    /// reverse: the tip came out clean but reverted. Every commit the heal does
    /// not repair must keep its exact pre-heal tree.
    #[test]
    #[serial_test::serial(jj)]
    fn a_heal_keeps_clean_descendants_exact_after_an_integrated_main_resolution() {
        let Some(bin) = jj_bin() else {
            return;
        };
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        let root = project.path();
        init_project(root);
        let commit = |file: &str, content: &str, message: &str| {
            std::fs::write(root.join(file), content).unwrap();
            git(root, &["add", "-A"]);
            git(root, &["commit", "-qm", message]);
        };
        let integrated = "start\nnew\nend\nhelper\nold1\nold2\nextra\n";
        commit("file.txt", "start\nold1\nold2\nend\n", "common ancestor");
        git(root, &["checkout", "-qb", "feature"]);
        commit(
            "file.txt",
            "start\nold1\nold2\nextra\nend\n",
            "branch change",
        );
        commit("file.txt", integrated, "integrate main");
        git(
            root,
            &["commit", "-q", "--allow-empty", "-m", "empty follow-up"],
        );
        commit("other.txt", "other\n", "unrelated tail");
        git(root, &["checkout", "-q", "main"]);
        commit("file.txt", "start\nnew\nend\n", "main change");
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("store");
        ensure_project_store(&jj, &store, root).unwrap();
        let run = |args: &[&str]| {
            let mut args = args.to_vec();
            args.push("--ignore-working-copy");
            jj.run(&store, &args, "integrated heal fixture").unwrap()
        };
        let original = bookmark_commit(&jj, &store, "feature").unwrap();
        run(&["rebase", "-b", "feature", "-o", "main"]);
        // Take the committed tip: the resolution is restored into the tip only.
        run(&[
            "restore", "--from", &original, "--into", "feature", "--", "file.txt",
        ]);

        let snapshot = capture_branch_advance(&store, "feature", "main").unwrap();
        let repo = snapshot.repo.clone();
        let load = |hex: &str| {
            repo.store()
                .get_commit(&CommitId::try_from_hex(hex).unwrap())
                .unwrap()
        };
        let head = load(&snapshot.coordinate.head);
        let base = load(&snapshot.coordinate.base);
        let deadline = Deadline::at(Instant::now() + Duration::from_secs(60));
        let before = futures::executor::block_on(branch_commits(
            repo.as_ref(),
            head.id(),
            base.id(),
            &deadline,
            None,
        ))
        .unwrap();
        assert_eq!(
            before
                .iter()
                .map(|commit| commit.has_conflict())
                .collect::<Vec<_>>(),
            vec![true, true, true, false],
            "precondition: the change, its integration and the empty commit are flagged under a clean tip"
        );
        let mut transaction = repo.start_transaction();
        let (healed, report) = futures::executor::block_on(heal_branch(
            transaction.repo_mut(),
            &head,
            &base,
            &HashSet::new(),
            &mut HashSet::new(),
            &deadline,
            None,
        ))
        .unwrap_or_else(|error| panic!("the heal is exact: {error}"));
        assert_eq!(healed.tree_ids(), head.tree_ids(), "the tip tree is exact");
        let after = futures::executor::block_on(branch_commits(
            transaction.repo(),
            healed.id(),
            base.id(),
            &deadline,
            None,
        ))
        .unwrap();
        assert!(after.iter().all(|commit| !commit.has_conflict()));
        for commit in &after {
            let pre = before
                .iter()
                .find(|old| old.change_id() == commit.change_id())
                .expect("every surviving commit has its pre-heal version");
            if !pre.has_conflict() {
                assert_eq!(
                    commit.tree_ids(),
                    pre.tree_ids(),
                    "`{}` was clean before the heal and keeps its exact tree",
                    commit.description().trim_end()
                );
            }
        }
        let path = RepoPathBuf::from_internal_string("file.txt").unwrap();
        let tip_file = futures::executor::block_on(healed.tree().path_value(&path)).unwrap();
        let main_file = futures::executor::block_on(head.tree().path_value(&path)).unwrap();
        assert_eq!(tip_file, main_file, "the tip keeps main's change");
        assert_eq!(
            report
                .healed
                .iter()
                .flat_map(|commit| commit.paths.clone())
                .collect::<Vec<_>>(),
            vec!["file.txt".to_string()],
            "{report:?}"
        );
    }

    /// Construct a hidden object without publishing a transaction. Production
    /// candidates will additionally run replay, heal and publication guards.
    fn hidden_candidate(snapshot: BranchAdvanceSnapshot) -> BranchAdvanceCandidate {
        let head = block_on(async {
            let id = CommitId::try_from_hex(&snapshot.coordinate.head).unwrap();
            let old = snapshot.repo.store().get_commit(&id).unwrap();
            let mut transaction = snapshot.repo.start_transaction();
            transaction
                .repo_mut()
                .new_commit(vec![id], old.tree())
                .set_description("detached candidate fixture")
                .detach()
                .write_hidden()
                .await
                .map_err(|error| error.to_string())
        })
        .unwrap();
        BranchAdvanceCandidate {
            snapshot,
            head,
            healing: Default::default(),
            dropped_commit_ids: Vec::new(),
            stale_regenerable: Vec::new(),
            expires_at: Some(Instant::now() + std::time::Duration::from_secs(60)),
        }
    }

    #[test]
    #[serial_test::serial(jj)]
    fn installer_rejects_owner_and_base_races_and_preserves_other_branches() {
        let Some(bin) = jj_bin() else { return };
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("store");
        provisioned_project(&bin, project.path(), &store, &[]);
        let run = |args: &[&str]| {
            let mut args = args.to_vec();
            args.push("--ignore-working-copy");
            jj.run(&store, &args, "advance installer fixture").unwrap()
        };
        run(&["bookmark", "set", "feature", "-r", "main"]);
        let before = operation_id(&jj, &store).unwrap();
        let candidate =
            hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
        assert_eq!(
            operation_id(&jj, &store).unwrap(),
            before,
            "hidden compute must not publish"
        );
        run(&["new", "main", "--no-edit", "-m", "owner commit"]);
        let owner = run(&[
            "log",
            "-r",
            "latest(children(main))",
            "--no-graph",
            "-T",
            "commit_id",
        ]);
        run(&["bookmark", "set", "feature", "-r", &owner]);
        assert!(matches!(
            install_branch_advance_exported(&jj, candidate),
            Err(AdvanceInstallError::CoordinatesChanged)
        ));
        assert_eq!(bookmark_commit(&jj, &store, "feature").unwrap(), owner);

        let candidate =
            hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
        run(&["bookmark", "set", "main", "-r", &owner]);
        assert!(matches!(
            install_branch_advance_exported(&jj, candidate),
            Err(AdvanceInstallError::CoordinatesChanged)
        ));
        assert_eq!(bookmark_commit(&jj, &store, "feature").unwrap(), owner);

        let mut candidate =
            hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
        let outer = Instant::now();
        assert_eq!(
            Deadline::new(ComputeBudget::Unbounded, Some(outer)).expires_at,
            Some(outer),
        );
        candidate.expires_at = Deadline::new(ComputeBudget::Unbounded, None).expires_at;
        assert!(candidate.expires_at.is_none());
        let head = candidate.head();
        run(&["bookmark", "set", "other", "-r", &owner]);
        let installed = install_branch_advance_exported(&jj, candidate).unwrap();
        assert_eq!(installed.head, head);
        installed.export.unwrap();
        assert_eq!(bookmark_commit(&jj, &store, "feature").unwrap(), head);
        assert_eq!(bookmark_commit(&jj, &store, "other").unwrap(), owner);
        assert_eq!(bookmark_commit(&jj, &store, "main").unwrap(), owner);
        assert_eq!(
            git_stdout(project.path(), &["rev-parse", "refs/heads/feature"]),
            head
        );

        let mut invalid =
            hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
        let base = invalid
            .snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&invalid.coordinate().base).unwrap())
            .unwrap();
        invalid.head = invalid
            .snapshot
            .repo
            .store()
            .get_commit(&base.parent_ids()[0])
            .unwrap();
        let before_invalid = operation_id(&jj, &store).unwrap();
        assert!(matches!(install_branch_advance_exported(&jj, invalid),
            Err(AdvanceInstallError::Repository(error)) if error.contains("does not include its captured base")));
        assert_eq!(operation_id(&jj, &store).unwrap(), before_invalid);

        let mut candidate =
            hidden_candidate(capture_branch_advance(&store, "feature", "main").unwrap());
        candidate.expires_at = Some(Instant::now());
        let before = operation_id(&jj, &store).unwrap();
        assert!(matches!(
            install_branch_advance_exported(&jj, candidate),
            Err(AdvanceInstallError::Expired)
        ));
        assert_eq!(operation_id(&jj, &store).unwrap(), before);
    }

    #[test]
    #[ignore = "resource evidence: 165 sources across 30 production carries"]
    #[serial_test::serial(jj)]
    fn real_replay_165_by_30_preserves_exact_dormant_child_proof() {
        let fixture = ReplayFixture::new(false).expect("bundled jj required for replay evidence");
        let started = Instant::now();
        let budget = Duration::from_secs(60);
        let inherited = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let base = repo
                .store()
                .get_commit(&normal_target(&repo, "main").unwrap())
                .unwrap();
            let mut tx = repo.start_transaction();
            let source = fixture_commit(tx.repo_mut(), &base, "inherited.txt", "inherited\n").await;
            tx.repo_mut().add_head(&source).await.unwrap();
            tx.repo_mut().set_local_bookmark_target(
                RefName::new("feature"),
                RefTarget::normal(source.id().clone()),
            );
            tx.commit("seed inherited squash proof").await.unwrap();
            source.id().clone()
        });
        let (seed, _) =
            compute_branch_squash(&fixture.jj, fixture.snapshot(), "inherited squash", budget)
                .unwrap();
        install_branch_advance_local(&fixture.jj, seed).unwrap();
        let (original, child) = futures::executor::block_on(async {
            let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
            let mut source = repo
                .store()
                .get_commit(&normal_target(&repo, "feature").unwrap())
                .unwrap();
            let fork = source.clone();
            let mut original = vec![source.id().clone()];
            let mut tx = repo.start_transaction();
            for n in 0..162 {
                source = fixture_commit(
                    tx.repo_mut(),
                    &source,
                    "source.txt",
                    &format!("source {n}\n"),
                )
                .await;
                original.push(source.id().clone());
            }
            let arm = fixture_commit(tx.repo_mut(), &fork, "arm.txt", "merged arm\n").await;
            original.push(arm.id().clone());
            let combined = fixture_commit(tx.repo_mut(), &source, "arm.txt", "merged arm\n").await;
            source = tx
                .repo_mut()
                .new_commit(vec![source.id().clone(), arm.id().clone()], combined.tree())
                .set_description("merge source arm")
                .detach()
                .write_hidden()
                .await
                .unwrap();
            original.push(source.id().clone());
            let child =
                fixture_commit(tx.repo_mut(), &source, "child.txt", "dormant own suffix\n").await;
            for (name, commit) in [
                ("feature", &source),
                ("child", &child),
                ("dormant-copy", &child),
            ] {
                tx.repo_mut().add_head(commit).await.unwrap();
                tx.repo_mut().set_local_bookmark_target(
                    RefName::new(name),
                    RefTarget::normal(commit.id().clone()),
                );
            }
            tx.repo_mut().set_remote_bookmark(
                RefName::new("child").to_remote_symbol(jj_lib::ref_name::RemoteName::new("origin")),
                jj_lib::op_store::RemoteRef {
                    target: RefTarget::normal(child.id().clone()),
                    state: jj_lib::op_store::RemoteRefState::Tracked,
                },
            );
            tx.commit("seed 165 sources and dormant children")
                .await
                .unwrap();
            (original, child)
        });
        assert_eq!(original.len(), 165);
        let mut generations = original.iter().cloned().collect::<HashSet<_>>();
        let carry_started = Instant::now();
        for n in 0..30 {
            futures::executor::block_on(async {
                let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
                let base = repo
                    .store()
                    .get_commit(&normal_target(&repo, "main").unwrap())
                    .unwrap();
                let mut tx = repo.start_transaction();
                let base = fixture_commit(
                    tx.repo_mut(),
                    &base,
                    "base.txt",
                    &format!("base carry {n}\n"),
                )
                .await;
                tx.repo_mut().add_head(&base).await.unwrap();
                tx.repo_mut().set_local_bookmark_target(
                    RefName::new("main"),
                    RefTarget::normal(base.id().clone()),
                );
                tx.commit("advance base for production carry")
                    .await
                    .unwrap();
            });
            let snapshot = fixture
                .snapshot()
                .with_dependent_bookmarks(vec!["child".into(), "dormant-copy".into()]);
            let candidate = compute_branch_advance(&fixture.jj, snapshot, None, budget).unwrap();
            assert!(candidate.dropped_commit_ids().is_empty());
            install_branch_advance_local(&fixture.jj, candidate).unwrap();
            // Detached objects are not in the captured immutable index. Record
            // each generation only after the production installer indexes it.
            let installed = fixture.snapshot();
            let deadline = Deadline::at(Instant::now() + budget);
            let commits = futures::executor::block_on(branch_commits(
                installed.repo.as_ref(),
                &CommitId::try_from_hex(&installed.coordinate.head).unwrap(),
                &CommitId::try_from_hex(&installed.coordinate.base).unwrap(),
                &deadline,
                None,
            ))
            .unwrap();
            assert_eq!(commits.len(), 165);
            generations.extend(commits.iter().map(|commit| commit.id().clone()));
        }
        let carry_elapsed = carry_started.elapsed();
        let snapshot = fixture
            .snapshot()
            .with_dependent_bookmarks(vec!["child".into(), "dormant-copy".into()]);
        let base = CommitId::try_from_hex(&snapshot.coordinate.base).unwrap();
        let source = snapshot
            .repo
            .store()
            .get_commit(&CommitId::try_from_hex(&snapshot.coordinate.head).unwrap())
            .unwrap();
        let deadline = Deadline::at(Instant::now() + budget);
        let commits = futures::executor::block_on(branch_commits(
            snapshot.repo.as_ref(),
            source.id(),
            &base,
            &deadline,
            None,
        ))
        .unwrap();
        let mut expected = HashSet::new();
        for commit in &commits {
            expected.insert(commit.id().clone());
            for predecessor in &commit.store_commit().predecessors {
                if !snapshot.repo.index().has_id(predecessor).unwrap()
                    || !snapshot
                        .repo
                        .index()
                        .checked_is_ancestor(predecessor, &base)
                        .unwrap()
                {
                    expected.insert(predecessor.clone());
                }
            }
        }
        assert!(
            expected.len() > 4096,
            "must reproduce the former receipt ceiling"
        );
        assert!(
            generations.is_subset(&expected),
            "every retained generation must survive"
        );
        assert!(
            expected.contains(&inherited),
            "nested squash proof survives carries"
        );
        let before = operation_id(&fixture.jj, &fixture.store).unwrap();
        let squash_started = Instant::now();
        let (squash, _) =
            compute_branch_squash(&fixture.jj, snapshot, "land real replay workload", budget)
                .unwrap();
        let squash_elapsed = squash_started.elapsed();
        assert_eq!(squash.head.parent_ids(), &[base]);
        assert_eq!(squash.head.tree_ids(), source.tree_ids());
        assert!(squash.dropped_commit_ids().is_empty());
        assert_eq!(
            squash
                .head
                .store_commit()
                .predecessors
                .iter()
                .cloned()
                .collect::<HashSet<_>>(),
            expected
        );
        assert_eq!(operation_id(&fixture.jj, &fixture.store).unwrap(), before);
        assert_eq!(
            bookmark_commit(&fixture.jj, &fixture.store, "child").unwrap(),
            child.id().hex()
        );
        let squash_id = squash.head.id().clone();
        use jj_lib::stacked_table::{TableSegment, TableStore};
        let extras = TableStore::load(fixture.store.join(".jj/repo/store/extra"), 20);
        let extras_head = extras.get_head().unwrap();
        let extras_bytes = extras_head.get_value(squash_id.as_bytes()).unwrap().len();
        assert!(extras_bytes > expected.len() * 20);
        eprintln!("real-replay protobuf_extras_bytes={extras_bytes}");
        let encoded = std::process::Command::new("git")
            .arg("-C")
            .arg(fixture.project.path())
            .args(["cat-file", "-s", &squash_id.hex()])
            .output()
            .unwrap();
        assert!(encoded.status.success());
        eprintln!("real-replay receipts={} carries={carry_elapsed:?} squash={squash_elapsed:?} git_commit_bytes={}",
            expected.len(), String::from_utf8_lossy(&encoded.stdout).trim());
        install_branch_advance_local(&fixture.jj, squash).unwrap();
        for pass in 0..2 {
            if pass == 1 {
                futures::executor::block_on(async {
                    let repo = crate::load_repo_at_head(&fixture.store).await.unwrap();
                    let base = repo
                        .store()
                        .get_commit(&normal_target(&repo, "main").unwrap())
                        .unwrap();
                    let mut tx = repo.start_transaction();
                    let base =
                        fixture_commit(tx.repo_mut(), &base, "base.txt", "after squash\n").await;
                    tx.repo_mut().add_head(&base).await.unwrap();
                    tx.repo_mut().set_local_bookmark_target(
                        RefName::new("main"),
                        RefTarget::normal(base.id().clone()),
                    );
                    tx.commit("advance base for squash rewrite").await.unwrap();
                });
                let rewrite_started = Instant::now();
                let candidate = compute_branch_advance(
                    &fixture.jj,
                    fixture
                        .snapshot()
                        .with_dependent_bookmarks(vec!["child".into(), "dormant-copy".into()]),
                    None,
                    budget,
                )
                .unwrap();
                let retained = candidate
                    .head
                    .store_commit()
                    .predecessors
                    .iter()
                    .cloned()
                    .collect::<HashSet<_>>();
                assert!(expected.is_subset(&retained));
                install_branch_advance_local(&fixture.jj, candidate).unwrap();
                eprintln!("real-replay squash rewrite={:?}", rewrite_started.elapsed());
            }
            let discovery_started = Instant::now();
            let snapshot = capture_branch_advance(&fixture.store, "child", "feature")
                .unwrap()
                .with_dependent_bookmarks(vec!["dormant-copy".into()]);
            let base = snapshot
                .repo
                .store()
                .get_commit(&normal_target(&snapshot.repo, "feature").unwrap())
                .unwrap();
            let deadline = Deadline::at(Instant::now() + budget);
            let commits = futures::executor::block_on(branch_commits(
                snapshot.repo.as_ref(),
                child.id(),
                base.id(),
                &deadline,
                None,
            ))
            .unwrap();
            let (_, mapping) = futures::executor::block_on(replay_boundaries(
                &snapshot, &commits, &child, &base, &deadline,
            ))
            .unwrap();
            for id in &original {
                assert_eq!(
                    mapping.get(id),
                    Some(base.id()),
                    "exact prefix mapping for {}",
                    id.hex()
                );
            }
            let candidate = compute_branch_advance(&fixture.jj, snapshot, None, budget).unwrap();
            assert_eq!(candidate.head.change_id(), child.change_id());
            assert_eq!(candidate.head.parent_ids(), &[base.id().clone()]);
            assert_eq!(
                candidate
                    .dropped_commit_ids()
                    .iter()
                    .cloned()
                    .collect::<HashSet<_>>(),
                original.iter().map(CommitId::hex).collect::<HashSet<_>>()
            );
            let path = RepoPathBuf::from_internal_string("child.txt").unwrap();
            let mut tree = MergedTreeBuilder::new(base.tree());
            tree.set_or_remove(
                path.clone(),
                futures::executor::block_on(child.tree().path_value(&path)).unwrap(),
            );
            assert_eq!(
                candidate.head.tree_ids(),
                futures::executor::block_on(tree.write_tree())
                    .unwrap()
                    .tree_ids()
            );
            assert_eq!(
                bookmark_commit(&fixture.jj, &fixture.store, "child").unwrap(),
                child.id().hex()
            );
            assert_eq!(
                bookmark_commit(&fixture.jj, &fixture.store, "dormant-copy").unwrap(),
                child.id().hex()
            );
            // Keep the child dormant for recognition after the squash rewrite.
            if pass == 1 {
                let accepted = install_branch_advance_local(&fixture.jj, candidate).unwrap();
                assert_eq!(
                    accepted
                        .dropped_commit_ids
                        .iter()
                        .cloned()
                        .collect::<HashSet<_>>(),
                    original.iter().map(CommitId::hex).collect::<HashSet<_>>()
                );
                let accepted_proof = AcceptedAdvanceDrops {
                    head_after: accepted.head.clone(),
                    dropped_commit_ids: accepted.dropped_commit_ids.clone(),
                };
                assert!(origin_copy_is_superseded_with_accepted(
                    &fixture.jj,
                    &fixture.store,
                    "child",
                    &accepted.head,
                    &child.id().hex(),
                    &[accepted_proof],
                    budget,
                )
                .unwrap());
                assert_eq!(
                    bookmark_commit(&fixture.jj, &fixture.store, "dormant-copy").unwrap(),
                    child.id().hex()
                );
            }
            eprintln!(
                "real-replay discovery pass={pass} elapsed={:?}",
                discovery_started.elapsed()
            );
        }
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            for line in status
                .lines()
                .filter(|line| line.starts_with("VmHWM:") || line.starts_with("VmRSS:"))
            {
                eprintln!("real-replay process memory {line}");
            }
        }
        eprintln!("real-replay total={:?}", started.elapsed());
    }

    #[test]
    #[serial_test::serial(jj)]
    fn snapshot_is_literal_and_compares_both_coordinates() {
        let Some(bin) = jj_bin() else { return };
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        let jj = JjEnv::resolve(&bin, home.path());
        let store = home.path().join("store");
        provisioned_project(&bin, project.path(), &store, &[]);
        let run = |args: &[&str]| {
            let mut args = args.to_vec();
            args.push("--ignore-working-copy");
            jj.run(&store, &args, "advance snapshot fixture").unwrap()
        };
        run(&["bookmark", "set", "feature", "-r", "main"]);
        let before = operation_id(&jj, &store).unwrap();
        let snapshot = capture_branch_advance(&store, "feature", "main").unwrap();
        assert_eq!(snapshot.operation(), before);
        assert_eq!(operation_id(&jj, &store).unwrap(), before);
        assert!(snapshot.coordinates_match().unwrap());
        let old_head = snapshot.coordinate().head.clone();
        run(&["new", "main", "--no-edit", "-m", "owner commit"]);
        let owner = run(&[
            "log",
            "-r",
            "latest(children(main))",
            "--no-graph",
            "-T",
            "commit_id",
        ]);
        run(&["bookmark", "set", "feature", "-r", &owner]);
        assert!(!snapshot.coordinates_match().unwrap());
        assert_eq!(snapshot.coordinate().head, old_head);
        drop(snapshot);

        let snapshot = capture_branch_advance(&store, "feature", "main").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        let cutoff = SystemTime::now();
        std::thread::sleep(std::time::Duration::from_millis(20));
        run(&["bookmark", "set", "main", "-r", &owner]);
        assert!(!snapshot.coordinates_match().unwrap());
        assert_eq!(bookmark_commit(&jj, &store, "feature").unwrap(), owner);
        // The truncation's swap orphans the snapshot's operation and holds
        // off no lease.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
        let mut prepared = prepare_operation_log_truncation(&store, cutoff, deadline)
            .unwrap()
            .expect("an operation inside the window to rewrite");
        let head = operation_id(&jj, &store).unwrap();
        prepared.finish(deadline, &()).unwrap();
        assert_ne!(operation_id(&jj, &store).unwrap(), head);
        // The collection waits for the snapshot, older than itself, so the
        // orphaned operation it captured stays readable until it is dropped.
        let collecting = std::thread::spawn({
            let store = store.clone();
            move || {
                let now = SystemTime::now() + std::time::Duration::from_secs(60);
                collect_store_garbage(&store, now, now, now)
            }
        });
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(!collecting.is_finished(), "the older snapshot holds it");
        // A capture during the collection is granted at once.
        let started = std::time::Instant::now();
        let during = capture_branch_advance(&store, "feature", "main").unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        run(&["log", "--at-op", &snapshot.operation(), "-r", "main"]);
        drop(snapshot);
        collecting.join().unwrap().unwrap();
        assert!(during.coordinates_match().unwrap());
        run(&["log", "--at-op", &during.operation(), "-r", "main"]);
    }
}
