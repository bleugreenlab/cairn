use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use cairn_db::turso::params;
use cairn_platform::stack::off_frame;

use super::{
    advance_sibling_durable_base, append_conflict_diagnostic, branch_owners,
    compare_replayed_patch_bounded, load_on_branch_jobs, load_project_default_branch,
    load_project_repo_path, load_reconcile_quarantine, mark_publication_unconfirmed,
    materialize_markers_for_branch, persist_reconcile_item, quarantine_blocks_automatic_replay,
    record_reconcile_timeout, refresh_residencies_for_branch, release_reconcile_quarantine,
    release_timeout_cooldown_at, ReconcileItemUpdate, DELEGATOR_ON_BRANCH_JOIN, LIVE_JOB_PREDICATE,
    OWNS_BRANCH,
};
use crate::messages::delivery::{
    latest_run_for_job, queue_latest_system_direct, queue_system_direct_once,
    queue_system_direct_once_to_job,
};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::conflict_session::{
    close_open_sessions_for_branch, load_active_session, record_conflict_session,
    record_marker_state, supersede_stale_sessions, ConflictSession, IncomingIdentity, MarkerState,
};
use crate::orchestrator::{JjStoreGuard, Orchestrator, StoreLockClass};
use cairn_core_base::storage::{LocalDb, RowExt};

pub const PREPARATION_ATTEMPTS: u32 = cairn_core_base::project_config_store::PUBLICATION_ATTEMPTS;

pub(crate) const DEFAULT_LOCK_WAIT: Duration = crate::orchestrator::STORE_LOCK_TIMEOUT;

#[doc(hidden)]
pub const CHECK_REQUEST_COMPUTE_BUDGET: Duration = super::replay_requests::EXPLICIT_REPLAY_BUDGET;

const EXPORT_RECOVERY_BUDGET: Duration = Duration::from_secs(30);

const RESIDENCY_REFRESH_BUDGET: Duration = Duration::from_secs(30);
const PATCH_COMPARE_BUDGET: Duration = Duration::from_secs(30);

#[doc(hidden)]
pub const OUTCOME_EXPORT_PENDING: &str = "export_pending";
const OUTCOME_EXPORTED: &str = "exported";
#[doc(hidden)]
pub const OUTCOME_EXPORT_SUPERSEDED: &str = "export_superseded";
const OUTCOME_CHECK_CONFLICT: &str = "check_conflict";
const OUTCOME_CONFLICTED: &str = "conflicted";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreparationPurpose {
    OwnerCommit,
    OwnerMerge,
    Check,
    Run,
}

impl PreparationPurpose {
    #[doc(hidden)]
    pub fn actionable(self) -> bool {
        matches!(self, Self::OwnerCommit | Self::OwnerMerge)
    }

    fn label(self) -> &'static str {
        match self {
            Self::OwnerCommit => "commit",
            Self::OwnerMerge => "merge",
            Self::Check => "check",
            Self::Run => "branch run",
        }
    }
}

impl PreparationRequest {
    fn trigger(&self) -> String {
        if let Some(named) = &self.check_request {
            return format!("check request {named}");
        }
        if self.capturing_review_of.is_some() {
            return "your turn-end checks".to_string();
        }
        match self.purpose {
            PreparationPurpose::OwnerCommit => "a commit",
            PreparationPurpose::OwnerMerge => "a merge",
            PreparationPurpose::Check => "a check",
            PreparationPurpose::Run => "a `run branch:`",
        }
        .to_string()
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl PreparationRequest {
    pub fn compute_budget(&self) -> Option<Duration> {
        self.compute_budget
    }

    pub fn purpose(&self) -> PreparationPurpose {
        self.purpose
    }

    pub fn target_override(&self) -> Option<&str> {
        self.target_override.as_deref()
    }
}

#[derive(Clone)]
pub struct PreparationRequest {
    pub(crate) project_id: String,
    pub(crate) branch: String,
    pub(crate) owner_job_id: Option<String>,
    pub(crate) target_override: Option<String>,
    pub(crate) sealed: Option<crate::runs::publication::SealedPublication>,
    pub(crate) purpose: PreparationPurpose,
    pub(crate) compute_budget: Option<Duration>,
    pub(crate) detached_compute_budget: Option<Duration>,
    pub(crate) lock_wait: Duration,
    pub(crate) carry: Option<Arc<cairn_core_base::jj::ResolutionCarry>>,
    pub(crate) integration_withdrawal: Option<Box<cairn_core_base::jj::IntegrationWithdrawal>>,
    #[doc(hidden)]
    pub capturing_review_of: Option<String>,
    pub(crate) check_request: Option<String>,
    pub(crate) requester_job_id: Option<String>,
    #[doc(hidden)]
    pub explicit_replay: bool,
    pub(crate) carry_base: Option<String>,
    #[doc(hidden)]
    pub exact_destination: Option<String>,
    pub(crate) reservation: Option<Arc<crate::orchestrator::BranchReservation>>,
    pub(crate) landing_issue: Option<String>,
    pub write_replay: Option<crate::callback::write_replay::WriteReplayProbe>,
    pub(crate) deadline: Option<std::time::Instant>,
    #[doc(hidden)]
    pub expected_head: Option<String>,
    pub(crate) recovery_base: Option<String>,
    pub(crate) explicit_cost: Option<super::replay_cost::ExplicitCost>,
    pub beside_run_batches: bool,
    #[doc(hidden)]
    pub carry_policy: CarryPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[doc(hidden)]
pub enum CarryPolicy {
    #[default]
    Always,
    WhenPatchChanges,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct DeclinedCarry {
    #[doc(hidden)]
    pub onto_base: String,
}

fn within_deadline(request: &PreparationRequest, bound: Duration) -> Duration {
    match request.deadline {
        Some(deadline) => bound.min(deadline.saturating_duration_since(std::time::Instant::now())),
        None => bound,
    }
}

impl PreparationRequest {
    pub fn new(
        project_id: impl Into<String>,
        branch: impl Into<String>,
        owner_job_id: Option<String>,
        purpose: PreparationPurpose,
    ) -> Self {
        Self {
            project_id: project_id.into(),
            branch: branch.into(),
            owner_job_id,
            target_override: None,
            sealed: None,
            purpose,
            compute_budget: None,
            detached_compute_budget: None,
            lock_wait: DEFAULT_LOCK_WAIT,
            carry: None,
            integration_withdrawal: None,
            capturing_review_of: None,
            check_request: None,
            requester_job_id: None,
            explicit_replay: false,
            carry_base: None,
            exact_destination: None,
            reservation: None,
            landing_issue: None,
            write_replay: None,
            deadline: None,
            expected_head: None,
            recovery_base: None,
            explicit_cost: None,
            beside_run_batches: false,
            carry_policy: CarryPolicy::Always,
        }
    }

    #[doc(hidden)]
    pub fn for_check(
        project_id: impl Into<String>,
        branch: impl Into<String>,
        owner_job_id: Option<String>,
    ) -> Self {
        Self::new(project_id, branch, owner_job_id, PreparationPurpose::Check)
    }

    #[doc(hidden)]
    pub fn for_check_request(
        orch: &Orchestrator,
        project_id: impl Into<String>,
        branch: impl Into<String>,
        owner_job_id: Option<String>,
        named: String,
        requester_job_id: Option<String>,
    ) -> Self {
        Self {
            check_request: Some(named),
            requester_job_id,
            detached_compute_budget: Some(
                CHECK_REQUEST_COMPUTE_BUDGET.max(orch.automatic_compute_budget),
            ),
            ..Self::for_check(project_id, branch, owner_job_id)
        }
    }

    #[doc(hidden)]
    pub fn for_run(
        project_id: impl Into<String>,
        branch: impl Into<String>,
        owner_job_id: Option<String>,
    ) -> Self {
        Self::new(project_id, branch, owner_job_id, PreparationPurpose::Run)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BaseRelationship {
    pub(crate) owner_job_id: String,
    pub(crate) declared: Option<String>,
    pub(crate) project_default: String,
    pub(crate) target_override: Option<String>,
    pub(crate) base_branch: String,
    pub(crate) home: PathBuf,
}

impl BaseRelationship {
    pub(crate) fn is_direct_target(&self, branch: &str) -> bool {
        self.base_branch == branch
    }

    fn same_base(&self, other: &Self) -> bool {
        self.declared == other.declared
            && self.project_default == other.project_default
            && self.target_override == other.target_override
            && self.base_branch == other.base_branch
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PreparedExport {
    NotNeeded,
    Exported,
    Failed {
        error: String,
        recorded: Option<String>,
    },
}

#[derive(Debug, Clone)]
pub struct PreparedBranch {
    pub project_id: String,
    pub store: PathBuf,
    pub branch: String,
    pub head_before: String,
    pub head_after: String,
    #[doc(hidden)]
    pub tree: String,
    pub(crate) provenance: Provenance,
    pub base_commit: String,
    #[doc(hidden)]
    pub pinned_base: bool,
    #[doc(hidden)]
    pub advanced: bool,
    pub(crate) export: PreparedExport,
    pub(crate) attempts: u32,
    #[doc(hidden)]
    pub session: Option<BoundSession>,
    #[doc(hidden)]
    pub warnings: Vec<String>,
    pub advance_pending: Option<String>,
    #[doc(hidden)]
    pub declined_carry: Option<DeclinedCarry>,
}

#[derive(Debug, Clone)]
pub(crate) enum Provenance {
    Prepared { relationship: BaseRelationship },
    Exact { target: String, tip: String },
}

impl PreparedBranch {
    pub(crate) fn relationship(&self) -> Option<&BaseRelationship> {
        match &self.provenance {
            Provenance::Prepared { relationship } => Some(relationship),
            Provenance::Exact { .. } => None,
        }
    }

    pub fn base_branch(&self) -> &str {
        match &self.provenance {
            Provenance::Prepared { relationship } => &relationship.base_branch,
            Provenance::Exact { target, .. } => target,
        }
    }

    pub(crate) fn declared_base(&self) -> Option<String> {
        match &self.provenance {
            Provenance::Prepared { relationship } => relationship.declared.clone(),
            Provenance::Exact { target, .. } => Some(target.clone()),
        }
    }

    pub(crate) fn project_default(&self) -> &str {
        match &self.provenance {
            Provenance::Prepared { relationship } => &relationship.project_default,
            Provenance::Exact { target, .. } => target,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct BoundSession {
    #[doc(hidden)]
    pub intent_id: String,
    pub(crate) diagnostic_version: i64,
    #[doc(hidden)]
    pub fingerprint: String,
    #[doc(hidden)]
    pub ours: String,
}

impl PreparedBranch {
    async fn revalidate_session(&self, db: &LocalDb) -> Result<(), PreparationRefusal> {
        let Some(bound) = &self.session else {
            return Ok(());
        };
        let open = load_active_session(db, &self.branch)
            .await
            .map_err(PreparationRefusal::Repository)?;
        match open {
            Some(session)
                if session.intent_id == bound.intent_id
                    && session.diagnostic_version == bound.diagnostic_version
                    && session.fingerprint() == bound.fingerprint =>
            {
                Ok(())
            }
            _ => Err(PreparationRefusal::Moved {
                what: format!(
                    "the conflict session `{}` this commit resolves is no longer open",
                    bound.intent_id
                ),
            }),
        }
    }
}

impl PreparedBranch {
    pub async fn revalidate(
        &self,
        db: &LocalDb,
        guard: &JjStoreGuard,
    ) -> Result<(), PreparationRefusal> {
        self.revalidate_for_publication(db, guard, &self.head_after)
            .await
    }

    pub async fn revalidate_for_publication(
        &self,
        db: &LocalDb,
        guard: &JjStoreGuard,
        expected_head: &str,
    ) -> Result<(), PreparationRefusal> {
        if !guard.covers(&self.store) {
            return Err(PreparationRefusal::Repository(format!(
                "revalidating `{}` requires the writer lock of {}",
                self.branch,
                self.store.display()
            )));
        }
        let prepared = match &self.provenance {
            Provenance::Prepared { relationship } => relationship,
            Provenance::Exact { target, tip } => {
                return self.revalidate_exact(target, tip, expected_head).await;
            }
        };
        let relationship = load_relationship(
            db,
            &prepared.home,
            &self.project_id,
            &self.branch,
            Some(&prepared.owner_job_id),
            prepared.target_override.as_deref(),
        )
        .await?;
        if !relationship.same_base(prepared) {
            return Err(PreparationRefusal::Moved {
                what: relationship_change(prepared, &relationship),
            });
        }
        let (head, base) =
            literal_coordinates(&self.store, &self.branch, &prepared.base_branch).await?;
        if head != expected_head {
            return Err(PreparationRefusal::Moved {
                what: format!("`{}` moved from {expected_head} to {head}", self.branch),
            });
        }
        if !prepared.is_direct_target(&self.branch) && !self.pinned_base && base != self.base_commit
        {
            return Err(PreparationRefusal::Moved {
                what: format!(
                    "base `{}` moved from {} to {base}",
                    prepared.base_branch, self.base_commit
                ),
            });
        }
        self.revalidate_session(db).await
    }

    async fn revalidate_exact(
        &self,
        target: &str,
        tip: &str,
        expected_head: &str,
    ) -> Result<(), PreparationRefusal> {
        let (store, branch, target_name) =
            (self.store.clone(), self.branch.clone(), target.to_string());
        let (head, target_now) = tokio::task::spawn_blocking(move || {
            let head = cairn_core_base::jj::read_local_branch_state(&store, &branch)?.bookmark;
            let target_state = cairn_core_base::jj::read_local_branch_state(&store, &target_name)?;
            let target_now =
                if cairn_core_base::jj::declared_origin_authority(&store).contains(&target_name) {
                    target_state.origin
                } else {
                    target_state.bookmark
                };
            Ok::<_, String>((head, target_now))
        })
        .await
        .map_err(|error| PreparationRefusal::Repository(format!("read the coordinate: {error}")))?
        .map_err(PreparationRefusal::Repository)?;
        if target_now.as_deref() != Some(tip) {
            return Err(PreparationRefusal::Moved {
                what: format!("`{target}` moved from {tip} to {target_now:?}"),
            });
        }
        let unsealed = expected_head == self.head_after && head.is_none();
        if !unsealed && head.as_deref() != Some(expected_head) {
            return Err(PreparationRefusal::Moved {
                what: format!("`{}` is at {head:?}, not {expected_head}", self.branch),
            });
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum ConflictRecord {
    CheckEvidence {
        intent_id: String,
        owner_notice: Option<cairn_core_base::merge_requests::conflict_notice::OwnerNotice>,
    },
    Session {
        intent_id: String,
        reopened: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BusyReason {
    StoreLock {
        holder: Option<String>,
    },
    RunBatch(String),
    Regenerating(String),
    LegacyIntent {
        intent_id: String,
        status: String,
    },
    Reservation(String),
    AcceptanceDebt {
        acceptance_id: String,
        status: String,
    },
    ReservationRequired,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseConflict {
    pub branch: String,
    #[doc(hidden)]
    pub head: String,
    pub base_branch: String,
    #[doc(hidden)]
    pub base_commit: String,
    #[doc(hidden)]
    pub paths: Vec<String>,
    #[doc(hidden)]
    pub record: ConflictRecord,
}

#[derive(Debug, Clone)]
pub enum PreparationRefusal {
    Unmanaged {
        branch: String,
    },
    RequestBranch {
        branch: String,
    },
    Unresolved {
        coordinate: String,
        reason: String,
    },
    Absent {
        coordinate: String,
    },
    RelationshipAmbiguous {
        branch: String,
        bases: Vec<String>,
    },
    Busy(BusyReason),
    Cooldown {
        fingerprint: String,
        retry_at: i64,
    },
    OwnerTold {
        owner: String,
        refusal: Box<PreparationRefusal>,
    },
    Conflict(Box<BaseConflict>),
    RegenerationPending(Box<BaseConflict>),
    BaseConflicted {
        base_branch: String,
        base: String,
    },
    HeldByParentConflict(Box<ParentConflictHold>),
    TimedOut {
        head: String,
        base_branch: String,
        base_commit: String,
        budget: Duration,
        blocker: Option<Box<super::replay_cost::TimeoutBlocker>>,
    },
    RepeatTimeout(Box<super::replay_cost::TimeoutBlocker>),
    HealRefused {
        conflict: Box<BaseConflict>,
        refusal: Box<cairn_core_base::jj::HealRefusal>,
    },
    RepeatHealRefused(Box<crate::orchestrator::conflict_session::RecordedHealRefusal>),
    RetriesExhausted {
        attempts: u32,
        last: String,
    },
    Moved {
        what: String,
    },
    AlreadyPublished,
    RetiredCheckTarget(Box<crate::runs::branch::BranchRetired>),
    UnsettledCheckTarget {
        branch: String,
    },
    AmbiguousOwnership {
        branch: String,
        commit: String,
    },
    Fenced {
        refusal: String,
    },
    Repository(String),
}

impl PreparationRefusal {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Unmanaged { .. } => "unmanaged",
            Self::RequestBranch { .. } => "request branch",
            Self::Unresolved { .. } => "unresolved",
            Self::Absent { .. } => "absent",
            Self::RelationshipAmbiguous { .. } => "relationship ambiguous",
            Self::Busy(_) => "busy",
            Self::Cooldown { .. } => "cooldown",
            Self::OwnerTold { refusal, .. } => refusal.kind(),
            Self::Conflict(_) => "conflicts with base",
            Self::RegenerationPending(_) => "regeneration pending",
            Self::BaseConflicted { .. } => "base conflicted",
            Self::HeldByParentConflict(_) => "held by parent conflict",
            Self::TimedOut { .. } => "timed out",
            Self::RepeatTimeout(_) => "identical repeat of a timeout",
            Self::HealRefused { .. } => "ancestry heal refused",
            Self::RepeatHealRefused(_) => "identical repeat of an ancestry heal refusal",
            Self::RetriesExhausted { .. } => "retries exhausted",
            Self::Moved { .. } => "moved",
            Self::AlreadyPublished => "already published",
            Self::RetiredCheckTarget(_) => "retired check target",
            Self::UnsettledCheckTarget { .. } => "unsettled check target",
            Self::AmbiguousOwnership { .. } => "ambiguous ownership",
            Self::Fenced { .. } => "fenced",
            Self::Repository(_) => "repository error",
        }
    }
}

impl std::fmt::Display for PreparationRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unmanaged { branch } => write!(
                f,
                "`{branch}` is not a managed branch with a live owner, so it was not prepared"
            ),
            Self::RequestBranch { branch } => write!(
                f,
                "`{branch}` is a request branch, and request branches are never advanced"
            ),
            Self::Unresolved { coordinate, reason } => {
                write!(f, "`{coordinate}` could not be resolved: {reason}")
            }
            Self::Absent { coordinate } => write!(
                f,
                "`{coordinate}` could not be resolved: no such bookmark in the project store"
            ),
            Self::RelationshipAmbiguous { branch, bases } => write!(
                f,
                "the live jobs on `{branch}` declare different bases ({}), so which base it \
                 carries is ambiguous",
                bases.join(", ")
            ),
            Self::Busy(BusyReason::StoreLock { holder }) => write!(
                f,
                "the project's version-control store is busy (held by {})",
                holder.as_deref().unwrap_or("another operation")
            ),
            Self::Busy(BusyReason::RunBatch(batch)) => write!(
                f,
                "{batch}"
            ),
            Self::Busy(BusyReason::Regenerating(hold)) => write!(f, "{hold}"),
            Self::RegenerationPending(conflict) => write!(
                f,
                "`{}` is waiting on regeneration of {} after base `{}` advanced to {}; its \
                 owner's replay takes the branch's bytes and regenerates them, and this capture \
                 left the branch unchanged",
                conflict.branch,
                conflict
                    .paths
                    .iter()
                    .map(|path| format!("`{path}`"))
                    .collect::<Vec<_>>()
                    .join(", "),
                conflict.base_branch,
                conflict.base_commit
            ),
            Self::Busy(BusyReason::LegacyIntent { intent_id, status }) => write!(
                f,
                "the background reconcile still owns this base coordinate (intent {intent_id} is \
                 {status})"
            ),
            Self::Busy(BusyReason::Reservation(holder)) => write!(f, "{holder}"),
            Self::Busy(BusyReason::AcceptanceDebt {
                acceptance_id,
                status,
            }) => write!(
                f,
                "an earlier install of this branch is not settled (acceptance {acceptance_id} is \
                 {status}); nothing moves the branch until it is"
            ),
            Self::Busy(BusyReason::ReservationRequired) => {
                write!(f, "the branch must be reserved before it is prepared")
            }
            Self::AlreadyPublished => write!(f, "this write was already published"),
            Self::RetiredCheckTarget(target) => write!(
                f,
                "branch `{}` is retired ({}); check preparation left its head unchanged",
                target.branch,
                target.cause.as_str()
            ),
            Self::UnsettledCheckTarget { branch } => write!(
                f,
                "a merge of `{branch}` has no recorded outcome yet; check preparation left its head \
                 unchanged"
            ),
            Self::Cooldown {
                fingerprint,
                retry_at,
            } => write!(
                f,
                "{}. The owner's `replay` action on its rebase page (`cairn:~/rebase`) runs it \
                 now under its own budget, and the owner's next commit, which this cooldown \
                 never holds, restarts automatic preparation",
                cooldown_clause(fingerprint, *retry_at)
            ),
            Self::OwnerTold { owner, refusal } => write!(
                f,
                "{}. The branch's owner, {owner}, has been told with the same detail: only its \
                 `replay` action on its rebase page or its next commit carries the branch now. \
                 File this request again once the branch has moved{}",
                held_detail(refusal),
                match &**refusal {
                    Self::Cooldown { retry_at, .. } => {
                        format!(" or after {}", unix_rfc3339(*retry_at))
                    }
                    _ => String::new(),
                }
            ),
            Self::Conflict(conflict) => {
                let BaseConflict {
                    branch,
                    base_branch,
                    base_commit,
                    paths,
                    ..
                } = &**conflict;
                write!(
                    f,
                    "`{branch}` conflicts with base `{base_branch}` at {base_commit}{}; the \
                     branch was left unchanged",
                    if paths.is_empty() {
                        String::new()
                    } else {
                        format!(" in {}", paths.join(", "))
                    }
                )
            }
            Self::BaseConflicted { base_branch, base } => write!(
                f,
                "base `{base_branch}` is itself conflicted at {base}; nothing can be prepared onto it"
            ),
            Self::HeldByParentConflict(hold) => write!(
                f,
                "`{}` is held: its parent `{}` has an open conflict session (session {}) with \
                 `{}` at {}; the branch is left unchanged and is prepared at its next demand \
                 once that session is resolved",
                hold.branch,
                hold.parent,
                hold.session,
                hold.parent_base,
                hold.parent_destination
            ),
            Self::TimedOut {
                head,
                base_branch,
                base_commit,
                budget,
                ..
            } => write!(
                f,
                "preparing {head} onto `{base_branch}` at {base_commit} exceeded its {}s budget; \
                 nothing was installed",
                budget.as_secs()
            ),
            Self::RepeatTimeout(blocker) => write!(
                f,
                "an identical explicit replay of {} onto `{}` at {} already exhausted its \
                 compute budget, so this one was refused before computing; nothing changed",
                blocker.key.head, blocker.key.base_branch, blocker.key.base
            ),
            Self::HealRefused { conflict, refusal } => write!(
                f,
                "`{}` at {} onto base `{}` at {} was not installed: {refusal}. The content is \
                 resolved and the branch is unchanged{}",
                conflict.branch,
                conflict.head,
                conflict.base_branch,
                conflict.base_commit,
                match conflict.record {
                    ConflictRecord::Session { .. } => {
                        "; its rebase session (`cairn:~/rebase` on its owner's node) holds this \
                         as an ancestry heal refusal"
                    }
                    ConflictRecord::CheckEvidence { .. } => {
                        "; this preparation recorded no session, and the branch's owner meets \
                         the same refusal at its next replay"
                    }
                }
            ),
            Self::RepeatHealRefused(recorded) => write!(
                f,
                "an identical explicit replay of {} onto {} was already refused by the ancestry \
                 heal guard, so this one was refused before computing; nothing changed",
                recorded.head, recorded.destination
            ),
            Self::RetriesExhausted { attempts, last } => write!(
                f,
                "the branch or its base kept moving across {attempts} preparation attempts \
                 (last: {last})"
            ),
            Self::Moved { what } => write!(f, "the prepared coordinate moved: {what}"),
            Self::AmbiguousOwnership { branch, commit } => write!(
                f,
                "whether merge {commit} in `{branch}`'s history belongs to it or to a branch \
                 built on it cannot be told, so nothing was replayed"
            ),
            Self::Fenced { refusal } => write!(f, "{refusal}"),
            Self::Repository(error) => write!(f, "preparation failed: {error}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParentConflictHold {
    pub branch: String,
    pub parent: String,
    pub session: String,
    pub parent_base: String,
    pub parent_destination: String,
}

pub async fn held_by_parent_conflict(
    db: &LocalDb,
    store: &Path,
    branch: &str,
    parent: &str,
) -> Result<Option<ParentConflictHold>, String> {
    if parent == branch {
        return Ok(None);
    }
    let (store_path, parent_name) = (store.to_string_lossy().into_owned(), parent.to_string());
    let found = db
        .read(move |conn| {
            let (store_path, parent) = (store_path.clone(), parent_name.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT i.intent_id, n.target_branch, n.destination_commit
                           FROM jj_reconcile_items i
                           JOIN jj_reconcile_intents n ON n.id = i.intent_id
                          WHERE i.bookmark = ?1 AND n.store_path = ?2
                            AND i.resolution_state = 'open'
                            AND i.diagnostic_version IS NOT NULL
                          ORDER BY i.updated_at DESC LIMIT 1",
                        params![parent.as_str(), store_path.as_str()],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => Some((row.text(0)?, row.text(1)?, row.text(2)?)),
                    None => None,
                })
            })
        })
        .await
        .map_err(|error| format!("read the parent's conflict session: {error}"))?;
    Ok(found.map(
        |(session, parent_base, parent_destination)| ParentConflictHold {
            branch: branch.to_string(),
            parent: parent.to_string(),
            session,
            parent_base,
            parent_destination,
        },
    ))
}

pub(crate) fn regenerate_rules_at(
    config: &cairn_core_base::project_source_context::ProjectSourceContext,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    base: &str,
) -> crate::orchestrator::landing::RegenerateRules {
    use crate::orchestrator::landing::{landing_settings_at, RegenerateRules};
    RegenerateRules::from_settings(&landing_settings_at(&config.source(), jj, store, base))
}

pub async fn prepare_branch(
    orch: &Orchestrator,
    request: PreparationRequest,
) -> Result<PreparedBranch, PreparationRefusal> {
    use cairn_core_base::merge_requests::merge_metrics::{note_preparation, PreparationNote};
    let branch = request.branch.clone();
    let caller_reserved = request.reservation.is_some();
    let sealed = request.sealed.clone();
    let started = std::time::Instant::now();
    let mut result = if cairn_core_base::jj::is_request_branch(&branch) {
        Err(PreparationRefusal::RequestBranch {
            branch: branch.clone(),
        })
    } else {
        off_frame(|| prepare_branch_unobserved(orch, request)).await
    };
    let note = match &result {
        Ok(prepared) => PreparationNote::Prepared {
            head_before: &prepared.head_before,
            head_after: &prepared.head_after,
            base_commit: &prepared.base_commit,
            advanced: prepared.advanced,
        },
        Err(refusal) => PreparationNote::Refused {
            kind: refusal.kind(),
        },
    };
    note_preparation(&branch, started.elapsed(), note);
    if let Ok(prepared) = result.as_mut() {
        let carried_owner = prepared
            .relationship()
            .map(|relationship| relationship.owner_job_id.clone());
        if prepared.advanced {
            if let Some(owner) = carried_owner.clone() {
                let project = prepared.project_id.clone();
                let orch = orch.clone();
                cairn_common::task::spawn(async move {
                    let _ = crate::execution::checks_base_compile::recheck_compile_holds(
                        &orch,
                        Some(&project),
                        Some(&owner),
                    )
                    .await;
                });
            }
        }
        if let (true, false, Some(owner)) = (prepared.advanced, caller_reserved, carried_owner) {
            match off_frame(|| {
                super::publish_carried_branch(
                    orch,
                    &prepared.project_id,
                    &owner,
                    &prepared.store,
                    &prepared.branch,
                    crate::orchestrator::BatchAdmission::of(sealed.as_ref()),
                )
            })
            .await
            {
                Ok(published) => {
                    if let Ok(db) =
                        cairn_core_base::routing::owning_db_for_job(&orch.db, &owner).await
                    {
                        off_frame(|| {
                            crate::merge_requests::submission::carry(
                                orch,
                                &db,
                                &owner,
                                &prepared.head_before,
                                &prepared.head_after,
                                &prepared.base_commit,
                                published,
                            )
                        })
                        .await;
                    }
                }
                Err(error) => {
                    log::warn!("the carried `{branch}` was not published: {error}");
                    prepared.warnings.push(format!(
                        "`{branch}` was carried onto its base, but an open pull request needs it \
                         on origin and publishing it failed: {error}"
                    ));
                }
            }
        }
    }
    result
}

type SharedPreparation = Arc<tokio::sync::OnceCell<Result<PreparedBranch, PreparationRefusal>>>;

#[doc(hidden)]
pub type SharedPreparationKey = (String, String, Option<String>);

#[doc(hidden)]
pub type SharedPreparations =
    std::sync::Mutex<std::collections::HashMap<SharedPreparationKey, SharedPreparation>>;

fn forget_preparation(
    shared: &SharedPreparations,
    key: &SharedPreparationKey,
    cell: &SharedPreparation,
) {
    let mut entries = shared.lock().unwrap();
    if entries
        .get(key)
        .is_some_and(|current| Arc::ptr_eq(current, cell))
    {
        entries.remove(key);
    }
}

struct AttachedPreparation<'a> {
    shared: &'a SharedPreparations,
    key: &'a SharedPreparationKey,
    cell: &'a SharedPreparation,
}

impl Drop for AttachedPreparation<'_> {
    fn drop(&mut self) {
        let mut entries = self.shared.lock().unwrap();
        if entries
            .get(self.key)
            .is_some_and(|current| Arc::ptr_eq(current, self.cell))
            && Arc::strong_count(self.cell) == 2
        {
            entries.remove(self.key);
        }
    }
}

#[doc(hidden)]
pub async fn shared_preparation<F, Fut>(
    shared: &SharedPreparations,
    key: SharedPreparationKey,
    prepare: F,
) -> Result<PreparedBranch, PreparationRefusal>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<PreparedBranch, PreparationRefusal>>,
{
    let cell = shared
        .lock()
        .unwrap()
        .entry(key.clone())
        .or_default()
        .clone();
    let _attached = AttachedPreparation {
        shared,
        key: &key,
        cell: &cell,
    };
    cell.get_or_init(|| async {
        let result = prepare().await;
        forget_preparation(shared, &key, &cell);
        result
    })
    .await
    .clone()
}

#[doc(hidden)]
pub async fn prepare_for_check_request(
    orch: &Orchestrator,
    request: PreparationRequest,
) -> Result<PreparedBranch, PreparationRefusal> {
    let key = (
        request.project_id.clone(),
        request.branch.clone(),
        request.owner_job_id.clone(),
    );
    let result = shared_preparation(&orch.check_request_preparations, key, || {
        off_frame(|| prepare_branch(orch, request.clone()))
    })
    .await;
    match result {
        Err(refusal) => Err(off_frame(|| tell_owner_of_held_check(orch, &request, refusal)).await),
        prepared => prepared,
    }
}

async fn tell_owner_of_held_check(
    orch: &Orchestrator,
    request: &PreparationRequest,
    refusal: PreparationRefusal,
) -> PreparationRefusal {
    let coordinate = match &refusal {
        PreparationRefusal::TimedOut {
            head, base_commit, ..
        } => format!("{head}:{base_commit}"),
        PreparationRefusal::Cooldown { fingerprint, .. } => fingerprint.clone(),
        _ => return refusal,
    };
    let Some(named) = request.check_request.as_deref() else {
        return refusal;
    };
    let db = match cairn_core_base::routing::owning_db_for_project(&orch.db, &request.project_id)
        .await
    {
        Ok(db) => db,
        Err(error) => {
            log::warn!("tell the owner of `{}`: {error}", request.branch);
            return refusal;
        }
    };
    let owner = match &request.owner_job_id {
        Some(owner) => Some(owner.clone()),
        None => live_branch_owner(&db, &request.project_id, &request.branch)
            .await
            .ok()
            .flatten(),
    };
    let Some(owner) = owner else {
        return refusal;
    };
    if request.requester_job_id.as_deref() == Some(owner.as_str()) {
        return refusal;
    }
    let Some(run_id) = crate::messages::delivery::latest_run_for_job_async(&db, &owner)
        .await
        .ok()
        .flatten()
    else {
        return refusal;
    };
    let note = build_held_check_note(&request.branch, named, &refusal);
    let key = format!(
        "prepare-held-check:{}:{}:{owner}:{coordinate}",
        request.project_id, request.branch
    );
    if let Err(error) = queue_system_direct_once(orch, &run_id, &note, DeliveryUrgency::Queue, &key)
    {
        log::warn!("tell job {owner} its check request was held: {error}");
        return refusal;
    }
    let owner = cairn_core_base::jobs::queries::home_uri_for_job(&db, &owner)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| format!("job `{owner}`"));
    PreparationRefusal::OwnerTold {
        owner,
        refusal: Box::new(refusal),
    }
}

#[doc(hidden)]
pub async fn prepare_branch_unobserved(
    orch: &Orchestrator,
    request: PreparationRequest,
) -> Result<PreparedBranch, PreparationRefusal> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &request.project_id)
        .await
        .map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
    let repo_path = load_project_repo_path(&orch.db, &request.project_id)
        .await
        .map_err(PreparationRefusal::Repository)?
        .filter(|path| !path.is_empty())
        .ok_or_else(|| PreparationRefusal::Unmanaged {
            branch: request.branch.clone(),
        })?;
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    if let Some(inherited) = &request.reservation {
        if !inherited.covers(&store, &request.branch) {
            return Err(PreparationRefusal::Repository(format!(
                "the inherited reservation does not cover `{}` of {}",
                request.branch,
                store.display()
            )));
        }
    }
    let context = Context {
        orch,
        db: &db,
        shared_db: db.clone(),
        observation_ticket: std::sync::atomic::AtomicI64::new(0),
        jj: cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir),
        store,
        repo_path,
        request: &request,
        compute_budget: request
            .compute_budget
            .unwrap_or(orch.automatic_compute_budget),
        detached_budget: request.detached_compute_budget.unwrap_or(
            request
                .compute_budget
                .unwrap_or(orch.automatic_compute_budget),
        ),
        owned: std::sync::Mutex::new(request.reservation.clone()),
        pinned: std::sync::Mutex::new(None),
        recorded: std::sync::atomic::AtomicBool::new(false),
        fenced_here: std::sync::Mutex::new(None),
        held_by_batch: std::sync::Mutex::new(None),
        compared: std::sync::Mutex::new(None),
        started: std::time::Instant::now(),
        cost: std::sync::Mutex::new(AttemptCost::default()),
    };
    let result = off_frame(|| prepare_in(&context)).await;
    off_frame(|| context.record_cost_sample(&result)).await;
    if context.recorded.load(std::sync::atomic::Ordering::SeqCst) {
        off_frame(|| crate::orchestrator::branch_recovery::deliver_pending_notices(orch, &db))
            .await;
    }
    result
}

#[doc(hidden)]
pub async fn prepare_in(context: &Context<'_>) -> Result<PreparedBranch, PreparationRefusal> {
    let request = context.request;
    if !cairn_core_base::jj::is_jj_dir(&context.store) {
        if !request.purpose.actionable() {
            return Err(PreparationRefusal::Unmanaged {
                branch: request.branch.clone(),
            });
        }
        context.ensure_reserved().await?;
        context.initialize_store().await?;
    }
    let mut last = String::from("no attempt completed");
    let mut settlement = Settlement::default();
    let mut settle_tried = false;
    let (mut attempt, mut races) = (0, 0);
    while races < PREPARATION_ATTEMPTS {
        let outcome = match off_frame(|| context.attempt(attempt + 1, settlement.clone())).await {
            Err(PreparationRefusal::Busy(BusyReason::ReservationRequired))
                if context.reserved().is_none() =>
            {
                context.ensure_reserved().await?;
                continue;
            }
            Err(PreparationRefusal::Busy(BusyReason::ReservationRequired)) => {
                return Err(PreparationRefusal::Repository(
                    "preparation asked for a reservation it already holds".to_string(),
                ));
            }
            other => other?,
        };
        attempt += 1;
        match outcome {
            Attempt::Prepared(prepared) => return Ok(*prepared),
            Attempt::Raced(why) => {
                log::info!(
                    "branch preparation of `{}` (attempt {attempt}) restarts: {why}",
                    request.branch
                );
                races += 1;
                last = why;
                settlement = Settlement::default();
                settle_tried = false;
            }
            Attempt::Settle(proposed) if !settle_tried => {
                settlement = proposed;
                settle_tried = true;
            }
            Attempt::Settle(_) => {
                return Err(PreparationRefusal::Repository(
                    "a declared merge plan was proposed twice at one coordinate".to_string(),
                ));
            }
        }
    }
    Err(PreparationRefusal::RetriesExhausted {
        attempts: PREPARATION_ATTEMPTS,
        last,
    })
}

#[doc(hidden)]
pub async fn persist_preparation_recoveries(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
    explicit_replay: bool,
    operation: &str,
    recoveries: Vec<cairn_core_base::jj::RecoveryCoordinates>,
) -> Option<String> {
    use crate::orchestrator::branch_recovery;
    if recoveries.is_empty() {
        return None;
    }
    let class = if explicit_replay {
        branch_recovery::BUDGET_EXPLICIT
    } else {
        branch_recovery::BUDGET_AUTOMATIC
    };
    let note = match branch_recovery::record_recoveries(
        db,
        project_id,
        store,
        Some(branch),
        class,
        operation,
        recoveries,
    )
    .await
    {
        Ok(records) => records
            .iter()
            .map(|record| record.refusal(Some(branch), "Publishing or rewriting this branch"))
            .collect::<Vec<_>>()
            .join("\n"),
        Err(error) => error,
    };
    Some(format!(
        "{} the {operation} could not be verified, so `{branch}` is fenced, not known to be \
         unchanged.\n{note}",
        cairn_core_base::jj::ROLLBACK_INCOMPLETE
    ))
}

#[derive(PartialEq)]
struct SessionProof {
    intent_id: String,
    fingerprint: String,
    diagnostic_version: i64,
    condition: String,
    resolution_state: Option<String>,
    updated_at: i64,
    files: Vec<crate::orchestrator::conflict_session::SessionFile>,
    basis: crate::orchestrator::conflict_session::ResolutionBasis,
    replay_requested_at: Option<i64>,
    replay_requested_tip: Option<String>,
    replay_requested_destination: Option<String>,
}

impl SessionProof {
    fn of(session: &crate::orchestrator::conflict_session::ConflictSession) -> Self {
        Self {
            intent_id: session.intent_id.clone(),
            fingerprint: session.fingerprint(),
            diagnostic_version: session.diagnostic_version,
            condition: session.condition.clone(),
            resolution_state: session.resolution_state.clone(),
            updated_at: session.updated_at,
            files: session.files.clone(),
            basis: session.resolution_basis.clone(),
            replay_requested_at: session.replay_requested_at,
            replay_requested_tip: session.replay_requested_tip.clone(),
            replay_requested_destination: session.replay_requested_destination.clone(),
        }
    }
}

const INHERITED_DROP_CAP: usize = 4096;

const ACCEPTED_ROWS_READ: i64 = 64;
const ACCEPTED_CLAIM_BYTES: i64 = 4 * 1024 * 1024;

enum Inherited {
    Claims(
        JjStoreGuard,
        Box<cairn_core_base::jj::BranchAdvanceSnapshot>,
        Vec<String>,
    ),
    TimedOut,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AcceptanceDebt {
    pub id: String,
    pub status: String,
    pub head_before: String,
    pub head_after: String,
    pub bracket_id: Option<String>,
    pub bracket_bookmark: Option<String>,
    pub bracket_git_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AcceptanceFence {
    pub(crate) id: String,
    pub(crate) bracket_id: String,
    pub(crate) bookmark: Option<String>,
    pub(crate) git_ref: Option<String>,
}

pub(crate) async fn fence_acceptances(
    db: &LocalDb,
    fences: &[AcceptanceFence],
) -> Result<(), String> {
    #[cfg(any(test, feature = "test-utils"))]
    if testing::fence_writes_fail() {
        return Err("injected acceptance fence failure".to_string());
    }
    let fences = fences.to_vec();
    db.write(move |conn| {
        let fences = fences.clone();
        Box::pin(async move {
            for fence in &fences {
                conn.execute(
                    "UPDATE branch_advance_acceptances
                        SET bracket_id = ?2, bracket_bookmark = ?3, bracket_git_ref = ?4
                      WHERE id = ?1 AND status IN ('pending', 'unknown')",
                    params![
                        fence.id.as_str(),
                        fence.bracket_id.as_str(),
                        fence.bookmark.as_deref(),
                        fence.git_ref.as_deref()
                    ],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("fence owed acceptances: {error}"))
}

pub(crate) async fn resolve_acceptance_fences(
    db: &LocalDb,
    bracket_id: &str,
    moved_ids: &[String],
) -> Result<(), String> {
    #[cfg(any(test, feature = "test-utils"))]
    if testing::fence_writes_fail() {
        return Err("injected acceptance fence failure".to_string());
    }
    let (bracket, moved) = (bracket_id.to_string(), moved_ids.to_vec());
    db.write(move |conn| {
        let (bracket, moved) = (bracket.clone(), moved.clone());
        Box::pin(async move {
            for id in &moved {
                conn.execute(
                    "UPDATE branch_advance_acceptances SET status = 'unknown'
                      WHERE id = ?1 AND bracket_id = ?2 AND status = 'pending'",
                    params![id.as_str(), bracket.as_str()],
                )
                .await?;
            }
            conn.execute(
                "UPDATE branch_advance_acceptances
                    SET bracket_id = NULL, bracket_bookmark = NULL, bracket_git_ref = NULL
                  WHERE bracket_id = ?1",
                params![bracket.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("finish the acceptance fence {bracket_id}: {error}"))
}

#[allow(clippy::too_many_arguments)]
pub async fn dismiss_unknown_acceptance(
    db: &LocalDb,
    guard: &JjStoreGuard,
    reservation: &crate::orchestrator::BranchReservation,
    project_id: &str,
    store: &Path,
    branch: &str,
    acceptance_id: &str,
    expected_head: &str,
    reason: &str,
) -> Result<AcceptanceDismissal, String> {
    if !guard.covers(store) {
        return Err(format!(
            "dismissing requires the writer lock of {}",
            store.display()
        ));
    }
    if !reservation.covers(store, branch) {
        return Err(format!("dismissing requires `{branch}` reserved"));
    }
    if reason.trim().is_empty() {
        return Err("a dismissal states its reason".to_string());
    }
    let store_key = journal_store_key(store)?;
    let (id, project, key, name) = (
        acceptance_id.to_string(),
        project_id.to_string(),
        store_key.clone(),
        branch.to_string(),
    );
    let row: Option<(String, Option<String>, Option<String>)> = db
        .read(move |conn| {
            let (id, project, key, name) = (id.clone(), project.clone(), key.clone(), name.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status, repair_head, repair_reason FROM branch_advance_acceptances
                          WHERE id = ?1 AND project_id = ?2 AND store_path = ?3 AND branch = ?4",
                        params![id.as_str(), project.as_str(), key.as_str(), name.as_str()],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => Some((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
                    None => None,
                })
            })
        })
        .await
        .map_err(|error| format!("read acceptance {acceptance_id}: {error}"))?;
    let Some((status, repair_head, repair_reason)) = row else {
        return Err(format!(
            "no acceptance {acceptance_id} on `{branch}` of this store"
        ));
    };
    if status == "dismissed" {
        return if repair_head.as_deref() == Some(expected_head)
            && repair_reason.as_deref() == Some(reason)
        {
            Ok(AcceptanceDismissal::AlreadyDismissed)
        } else {
            Err(format!(
                "acceptance {acceptance_id} was already dismissed differently"
            ))
        };
    }
    if status != "unknown" {
        return Err(format!(
            "acceptance {acceptance_id} is {status}; only an unknown acceptance can be dismissed"
        ));
    }
    let head = cairn_vcs::resolve_coordinate(store, branch)
        .await
        .map_err(|error| format!("`{branch}`'s literal head is unreadable: {error}"))?;
    if head != expected_head {
        return Err(format!(
            "`{branch}` is at {head}, not the {expected_head} the dismissal names"
        ));
    }
    let changed = db
        .execute(
            "UPDATE branch_advance_acceptances
                SET status = 'dismissed', dismissed_at = ?2, repair_head = ?3, repair_reason = ?4
              WHERE id = ?1 AND status = 'unknown' AND bracket_id IS NULL",
            params![
                acceptance_id,
                chrono::Utc::now().timestamp(),
                expected_head,
                reason
            ],
        )
        .await
        .map_err(|error| format!("dismiss acceptance {acceptance_id}: {error}"))?;
    if changed != 1 {
        return Err(format!(
            "acceptance {acceptance_id} changed, or is fenced by a store-wide mutation, while \
             it was dismissed"
        ));
    }
    Ok(AcceptanceDismissal::Dismissed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcceptanceDismissal {
    Dismissed,
    AlreadyDismissed,
}

pub fn journal_store_key(store: &Path) -> Result<String, String> {
    std::fs::canonicalize(store)
        .map(|path| path.to_string_lossy().into_owned())
        .map_err(|error| {
            format!(
                "the store {} cannot be resolved to its canonical identity: {error}",
                store.display()
            )
        })
}

pub async fn outstanding_acceptances(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
) -> Result<Vec<AcceptanceDebt>, String> {
    let (project, store, branch) = (
        project_id.to_string(),
        journal_store_key(store)?,
        branch.to_string(),
    );
    db.read(move |conn| {
        let (project, store, branch) = (project.clone(), store.clone(), branch.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, status, head_before, head_after,
                            bracket_id, bracket_bookmark, bracket_git_ref
                       FROM branch_advance_acceptances
                      WHERE project_id = ?1 AND store_path = ?2 AND branch = ?3
                        AND status IN ('pending', 'unknown')
                      ORDER BY created_at, id",
                    params![project.as_str(), store.as_str(), branch.as_str()],
                )
                .await?;
            let mut owed = Vec::new();
            while let Some(row) = rows.next().await? {
                owed.push(AcceptanceDebt {
                    id: row.text(0)?,
                    status: row.text(1)?,
                    head_before: row.text(2)?,
                    head_after: row.text(3)?,
                    bracket_id: row.opt_text(4)?,
                    bracket_bookmark: row.opt_text(5)?,
                    bracket_git_ref: row.opt_text(6)?,
                });
            }
            Ok(owed)
        })
    })
    .await
    .map_err(|error| format!("read the acceptance journal: {error}"))
}

pub async fn accepted_drop_claims(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
) -> Result<Vec<(String, Vec<String>)>, String> {
    let Some((id, head_after)) = accepted_anchors(db, project_id, store, branch)
        .await?
        .into_iter()
        .next()
    else {
        return Ok(Vec::new());
    };
    Ok(vec![(head_after, acceptance_claims(db, &id).await?)])
}

#[doc(hidden)]
pub const ACCEPTED_ANCHORS_SQL: &str = "SELECT id, head_after FROM branch_advance_acceptances
      WHERE project_id = ?1 AND store_path = ?2 AND branch = ?3
        AND status = 'accepted'
      ORDER BY created_at DESC, id DESC
      LIMIT ?4";

async fn accepted_anchors(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
) -> Result<Vec<(String, String)>, String> {
    let (project, store, branch) = (
        project_id.to_string(),
        journal_store_key(store)?,
        branch.to_string(),
    );
    db.read(move |conn| {
        let (project, store, branch) = (project.clone(), store.clone(), branch.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    ACCEPTED_ANCHORS_SQL,
                    params![
                        project.as_str(),
                        store.as_str(),
                        branch.as_str(),
                        ACCEPTED_ROWS_READ
                    ],
                )
                .await?;
            let mut anchors = Vec::new();
            while let Some(row) = rows.next().await? {
                anchors.push((row.text(0)?, row.text(1)?));
            }
            Ok(anchors)
        })
    })
    .await
    .map_err(|error| format!("read accepted installs: {error}"))
}

async fn acceptance_claims(db: &LocalDb, id: &str) -> Result<Vec<String>, String> {
    let id = id.to_string();
    let (dropped, inherited, bytes): (String, String, i64) = db
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT dropped_commits_json, inherited_drops_json,
                                length(dropped_commits_json) + length(inherited_drops_json)
                           FROM branch_advance_acceptances
                          WHERE id = ?1 AND status = 'accepted'",
                        params![id.as_str()],
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row("the accepted row vanished".to_string())
                })?;
                Ok((row.text(0)?, row.text(1)?, row.i64(2)?))
            })
        })
        .await
        .map_err(|error| format!("read an accepted install's claims: {error}"))?;
    if bytes > ACCEPTED_CLAIM_BYTES {
        return Err(format!(
            "an accepted install carries more than {ACCEPTED_CLAIM_BYTES} bytes of \
             removed-from-branch claims"
        ));
    }
    let mut claims: std::collections::BTreeSet<String> =
        serde_json::from_str::<Vec<String>>(&dropped)
            .map_err(|error| format!("unreadable dropped claims: {error}"))?
            .into_iter()
            .collect();
    claims.extend(
        serde_json::from_str::<Vec<String>>(&inherited)
            .map_err(|error| format!("unreadable inherited claims: {error}"))?,
    );
    Ok(claims.into_iter().collect())
}

pub(crate) async fn settle_branch_acceptances(
    db: &LocalDb,
    guard: &JjStoreGuard,
    project_id: &str,
    store: &Path,
    branch: &str,
) -> Result<Option<AcceptanceDebt>, String> {
    if !guard.covers(store) {
        return Err(format!(
            "settling `{branch}`'s acceptances requires the writer lock of {}",
            store.display()
        ));
    }
    let owed = outstanding_acceptances(db, project_id, store, branch).await?;
    let Some(first) = owed.first().cloned() else {
        return Ok(None);
    };
    match cairn_vcs::resolve_coordinate(store, branch).await {
        Ok(head) => settle_acceptances_at(db, project_id, store, branch, &head).await,
        Err(error) => {
            log::warn!("settle `{branch}`'s acceptances: its head is unreadable: {error}");
            Ok(Some(first))
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_publication_checkpoint(
    db: &LocalDb,
    home: &Path,
    guard: &JjStoreGuard,
    reservation: &crate::orchestrator::BranchReservation,
    project_id: &str,
    store: &Path,
    branch: &str,
    published: &str,
) -> Result<(), String> {
    if !guard.covers(store) || !reservation.covers(store, branch) {
        return Err(format!(
            "recording `{branch}`'s publication requires its writer lock and reservation"
        ));
    }
    if load_project_default_branch(db, home, project_id)
        .await?
        .as_deref()
        == Some(branch)
    {
        return Err(format!(
            "`{branch}` is the project default; its publication records no checkpoint"
        ));
    }
    if live_branch_owner(db, project_id, branch).await?.is_none() {
        return Err(format!(
            "`{branch}` is not a managed branch; its publication records no checkpoint"
        ));
    }
    let head = cairn_vcs::resolve_coordinate(store, branch)
        .await
        .map_err(|error| format!("`{branch}`'s literal head is unreadable: {error}"))?;
    if head != published {
        return Err(format!(
            "`{branch}` is at {head}, not the published {published}; no checkpoint recorded"
        ));
    }
    let Some((id, _)) = accepted_anchors(db, project_id, store, branch)
        .await?
        .into_iter()
        .next()
    else {
        return Ok(());
    };
    db.execute(
        "UPDATE branch_advance_acceptances
            SET published_checkpoint = ?2, published_at = ?3
          WHERE id = ?1 AND status = 'accepted' AND published_checkpoint IS NULL",
        params![id.as_str(), published, chrono::Utc::now().timestamp()],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("record `{branch}`'s publication checkpoint: {error}"))
}

async fn acceptance_checkpoint(db: &LocalDb, id: &str) -> Result<Option<String>, String> {
    let id = id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT published_checkpoint FROM branch_advance_acceptances WHERE id = ?1",
                    params![id.as_str()],
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            })
        })
    })
    .await
    .map_err(|error| format!("read a publication checkpoint: {error}"))
}

async fn settle_acceptances_at(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
    head: &str,
) -> Result<Option<AcceptanceDebt>, String> {
    let mut owed = None;
    let rows = outstanding_acceptances(db, project_id, store, branch).await?;
    let state = if rows.iter().any(|row| row.bracket_id.is_some()) {
        let (store, branch) = (store.to_path_buf(), branch.to_string());
        tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::read_local_branch_state(&store, &branch)
        })
        .await
        .map_err(|error| error.to_string())
        .and_then(|state| state)
        .ok()
    } else {
        None
    };
    for mut row in rows {
        if let Some(bracket) = row.bracket_id.clone() {
            let unmoved = state.as_ref().is_some_and(|state| {
                state.bookmark == row.bracket_bookmark && state.git_ref == row.bracket_git_ref
            });
            let moved = if unmoved {
                Vec::new()
            } else {
                vec![row.id.clone()]
            };
            match resolve_acceptance_fences(db, &bracket, &moved).await {
                Ok(()) if unmoved => row.bracket_id = None,
                Ok(()) => {
                    owed.get_or_insert(AcceptanceDebt {
                        status: "unknown".to_string(),
                        bracket_id: None,
                        ..row
                    });
                    continue;
                }
                Err(error) => {
                    log::warn!("resolve the fence on acceptance {}: {error}", row.id);
                    owed.get_or_insert(row);
                    continue;
                }
            }
        }
        if row.status == "unknown" {
            owed.get_or_insert(row);
            continue;
        }
        let settled = if head == row.head_after {
            "accepted"
        } else if head == row.head_before {
            "abandoned"
        } else {
            "unknown"
        };
        #[cfg(any(test, feature = "test-utils"))]
        let injected = testing::acceptance_write_fails(store);
        #[cfg(not(any(test, feature = "test-utils")))]
        let injected = false;
        let written = if injected {
            Err("injected acceptance write failure".to_string())
        } else {
            set_acceptance_status(db, &row.id, settled, None).await
        };
        match (written, settled) {
            (Ok(()), "accepted" | "abandoned") => {}
            (Ok(()), status) => {
                owed.get_or_insert(AcceptanceDebt {
                    status: status.to_string(),
                    ..row
                });
            }
            (Err(error), _) => {
                log::warn!("settle acceptance {}: {error}", row.id);
                owed.get_or_insert(row);
            }
        }
    }
    Ok(owed)
}

async fn accepted_unexported(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
) -> Result<Vec<(String, String)>, String> {
    let (project, store, branch) = (
        project_id.to_string(),
        journal_store_key(store)?,
        branch.to_string(),
    );
    db.read(move |conn| {
        let (project, store, branch) = (project.clone(), store.clone(), branch.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, head_after FROM branch_advance_acceptances
                      WHERE project_id = ?1 AND store_path = ?2 AND branch = ?3
                        AND status = 'accepted' AND export_state = 'pending'
                      ORDER BY created_at, id
                      LIMIT ?4",
                    params![
                        project.as_str(),
                        store.as_str(),
                        branch.as_str(),
                        ACCEPTED_ROWS_READ
                    ],
                )
                .await?;
            let mut owed = Vec::new();
            while let Some(row) = rows.next().await? {
                owed.push((row.text(0)?, row.text(1)?));
            }
            Ok(owed)
        })
    })
    .await
    .map_err(|error| format!("read owed exports: {error}"))
}

async fn set_export_state(db: &LocalDb, id: &str, state: &str) -> Result<(), String> {
    db.execute(
        "UPDATE branch_advance_acceptances
            SET export_state = ?2, exported_at = CASE WHEN ?2 = 'exported' THEN ?3 END
          WHERE id = ?1 AND export_state = 'pending'",
        params![id, state, chrono::Utc::now().timestamp()],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("record the export state of acceptance {id}: {error}"))
}

async fn set_acceptance_status(
    db: &LocalDb,
    id: &str,
    status: &str,
    operation: Option<&str>,
) -> Result<(), String> {
    let (id, status, operation) = (
        id.to_string(),
        status.to_string(),
        operation.map(str::to_string),
    );
    let now = chrono::Utc::now().timestamp();
    db.write(|conn| {
        let (id, status, operation) = (id.clone(), status.clone(), operation.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "UPDATE branch_advance_acceptances
                        SET status = ?2, accepted_operation = COALESCE(?3, accepted_operation),
                            settled_at = CASE WHEN ?2 IN ('accepted', 'abandoned') THEN ?4 END
                      WHERE id = ?1 AND status = 'pending' AND (?2 = 'unknown' OR bracket_id IS NULL)
                      RETURNING project_id, branch, head_after",
                    params![id.as_str(), status.as_str(), operation.as_deref(), now],
                )
                .await?;
            let changed = match rows.next().await? {
                Some(row) => Some((row.text(0)?, row.text(1)?, row.text(2)?)),
                None => None,
            };
            let accepted = (status == "accepted").then_some(changed).flatten();
            drop(rows);
            if let Some((project, branch, head)) = accepted {
                conn.execute(
                    "UPDATE merge_requests SET head_sha = ?3, updated_at = ?4
                      WHERE project_id = ?1 AND source_branch = ?2 AND status = 'open'",
                    params![project, branch, head, now],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("settle acceptance {id}: {error}"))
}

#[derive(serde::Serialize, serde::Deserialize)]
struct CachedMergeConflict {
    base: Option<String>,
    ours: Option<String>,
    theirs: Option<String>,
    conflicted_tip: Option<String>,
    condition: String,
    incoming: Vec<(String, String, bool)>,
    scaffolding: Option<(String, Vec<String>)>,
    validation: Option<CachedMergeValidation>,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct CachedMergeValidation {
    commit: String,
    failures: Vec<(String, usize, usize, String)>,
}

impl CachedMergeConflict {
    fn of(value: &cairn_core_base::jj::ConflictDiagnostic) -> Self {
        Self {
            base: value.base.clone(),
            ours: value.ours.clone(),
            theirs: value.theirs.clone(),
            conflicted_tip: value.conflicted_tip.clone(),
            condition: value.condition.as_str().to_string(),
            scaffolding: value
                .scaffolding
                .as_ref()
                .map(|value| (value.commit.clone(), value.entries.clone())),
            validation: value
                .validation
                .as_ref()
                .map(|value| CachedMergeValidation {
                    commit: value.commit.clone(),
                    failures: value
                        .failures
                        .iter()
                        .map(|failure| {
                            (
                                failure.path.clone(),
                                failure.line,
                                failure.column,
                                failure.message.clone(),
                            )
                        })
                        .collect(),
                }),
            incoming: value
                .incoming
                .iter()
                .map(|file| {
                    (
                        file.path.clone(),
                        file.status.clone(),
                        file.classification
                            == cairn_core_base::jj::IncomingClassification::Conflicting,
                    )
                })
                .collect(),
        }
    }

    fn diagnostic(self) -> cairn_core_base::jj::ConflictDiagnostic {
        cairn_core_base::jj::ConflictDiagnostic {
            base: self.base,
            ours: self.ours,
            theirs: self.theirs,
            conflicted_tip: self.conflicted_tip,
            condition: cairn_core_base::jj::ConflictCondition::from_stored(&self.condition),
            heal_refusal: None,
            scaffolding: self.scaffolding.map(|(commit, entries)| {
                cairn_core_base::jj::ScaffoldingRefusal { commit, entries }
            }),
            validation: self
                .validation
                .map(|value| cairn_core_base::jj::ValidationRefusal {
                    commit: value.commit,
                    failures: value
                        .failures
                        .into_iter()
                        .map(
                            |(path, line, column, message)| cairn_vcs::parse_gate::ParseFailure {
                                path,
                                line,
                                column,
                                message,
                            },
                        )
                        .collect(),
                }),
            incoming: self
                .incoming
                .into_iter()
                .map(
                    |(path, status, conflict)| cairn_core_base::jj::IncomingFile {
                        path,
                        status,
                        classification: if conflict {
                            cairn_core_base::jj::IncomingClassification::Conflicting
                        } else {
                            cairn_core_base::jj::IncomingClassification::CleanOnRetry
                        },
                    },
                )
                .collect(),
        }
    }
}

enum DeclaredOutcome {
    Plan(cairn_core_base::jj::DeclaredMergeEdits),
    None,
    TimedOut,
}

struct RegenerablePlan {
    base: String,
    rules: crate::orchestrator::landing::RegenerateRules,
}

#[derive(Clone, Default)]
#[doc(hidden)]
pub struct Settlement {
    declared: Option<Arc<cairn_core_base::jj::DeclaredMergeEdits>>,
    regenerable: Option<Arc<RegenerablePlan>>,
}

impl Settlement {
    fn applied(&self) -> bool {
        self.declared.is_some() || self.regenerable.is_some()
    }
}

enum SettleOutcome {
    Settle(Settlement),
    Pending { regenerable_only: bool },
    None,
    TimedOut,
}

#[doc(hidden)]
pub enum Attempt {
    Prepared(Box<PreparedBranch>),
    Raced(String),
    Settle(Settlement),
}

#[doc(hidden)]
pub struct Context<'a> {
    #[doc(hidden)]
    pub orch: &'a Orchestrator,
    #[doc(hidden)]
    pub db: &'a LocalDb,
    #[doc(hidden)]
    pub shared_db: Arc<LocalDb>,
    #[doc(hidden)]
    pub observation_ticket: std::sync::atomic::AtomicI64,
    #[doc(hidden)]
    pub jj: cairn_core_base::jj::JjEnv,
    #[doc(hidden)]
    pub store: PathBuf,
    #[doc(hidden)]
    pub repo_path: String,
    #[doc(hidden)]
    pub request: &'a PreparationRequest,
    #[doc(hidden)]
    pub compute_budget: Duration,
    #[doc(hidden)]
    pub detached_budget: Duration,
    #[doc(hidden)]
    pub owned: std::sync::Mutex<Option<Arc<crate::orchestrator::BranchReservation>>>,
    #[doc(hidden)]
    pub pinned: std::sync::Mutex<Option<String>>,
    #[doc(hidden)]
    pub recorded: std::sync::atomic::AtomicBool,
    #[doc(hidden)]
    pub fenced_here: std::sync::Mutex<Option<String>>,
    #[doc(hidden)]
    pub held_by_batch: std::sync::Mutex<Option<String>>,
    #[doc(hidden)]
    pub compared: std::sync::Mutex<Option<(String, super::ReplayComparison)>>,
    #[doc(hidden)]
    pub started: std::time::Instant,
    #[doc(hidden)]
    pub cost: std::sync::Mutex<AttemptCost>,
}

#[derive(Default)]
#[doc(hidden)]
pub struct AttemptCost {
    attempt_started: Option<std::time::Instant>,
    coordinate: Option<cairn_core_base::jj::AdvanceCoordinate>,
    merge_mode: bool,
    allowance: Option<Duration>,
    probe: Option<cairn_core_base::jj::ReplayCostProbe>,
    phases: super::replay_cost::PhaseTimings,
    compute_exhausted: bool,
    failure_phase: Option<String>,
    deferred: Option<super::replay_cost::CostOutcome>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimeoutPhase {
    Probe,
    InheritedDrops,
    Compute,
    InstallExpiry,
}

impl TimeoutPhase {
    fn label(self) -> &'static str {
        match self {
            Self::Probe => "the already-current probe",
            Self::InheritedDrops => "reading earlier installs' drop claims",
            Self::Compute => "detached computation",
            Self::InstallExpiry => "waiting to install",
        }
    }
}

impl Context<'_> {
    fn with_cost(&self, update: impl FnOnce(&mut AttemptCost)) {
        if let Ok(mut cost) = self.cost.lock() {
            update(&mut cost);
        }
    }

    fn resolution(&self) -> String {
        let (take, drop) = self
            .request
            .explicit_cost
            .as_ref()
            .map_or((false, false), |cost| {
                (cost.take_committed_tip, cost.drop_incoming)
            });
        let resolution =
            super::replay_cost::resolution_fingerprint(take, drop, self.request.carry.as_deref());
        match &self.request.integration_withdrawal {
            Some(withdrawal) => format!("{resolution};withdraw={:?}", withdrawal.claims),
            None => resolution,
        }
    }

    fn timeout_key(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        merge_mode: bool,
    ) -> super::replay_cost::TimeoutKey {
        super::replay_cost::TimeoutKey {
            project_id: self.request.project_id.clone(),
            store_path: self.store.to_string_lossy().into_owned(),
            branch: coordinate.branch.clone(),
            head: coordinate.head.clone(),
            base_branch: coordinate.base_branch.clone(),
            base: coordinate.base.clone(),
            mode: super::replay_cost::ReplayMode::of(merge_mode),
            resolution: self.resolution(),
            engine_version: cairn_core_base::jj::REPLAY_ENGINE_VERSION,
        }
    }

    fn compute_allowance(&self, bound: Duration) -> cairn_core_base::jj::ComputeBudget {
        #[cfg(any(test, feature = "test-utils"))]
        if self.request.deadline.is_none() && testing::compute_unbounded(&self.store) {
            return cairn_core_base::jj::ComputeBudget::Unbounded;
        }
        within_deadline(self.request, bound).into()
    }

    fn request_budget(&self) -> Duration {
        self.request
            .explicit_cost
            .as_ref()
            .map_or(self.detached_budget, |cost| cost.budget)
    }

    async fn record_timeout_blocker(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
    ) -> Result<Option<super::replay_cost::TimeoutBlocker>, String> {
        use super::replay_cost;
        let (allowance, compute_ms, observed, merge_mode) = {
            let cost = self.cost.lock().map_err(|error| error.to_string())?;
            (
                cost.allowance,
                cost.phases.compute_ms,
                cost.probe
                    .as_ref()
                    .map(cairn_core_base::jj::ReplayCostProbe::observation)
                    .unwrap_or_default(),
                cost.merge_mode,
            )
        };
        let Some(allowance) = allowance else {
            return Ok(None);
        };
        let budget = self.request_budget();
        let (host, _) = replay_cost::host_context();
        let blocker = replay_cost::TimeoutBlocker {
            key: self.timeout_key(coordinate, merge_mode),
            phase: observed.phase,
            compute_ms: compute_ms.unwrap_or_default(),
            allowance_ms: replay_cost::millis(allowance),
            budget_ms: replay_cost::millis(budget),
            observed,
            build: replay_cost::build_identity().await,
            host,
            recorded_at: chrono::Utc::now().timestamp(),
        };
        replay_cost::record_blocker(self.db, &blocker).await?;
        Ok(Some(blocker))
    }

    async fn record_cost_sample(&self, result: &Result<PreparedBranch, PreparationRefusal>) {
        use super::replay_cost::{self, BudgetClass, CostOutcome, ReplayCostEvidence};
        let Ok(mut cost) = self.cost.lock().map(|mut cost| std::mem::take(&mut *cost)) else {
            return;
        };
        let Some(coordinate) = cost.coordinate.take() else {
            return;
        };
        let request = self.request;
        let started = request
            .explicit_cost
            .as_ref()
            .map_or(self.started, |explicit| explicit.started);
        cost.phases.proof_ms = request.explicit_cost.as_ref().map(|explicit| {
            replay_cost::millis(self.started.saturating_duration_since(explicit.started))
        });
        cost.phases.total_ms = replay_cost::millis(started.elapsed());
        let outcome = match result {
            Ok(prepared) if prepared.advanced => CostOutcome::Installed,
            Ok(_) => cost.deferred.take().unwrap_or(CostOutcome::AlreadyCurrent),
            Err(refusal) => refusal_outcome(refusal, cost.compute_exhausted),
        };
        let (host, load1) = replay_cost::host_context();
        let evidence = ReplayCostEvidence {
            version: replay_cost::EVIDENCE_VERSION,
            engine_version: cairn_core_base::jj::REPLAY_ENGINE_VERSION,
            build: replay_cost::build_identity().await,
            recorded_at: chrono::Utc::now().timestamp(),
            host,
            load1,
            branch: coordinate.branch.clone(),
            head: coordinate.head.clone(),
            base_branch: coordinate.base_branch.clone(),
            base: coordinate.base.clone(),
            mode: replay_cost::ReplayMode::of(cost.merge_mode),
            budget_class: if request.explicit_replay {
                BudgetClass::Explicit
            } else {
                BudgetClass::Background
            },
            resolution: self.resolution(),
            observed: cost
                .probe
                .as_ref()
                .map(cairn_core_base::jj::ReplayCostProbe::observation)
                .unwrap_or_default(),
            phases: cost.phases,
            budget_ms: replay_cost::millis(self.request_budget()),
            compute_allowance_ms: cost.allowance.map(replay_cost::millis),
            outcome,
            failure_phase: cost.failure_phase,
            diagnostic: None,
        };
        if let Err(error) =
            replay_cost::record_sample(self.db, &request.project_id, &self.store, &evidence).await
        {
            log::warn!("replay cost of `{}`: {error}", request.branch);
        }
    }

    fn fence_action(&self) -> String {
        if self.request.explicit_replay {
            format!("Replaying `{}`", self.request.branch)
        } else {
            format!(
                "Preparing `{}` for a {}",
                self.request.branch,
                self.request.purpose.label()
            )
        }
    }

    async fn refuse_fenced(
        &self,
        _guard: &JjStoreGuard,
        bookmarks: &[&str],
    ) -> Result<(), PreparationRefusal> {
        crate::orchestrator::branch_recovery::refuse_if_fenced(
            self.db,
            &self.store,
            bookmarks,
            &self.fence_action(),
        )
        .await
        .map_err(|refusal| PreparationRefusal::Fenced { refusal })
    }

    async fn refuse_any_fence(&self, guard: &JjStoreGuard) -> Result<(), PreparationRefusal> {
        let fences = crate::orchestrator::branch_recovery::fences(self.db, &self.store)
            .await
            .map_err(|error| PreparationRefusal::Fenced {
                refusal: format!(
                    "{} refused: the branch recovery fences could not be read ({error})",
                    self.fence_action()
                ),
            })?;
        let fenced: Vec<&str> = fences
            .iter()
            .flat_map(|fence| fence.affected.iter().map(String::as_str))
            .collect();
        self.refuse_fenced(guard, &fenced).await
    }

    async fn persist_recoveries(
        &self,
        _guard: &JjStoreGuard,
        operation: &str,
        recoveries: Vec<cairn_core_base::jj::RecoveryCoordinates>,
    ) -> Option<String> {
        let fenced = persist_preparation_recoveries(
            self.db,
            &self.request.project_id,
            &self.store,
            &self.request.branch,
            self.request.explicit_replay,
            operation,
            recoveries,
        )
        .await?;
        self.recorded
            .store(true, std::sync::atomic::Ordering::SeqCst);
        *self.fenced_here.lock().unwrap() = Some(fenced.clone());
        Some(fenced)
    }

    fn take_fenced_here(&self) -> Option<String> {
        self.fenced_here.lock().unwrap().take()
    }

    fn reserved(&self) -> Option<Arc<crate::orchestrator::BranchReservation>> {
        self.owned.lock().unwrap().clone()
    }

    fn require_reserved(&self) -> Result<(), PreparationRefusal> {
        match self.reserved() {
            Some(_) => Ok(()),
            None => Err(PreparationRefusal::Busy(BusyReason::ReservationRequired)),
        }
    }

    fn refuse_foreign(&self, guard: &JjStoreGuard) -> Result<(), PreparationRefusal> {
        let owned = self.reserved();
        self.orch
            .refuse_foreign_reservations(guard, owned.as_deref())
            .map_err(|holder| PreparationRefusal::Busy(BusyReason::Reservation(holder)))
    }

    async fn refuse_published(&self, guard: &JjStoreGuard) -> Result<(), PreparationRefusal> {
        let Some(probe) = &self.request.write_replay else {
            return Ok(());
        };
        match probe.published_under_guard(guard).await {
            Ok(false) => Ok(()),
            Ok(true) => Err(PreparationRefusal::AlreadyPublished),
            Err(error) => Err(PreparationRefusal::Repository(format!(
                "whether this write was already published is unknown: {error}"
            ))),
        }
    }

    async fn ensure_reserved(
        &self,
    ) -> Result<Arc<crate::orchestrator::BranchReservation>, PreparationRefusal> {
        if let Some(held) = self.reserved() {
            return Ok(held);
        }
        let wait = within_deadline(self.request, self.request.lock_wait);
        let purpose = format!(
            "branch preparation of `{}` for {}",
            self.request.branch,
            self.request.purpose.label()
        );
        let reservation = Arc::new(
            self.orch
                .reserve_branches(&self.store, &[self.request.branch.as_str()], &purpose, wait)
                .await
                .map_err(|holder| PreparationRefusal::Busy(BusyReason::Reservation(holder)))?,
        );
        *self.owned.lock().unwrap() = Some(reservation.clone());
        Ok(reservation)
    }

    async fn refuse_unpublished_default(
        &self,
        relationship: &BaseRelationship,
    ) -> Result<(), PreparationRefusal> {
        if relationship.base_branch != relationship.project_default {
            return Ok(());
        }
        crate::orchestrator::unlanded_default::refuse_base_carry(
            self.db,
            &self.request.project_id,
            Path::new(&self.repo_path),
            &self.store,
            &relationship.base_branch,
        )
        .await
        .map_err(PreparationRefusal::Repository)
    }

    #[doc(hidden)]
    pub async fn attempt(
        &self,
        attempt: u32,
        settlement: Settlement,
    ) -> Result<Attempt, PreparationRefusal> {
        let request = self.request;
        let branch = request.branch.as_str();
        self.with_cost(|cost| {
            *cost = AttemptCost {
                attempt_started: Some(std::time::Instant::now()),
                ..AttemptCost::default()
            }
        });

        *self.pinned.lock().unwrap() = request.exact_destination.clone();
        let guard = self.lock("snapshot").await?;
        off_frame(|| self.refuse_retired_check_target(&guard)).await?;
        self.refuse_published(&guard).await?;
        let merge_mode = crate::orchestrator::catch_up::mode_for(
            self.db,
            &request.project_id,
            &self.store,
            branch,
        )
        .await
        .map_err(PreparationRefusal::Repository)?
        .is_some();
        self.refuse_fenced(&guard, &[branch]).await?;
        let relationship = self.relationship().await?;
        if request.recovery_base.is_some()
            && relationship.base_branch != relationship.project_default
        {
            return Err(PreparationRefusal::Moved {
                what: format!(
                    "the PR target {} is no longer the project default",
                    relationship.base_branch
                ),
            });
        }
        if !merge_mode {
            crate::execution::contribution_branch::refuse_replay(
                self.db,
                &relationship.owner_job_id,
                branch,
            )
            .await
            .map_err(|reason| PreparationRefusal::Unresolved {
                coordinate: branch.to_string(),
                reason,
            })?;
        }
        self.refuse_held_branch(&relationship).await?;

        let ticket =
            crate::orchestrator::conflict_wake::begin(self.db, &request.project_id, branch)
                .await
                .map_err(PreparationRefusal::Repository)?;
        self.observation_ticket
            .store(ticket, std::sync::atomic::Ordering::SeqCst);
        if relationship.is_direct_target(branch) {
            return self.direct_target(guard, relationship, attempt).await;
        }
        let (guard, snapshot) = self.capture(guard, &relationship).await?;
        let (guard, snapshot, on_regenerated_base) =
            off_frame(|| self.pin_regenerated_base(guard, &relationship, snapshot)).await?;
        let (guard, snapshot) = if on_regenerated_base {
            (guard, snapshot)
        } else {
            self.pin_session_base(guard, &relationship, snapshot)
                .await?
        };
        let coordinate = snapshot.coordinate().clone();
        if let Some(expected) = &request.recovery_base {
            if *expected != coordinate.base {
                return Err(PreparationRefusal::Moved {
                    what: format!("the target moved from {expected} to {}", coordinate.base),
                });
            }
        }
        if let Some(expected) = &request.expected_head {
            if *expected != coordinate.head {
                drop(guard);
                return Err(PreparationRefusal::Moved {
                    what: format!(
                        "`{branch}` is at {}, not the {expected} this preparation is for",
                        coordinate.head
                    ),
                });
            }
        }
        let debt = self.settle_acceptance_debt(&coordinate.head).await?;
        if let Some(debt) = &debt {
            if request.purpose.actionable() {
                return Err(PreparationRefusal::Busy(BusyReason::AcceptanceDebt {
                    acceptance_id: debt.id.clone(),
                    status: debt.status.clone(),
                }));
            }
        }
        let (guard, recovered_export) = self
            .recover_pending_export(guard, &coordinate.head, debt.is_none())
            .await?;
        if let Some(refusal) = self.take_fenced_here() {
            drop(guard);
            return Err(PreparationRefusal::Fenced { refusal });
        }
        let (guard, (snapshot, prepared)) = {
            let budget = self.compute_allowance(self.compute_budget);
            under_guard(guard, "check already prepared", move || {
                let prepared = snapshot.already_prepared(budget);
                (snapshot, prepared)
            })
            .await?
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(cairn_core_base::jj::AdvanceComputeError::TimedOut) => {
                drop(guard);
                let timed_out = self
                    .timed_out(&relationship, &coordinate, TimeoutPhase::Probe)
                    .await;
                return off_frame(|| {
                    self.with_advance_pending(
                        merge_mode,
                        &relationship,
                        &coordinate,
                        attempt,
                        recovered_export,
                        timed_out,
                    )
                })
                .await;
            }
            Err(cairn_core_base::jj::AdvanceComputeError::Repository(error)) => {
                return Err(PreparationRefusal::Repository(error));
            }
            Err(other) => {
                return Err(PreparationRefusal::Repository(format!(
                    "the already-prepared probe refused: {other:?}"
                )));
            }
        };
        if let Some(tree) = prepared {
            drop(guard);
            // WHY: A regenerated base says nothing about the live one, and claiming a newer
            // ticket here would drop the recovery waiting to carry the branch onto it.
            if !on_regenerated_base {
                crate::orchestrator::conflict_wake::clean_ordered(
                    self.orch,
                    self.db,
                    &request.project_id,
                    branch,
                    &coordinate.head,
                    &coordinate.base,
                    self.observation_ticket
                        .load(std::sync::atomic::Ordering::SeqCst),
                )
                .await
                .map_err(PreparationRefusal::Repository)?;
            }
            let warnings = match &debt {
                Some(debt) => vec![format!(
                    "acceptance {} of this branch is {}; no writer may publish onto it until it \
                     is settled",
                    debt.id, debt.status
                )],
                None => Vec::new(),
            };
            return Ok(Attempt::Prepared(Box::new(PreparedBranch {
                warnings,
                project_id: request.project_id.clone(),
                store: self.store.clone(),
                branch: branch.to_string(),
                head_before: coordinate.head.clone(),
                pinned_base: self.is_pinned(&coordinate.base),
                head_after: coordinate.head,
                tree,
                provenance: Provenance::Prepared { relationship },
                base_commit: coordinate.base,
                advanced: false,
                export: recovered_export,
                attempts: attempt,
                session: None,
                advance_pending: None,
                declined_carry: None,
            })));
        }
        if let Some(debt) = debt {
            return Err(PreparationRefusal::Busy(BusyReason::AcceptanceDebt {
                acceptance_id: debt.id,
                status: debt.status,
            }));
        }
        self.refuse_unpublished_default(&relationship).await?;
        self.require_reserved()?;
        let (jj, store, own) = (self.jj.clone(), self.store.clone(), branch.to_string());
        let (guard, tracked) = under_guard(guard, "track own remote", move || {
            cairn_core_base::jj::track_own_remote_of_same_lineage(&jj, &store, &own)
        })
        .await?;
        let (guard, snapshot) = match tracked {
            Ok(true) => {
                drop(snapshot);
                let (guard, snapshot) = self.capture(guard, &relationship).await?;
                if snapshot.coordinate() != &coordinate {
                    return Ok(Attempt::Raced(
                        "tracking origin's copy moved the captured coordinate".to_string(),
                    ));
                }
                (guard, snapshot)
            }
            Ok(false) => (guard, snapshot),
            Err(error) => {
                log::warn!("branch preparation could not track origin's `{branch}`: {error}");
                (guard, snapshot)
            }
        };
        let guard =
            if request.purpose == PreparationPurpose::OwnerCommit && !request.explicit_replay {
                let (returned, bound) = self.bound_session(guard, &coordinate, false).await?;
                if let Some(bound) = bound {
                    let retry = if self.refuse_parent_conflict(&relationship).await.is_ok() {
                        self.session_at(&coordinate).await?
                    } else {
                        None
                    };
                    let (returned, tree) = self.tree_of(returned, &coordinate.head).await?;
                    drop(returned);

                    if let Some(conflict) = retry {
                        if let Err(error) = crate::orchestrator::conflict_wake::observe_ordered(
                            self.orch,
                            self.db,
                            crate::orchestrator::conflict_wake::Observation {
                                project_id: &request.project_id,
                                branch,
                                source_head: &coordinate.head,
                                base_head: &coordinate.base,
                                paths: &conflict.paths,
                                detail: None,
                            },
                            self.observation_ticket
                                .load(std::sync::atomic::Ordering::SeqCst),
                        )
                        .await
                        {
                            log::warn!("bound conflict wake for `{branch}`: {error}");
                        }
                    }
                    return Ok(Attempt::Prepared(Box::new(PreparedBranch {
                        project_id: request.project_id.clone(),
                        store: self.store.clone(),
                        branch: branch.to_string(),
                        head_before: coordinate.head.clone(),
                        pinned_base: self.is_pinned(&coordinate.base),
                        head_after: coordinate.head,
                        tree,
                        provenance: Provenance::Prepared { relationship },
                        base_commit: coordinate.base,
                        advanced: false,
                        export: recovered_export,
                        attempts: attempt,
                        session: Some(bound),
                        warnings: Vec::new(),
                        advance_pending: None,
                        declined_carry: None,
                    })));
                }
                returned
            } else {
                guard
            };
        if let Some(clause) = self.held_by_batch() {
            drop(guard);
            return off_frame(|| {
                self.with_advance_pending(
                    merge_mode,
                    &relationship,
                    &coordinate,
                    attempt,
                    recovered_export,
                    Err(PreparationRefusal::Busy(BusyReason::RunBatch(clause))),
                )
            })
            .await;
        }
        if !request.explicit_replay && request.carry.is_none() && !settlement.applied() {
            if let Some(conflict) = self.session_at(&coordinate).await? {
                self.refuse_parent_conflict(&relationship).await?;
                drop(guard);

                if let Err(error) = crate::orchestrator::conflict_wake::observe_ordered(
                    self.orch,
                    self.db,
                    crate::orchestrator::conflict_wake::Observation {
                        project_id: &request.project_id,
                        branch,
                        source_head: &coordinate.head,
                        base_head: &coordinate.base,
                        paths: &conflict.paths,
                        detail: None,
                    },
                    self.observation_ticket
                        .load(std::sync::atomic::Ordering::SeqCst),
                )
                .await
                {
                    log::warn!("cached conflict wake for `{branch}`: {error}");
                }
                return Err(PreparationRefusal::Conflict(conflict));
            }
        }
        if let Some(quarantine) =
            load_reconcile_quarantine(self.db, &request.project_id, &self.store, branch)
                .await
                .map_err(PreparationRefusal::Repository)?
        {
            if !request.explicit_replay
                && quarantine.failure_kind == cairn_core_base::jj::RECONCILE_TIMEOUT
                && quarantine_blocks_automatic_replay(
                    &quarantine,
                    Some(&coordinate.head),
                    &format!("automatic preparation of {branch}"),
                )
            {
                let cooldown = PreparationRefusal::Cooldown {
                    fingerprint: quarantine.fingerprint.clone(),
                    retry_at: quarantine.retry_at(),
                };
                drop(guard);
                return off_frame(|| {
                    self.with_advance_pending(
                        merge_mode,
                        &relationship,
                        &coordinate,
                        attempt,
                        recovered_export,
                        Err(cooldown),
                    )
                })
                .await;
            }
        }
        let continued = off_frame(|| {
            self.continue_attempt(
                attempt,
                guard,
                relationship.clone(),
                snapshot,
                recovered_export.clone(),
                settlement,
                merge_mode,
            )
        })
        .await;
        off_frame(|| {
            self.with_advance_pending(
                merge_mode,
                &relationship,
                &coordinate,
                attempt,
                recovered_export,
                continued,
            )
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn continue_attempt(
        &self,
        attempt: u32,
        guard: JjStoreGuard,
        relationship: BaseRelationship,
        snapshot: cairn_core_base::jj::BranchAdvanceSnapshot,
        recovered_export: PreparedExport,
        settlement: Settlement,
        merge_mode: bool,
    ) -> Result<Attempt, PreparationRefusal> {
        let request = self.request;
        let branch = request.branch.as_str();
        let coordinate = snapshot.coordinate().clone();
        let declared = settlement.declared.clone();
        self.refuse_parent_conflict(&relationship).await?;
        if merge_mode {
            if let Some(quarantine) =
                load_reconcile_quarantine(self.db, &request.project_id, &self.store, branch)
                    .await
                    .map_err(PreparationRefusal::Repository)?
            {
                if quarantine.observed_tip() == coordinate.head
                    && quarantine.observed_dest() == Some(coordinate.base.as_str())
                    && (!request.explicit_replay
                        || quarantine.failure_kind == cairn_core_base::jj::MERGE_CATCH_UP_REFUSED)
                {
                    let cached = self.merge_quarantine_payload().await?;
                    if let Ok(cached) = serde_json::from_str::<CachedMergeConflict>(&cached) {
                        drop(guard);
                        return self
                            .conflicted(&relationship, &coordinate, cached.diagnostic(), true)
                            .await;
                    }
                    return Err(PreparationRefusal::Repository(cached));
                }
            }
        }
        if let Some(edits) = &declared {
            if edits.expected_head != coordinate.head || edits.expected_base != coordinate.base {
                return Ok(Attempt::Raced(format!(
                    "the declared merge plan was proven at {} onto {}, but the branch is at {} \
                     onto {}",
                    edits.expected_head, edits.expected_base, coordinate.head, coordinate.base
                )));
            }
        }
        if let Some(plan) = &settlement.regenerable {
            if plan.base != coordinate.base {
                return Ok(Attempt::Raced(format!(
                    "the regenerable paths were read at base {}, but the base is at {}",
                    plan.base, coordinate.base
                )));
            }
        }
        let settlement_applied = settlement.applied();
        if let Some(carry) = &request.carry {
            if carry.expected_pre_tip != coordinate.head {
                return Err(PreparationRefusal::Moved {
                    what: format!(
                        "the resolution carry was computed for {}, but `{branch}` is at {}",
                        carry.expected_pre_tip, coordinate.head
                    ),
                });
            }
        }
        if let Some(planned) = &request.carry_base {
            if *planned != coordinate.base {
                return Err(PreparationRefusal::Moved {
                    what: format!(
                        "the resolution carry was planned onto {planned}, but base `{}` is at {}",
                        coordinate.base_branch, coordinate.base
                    ),
                });
            }
        }
        if request.explicit_replay {
            let key = self.timeout_key(&coordinate, merge_mode);
            let allowance = within_deadline(request, self.compute_budget);
            #[cfg(any(test, feature = "test-utils"))]
            let allowance = testing::replay_allowance(&self.store, allowance, false);
            if let Some(blocker) = super::replay_cost::matching_blocker(self.db, &key, allowance)
                .await
                .map_err(PreparationRefusal::Repository)?
            {
                drop(guard);
                return Err(PreparationRefusal::RepeatTimeout(Box::new(blocker)));
            }
            if let Some(recorded) = load_active_session(self.db, branch)
                .await
                .map_err(PreparationRefusal::Repository)?
                .filter(ConflictSession::is_heal_refused)
                .and_then(|session| session.heal_refusal)
                .filter(|recorded| {
                    recorded.refuses(&coordinate.head, &coordinate.base, &self.resolution())
                })
            {
                drop(guard);
                return Err(PreparationRefusal::RepeatHealRefused(Box::new(recorded)));
            }
        }
        #[cfg(any(test, feature = "test-utils"))]
        testing::observe_replay(&self.store, testing::ReplayAdmissionObservation::Dependents);
        let snapshot = snapshot.with_dependent_bookmarks(self.dependents().await?);
        let replay_floor = crate::execution::contribution_branch::replay_floor(
            self.db,
            &relationship.owner_job_id,
        )
        .await
        .map_err(PreparationRefusal::Repository)?;
        let replay_floor = match replay_floor {
            Some(floor) => cairn_vcs::jj::StoreGit::of(&self.store)
                .and_then(|git| git.is_ancestor(&floor, &coordinate.head))
                .map_err(PreparationRefusal::Repository)?
                .then_some(floor),
            None => None,
        };
        let snapshot = match replay_floor {
            Some(floor) if merge_mode => {
                return Err(PreparationRefusal::Unresolved {
                    coordinate: branch.to_string(),
                    reason: format!(
                        "`{branch}` is stacked on a merged dependency whose commits a replay \
                         must skip (from {floor}), and a merge catch-up cannot skip them; end \
                         the merge catch-up mode on `{branch}` so it can be replayed onto upstream"
                    ),
                })
            }
            Some(floor) => snapshot
                .with_replay_floor(&floor)
                .map_err(|error| PreparationRefusal::Repository(error.to_string()))?,
            None => snapshot,
        };
        let (guard, snapshot, inherited) = match self.inherited_drops(guard, snapshot).await? {
            Inherited::Claims(guard, snapshot, claims) => (guard, *snapshot, claims),
            Inherited::TimedOut => {
                return self
                    .timed_out(&relationship, &coordinate, TimeoutPhase::InheritedDrops)
                    .await
            }
        };
        drop(guard);

        let jj = self.jj.clone();
        let carry = request.carry.clone();
        let budget = self.compute_allowance(self.detached_budget);
        #[cfg(any(test, feature = "test-utils"))]
        let budget = match budget {
            cairn_core_base::jj::ComputeBudget::Finite(allowance) => {
                testing::replay_allowance(&self.store, allowance, true).into()
            }
            cairn_core_base::jj::ComputeBudget::Unbounded => budget,
        };
        #[cfg(any(test, feature = "test-utils"))]
        testing::observe_replay(
            &self.store,
            testing::ReplayAdmissionObservation::Compute { allowance: budget },
        );
        let probe = cairn_core_base::jj::ReplayCostProbe::default();
        let snapshot = snapshot.with_cost_probe(probe.clone());
        let snapshot = match request.integration_withdrawal.as_deref() {
            Some(withdrawal) => snapshot.with_integration_withdrawal(withdrawal.clone()),
            None => snapshot,
        };
        let snapshot = match &settlement.regenerable {
            Some(plan) => {
                let plan = plan.clone();
                snapshot.with_regenerable_paths(cairn_core_base::jj::RegenerablePaths::new(
                    move |path| plan.rules.covers(path),
                ))
            }
            None => snapshot,
        };
        self.with_cost(|cost| {
            cost.phases.capture_ms = cost
                .attempt_started
                .map(|started| super::replay_cost::millis(started.elapsed()));
            cost.coordinate = Some(coordinate.clone());
            cost.merge_mode = merge_mode;
            cost.allowance = budget.duration();
            cost.probe = Some(probe);
        });
        #[cfg(any(test, feature = "test-utils"))]
        let budget = if testing::compute_starved(&self.store) {
            Duration::ZERO.into()
        } else {
            budget
        };
        let compute_started = std::time::Instant::now();
        #[cfg(any(test, feature = "test-utils"))]
        let hook_store = self.store.clone();
        #[cfg(any(test, feature = "test-utils"))]
        let (refused_store, refused_coordinate) = (self.store.clone(), coordinate.clone());
        let computed = tokio::task::spawn_blocking(move || {
            #[cfg(any(test, feature = "test-utils"))]
            testing::during_compute(&hook_store);
            let computed = if merge_mode {
                cairn_core_base::jj::compute_branch_merge_advance(
                    &jj,
                    snapshot,
                    carry.as_deref(),
                    budget,
                )
            } else {
                cairn_core_base::jj::compute_branch_advance_with_declared(
                    &jj,
                    snapshot,
                    carry.as_deref(),
                    declared.as_deref(),
                    budget,
                )
            };
            #[cfg(any(test, feature = "test-utils"))]
            let computed =
                testing::substituted_heal_refusal(&refused_store, &refused_coordinate, computed);
            let candidate = computed?;
            let changes =
                tokio::runtime::Handle::current().block_on(candidate.withdrawal_changed_paths())?;
            Ok((candidate, changes))
        })
        .await
        .map_err(|error| PreparationRefusal::Repository(format!("preparation worker: {error}")))?;
        self.with_cost(|cost| {
            cost.phases.compute_ms = Some(super::replay_cost::millis(compute_started.elapsed()));
        });

        let (candidate, withdrawal_changes) = match computed {
            Ok(candidate) => candidate,
            Err(cairn_core_base::jj::AdvanceComputeError::BaseConflicted { base }) => {
                return Err(PreparationRefusal::BaseConflicted {
                    base_branch: coordinate.base_branch,
                    base,
                })
            }
            Err(cairn_core_base::jj::AdvanceComputeError::Repository(error)) => {
                if merge_mode && error.contains(cairn_core_base::jj::MERGE_CATCH_UP_REFUSAL) {
                    let guard = self.lock("record merge refusal").await?;
                    if let Some(raced) = self.moved_since(&relationship, &coordinate).await? {
                        return Ok(Attempt::Raced(raced));
                    }
                    self.refuse_fenced(&guard, &[branch]).await?;
                    self.record_merge_quarantine(
                        &coordinate,
                        cairn_core_base::jj::MERGE_CATCH_UP_REFUSED,
                        &error,
                    )
                    .await?;
                    drop(guard);
                    let mut report = cairn_core_base::jj::ReconcileReport::default();
                    report
                        .merge_refused
                        .insert(branch.to_string(), error.clone());
                    if request.purpose.actionable() {
                        crate::orchestrator::catch_up::announce_reconcile_outcome(
                            self.orch,
                            self.db,
                            &request.project_id,
                            &self.store,
                            branch,
                            &relationship.base_branch,
                            &report,
                        )
                        .await;
                    }
                }
                return Err(PreparationRefusal::Repository(error));
            }
            Err(cairn_core_base::jj::AdvanceComputeError::TimedOut) => {
                #[cfg(any(test, feature = "test-utils"))]
                testing::observe_replay(
                    &self.store,
                    testing::ReplayAdmissionObservation::Timeout {
                        phase: format!("{:?}", TimeoutPhase::Compute),
                    },
                );
                self.with_cost(|cost| cost.compute_exhausted = true);
                return self
                    .timed_out(&relationship, &coordinate, TimeoutPhase::Compute)
                    .await;
            }
            Err(cairn_core_base::jj::AdvanceComputeError::UnverifiedIntegration(refusal)) => {
                let message = super::replay_requests::integration_refusal_text(
                    &refusal,
                    &coordinate.head,
                    None,
                );
                if request.purpose.actionable() {
                    let guard = self.lock("record integration refusal").await?;
                    if let Some(raced) = self.moved_since(&relationship, &coordinate).await? {
                        return Ok(Attempt::Raced(raced));
                    }
                    self.refuse_fenced(&guard, &[branch]).await?;
                    let intent_id = self
                        .outcome_intent(&coordinate.base_branch, &coordinate.base)
                        .await?;
                    super::replay_requests::record_integration_refusal(
                        self.db,
                        &intent_id,
                        branch,
                        &coordinate.head,
                        &refusal,
                    )
                    .await
                    .map_err(PreparationRefusal::Repository)?;
                }
                return Err(PreparationRefusal::Repository(message));
            }
            Err(cairn_core_base::jj::AdvanceComputeError::AmbiguousOwnership { commit }) => {
                return Err(PreparationRefusal::AmbiguousOwnership {
                    branch: branch.to_string(),
                    commit,
                });
            }
            Err(cairn_core_base::jj::AdvanceComputeError::HealRefused(diagnostic)) => {
                let Some(refusal) = diagnostic.heal_refusal.clone() else {
                    return Err(PreparationRefusal::Repository(
                        "an ancestry heal refusal carried no guard".to_string(),
                    ));
                };
                return match self
                    .conflicted(&relationship, &coordinate, *diagnostic, true)
                    .await
                {
                    Err(PreparationRefusal::Conflict(conflict)) => {
                        log::warn!(
                            "replay of `{branch}` at {} onto `{}` at {} was not installed. {}",
                            coordinate.head,
                            coordinate.base_branch,
                            coordinate.base,
                            crate::orchestrator::conflict_session::heal_refused_condition(&refusal)
                        );
                        Err(PreparationRefusal::HealRefused {
                            conflict,
                            refusal: Box::new(refusal),
                        })
                    }
                    other => other,
                };
            }
            Err(cairn_core_base::jj::AdvanceComputeError::CoordinatesChanged) => {
                return Ok(Attempt::Raced(
                    "the declared plan or carry no longer matches the captured head and base"
                        .to_string(),
                ));
            }
            Err(
                error @ (cairn_core_base::jj::AdvanceComputeError::UnknownEvidence { .. }
                | cairn_core_base::jj::AdvanceComputeError::UnaccountedRemoteCommits {
                    ..
                }
                | cairn_core_base::jj::AdvanceComputeError::EvidenceLimit { .. }),
            ) => {
                return Err(PreparationRefusal::Repository(error.to_string()));
            }
            Err(cairn_core_base::jj::AdvanceComputeError::Conflict(diagnostic)) => {
                let diagnostic = *diagnostic;
                let mut assess_basis = true;
                if !settlement_applied {
                    match self
                        .settle_conflict(&coordinate, &diagnostic, merge_mode)
                        .await?
                    {
                        SettleOutcome::Settle(settlement) => {
                            return Ok(Attempt::Settle(settlement))
                        }
                        SettleOutcome::Pending { regenerable_only }
                            if coordinate.base_branch == relationship.project_default =>
                        {
                            let paths = diagnostic.conflicting_paths();
                            let ticket = self
                                .observation_ticket
                                .load(std::sync::atomic::Ordering::SeqCst);
                            if !regenerable_only {
                                crate::orchestrator::conflict_wake::observe_ordered(
                                    self.orch,
                                    self.db,
                                    crate::orchestrator::conflict_wake::Observation {
                                        project_id: &request.project_id,
                                        branch,
                                        source_head: &coordinate.head,
                                        base_head: &coordinate.base,
                                        paths: &paths,
                                        detail: None,
                                    },
                                    ticket,
                                )
                                .await
                                .map_err(PreparationRefusal::Repository)?;
                            }
                            super::regenerate::schedule_recovery(
                                self.orch,
                                self.shared_db.clone(),
                                (
                                    self.store.clone(),
                                    request.project_id.clone(),
                                    branch.to_string(),
                                ),
                                super::regenerate::Recovery {
                                    target: coordinate.base_branch.clone(),
                                    source: coordinate.head.clone(),
                                    base: coordinate.base.clone(),
                                    paths: paths.clone(),
                                    ticket,
                                },
                            );
                            return Err(PreparationRefusal::RegenerationPending(Box::new(
                                BaseConflict {
                                    branch: branch.to_string(),
                                    head: coordinate.head.clone(),
                                    base_branch: coordinate.base_branch.clone(),
                                    base_commit: coordinate.base.clone(),
                                    paths,
                                    record: ConflictRecord::CheckEvidence {
                                        intent_id: String::new(),
                                        owner_notice: None,
                                    },
                                },
                            )));
                        }
                        SettleOutcome::Pending { .. } => {}
                        SettleOutcome::TimedOut => {
                            log::warn!(
                                "declared merge plan for `{branch}` timed out at {}:{}; \
                                 recording the conflict with the earlier resolution basis",
                                coordinate.head,
                                coordinate.base
                            );
                            assess_basis = false;
                        }
                        SettleOutcome::None => {}
                    }
                }
                return self
                    .conflicted(&relationship, &coordinate, diagnostic, assess_basis)
                    .await;
            }
        };
        let tree = candidate.tree().map_err(PreparationRefusal::Repository)?;
        if request.carry_policy == CarryPolicy::WhenPatchChanges
            && candidate.head() != coordinate.head
            && request.carry.is_none()
            && !settlement_applied
        {
            if let Some(declined) = self
                .decline_unchanged_carry(
                    attempt,
                    &relationship,
                    &coordinate,
                    candidate.head(),
                    &recovered_export,
                )
                .await?
            {
                return Ok(declined);
            }
        }
        if candidate.head() == coordinate.head {
            crate::orchestrator::conflict_wake::clean_ordered(
                self.orch,
                self.db,
                &request.project_id,
                branch,
                &coordinate.head,
                &coordinate.base,
                self.observation_ticket
                    .load(std::sync::atomic::Ordering::SeqCst),
            )
            .await
            .map_err(PreparationRefusal::Repository)?;
            return Ok(Attempt::Prepared(Box::new(PreparedBranch {
                project_id: request.project_id.clone(),
                store: self.store.clone(),
                branch: branch.to_string(),
                head_before: coordinate.head.clone(),
                pinned_base: self.is_pinned(&coordinate.base),
                head_after: coordinate.head,
                tree,
                provenance: Provenance::Prepared { relationship },
                base_commit: coordinate.base,
                advanced: false,
                export: recovered_export,
                attempts: attempt,
                session: None,
                warnings: Vec::new(),
                advance_pending: None,
                declined_carry: None,
            })));
        }

        #[cfg(any(test, feature = "test-utils"))]
        testing::before_install(&self.store, attempt);

        let install_started = std::time::Instant::now();
        self.ensure_reserved().await?;
        let guard = self.lock("install").await?;
        off_frame(|| self.refuse_retired_check_target(&guard)).await?;
        self.refuse_published(&guard).await?;
        let current = self.relationship().await?;
        if !current.same_base(&relationship) {
            return Ok(Attempt::Raced(relationship_change(&relationship, &current)));
        }
        self.refuse_held_branch(&current).await?;

        if let Some(clause) = self.held_by_batch() {
            return Ok(Attempt::Raced(format!(
                "{} took the branch during computation",
                hold_clause_batch(&clause)
            )));
        }
        self.refuse_unpublished_default(&current).await?;
        self.refuse_parent_conflict(&current).await?;
        self.refuse_fenced(&guard, &[branch]).await?;
        let current_merge_mode = crate::orchestrator::catch_up::mode_for(
            self.db,
            &request.project_id,
            &self.store,
            branch,
        )
        .await
        .map_err(PreparationRefusal::Repository)?
        .is_some();
        if current_merge_mode != merge_mode {
            return Ok(Attempt::Raced(
                "the branch catch-up mode changed during computation".to_string(),
            ));
        }
        let regenerations = self
            .record_regenerations(&candidate, &settlement, &coordinate)
            .await?;
        let acceptance = match self.record_pending_acceptance(&candidate, &inherited).await {
            Ok(acceptance) => acceptance,
            Err(refusal) => {
                super::regenerate::abandon(self.db, &request.project_id, &regenerations).await;
                return Err(refusal);
            }
        };
        let jj = self.jj.clone();
        #[cfg(any(test, feature = "test-utils"))]
        let expired = testing::install_expired(&self.store);
        #[cfg(not(any(test, feature = "test-utils")))]
        let expired = false;
        let (guard, local) = under_guard(guard, "install prepared branch", move || {
            if expired {
                return Err(cairn_core_base::jj::AdvanceInstallError::Expired);
            }
            cairn_core_base::jj::install_branch_advance_local(&jj, candidate)
        })
        .await?;
        let local = match local {
            Ok(local) => local,
            Err(cairn_core_base::jj::AdvanceInstallError::CoordinatesChanged) => {
                self.abandon_acceptance(&acceptance).await;
                super::regenerate::abandon(self.db, &request.project_id, &regenerations).await;
                return Ok(Attempt::Raced(format!(
                    "`{branch}` or `{}` moved during computation",
                    coordinate.base_branch
                )));
            }
            Err(cairn_core_base::jj::AdvanceInstallError::Expired) => {
                self.abandon_acceptance(&acceptance).await;
                super::regenerate::abandon(self.db, &request.project_id, &regenerations).await;

                drop(guard);
                return self
                    .timed_out(&relationship, &coordinate, TimeoutPhase::InstallExpiry)
                    .await;
            }
            Err(cairn_core_base::jj::AdvanceInstallError::Repository(error)) => {
                super::regenerate::abandon(self.db, &request.project_id, &regenerations).await;
                return Err(PreparationRefusal::Repository(error));
            }
        };
        if !regenerations.is_empty() {
            super::regenerate::set_installed_head(self.db, &regenerations, &local.head).await;
        }
        self.with_cost(|cost| {
            cost.phases.install_ms = Some(super::replay_cost::millis(install_started.elapsed()));
        });
        let export_started = std::time::Instant::now();
        let mut warnings = Vec::new();
        if !withdrawal_changes.is_empty() {
            warnings.push(format!(
                "Withdrawing the integration changed these previously ambiguous paths: {}. \
                 Review them and reapply any intended differences in a separate commit.",
                withdrawal_changes.join(", ")
            ));
        }
        let accepted = match local.accepted_operation.as_deref() {
            Some(operation) => self.accept_acceptance(&acceptance, operation).await,
            None => Err("the install reported no operation".to_string()),
        };
        if let Err(error) = accepted {
            warnings.push(format!(
                "the install is accepted but its journal row {acceptance} is still pending \
                 ({error}); no writer may publish onto the branch until it is settled"
            ));
        }
        let jj = self.jj.clone();
        #[cfg(any(test, feature = "test-utils"))]
        let inject_export_failure = testing::export_fails(&self.store);
        #[cfg(not(any(test, feature = "test-utils")))]
        let inject_export_failure = false;
        let (guard, installed) = under_guard(guard, "export prepared branch", move || {
            if inject_export_failure {
                return cairn_core_base::jj::InstalledBranchAdvance {
                    coordinate: local.coordinate,
                    head: local.head,
                    tree: local.tree,
                    export: Err("injected export failure".to_string()),
                    healing: local.healing,
                    dropped_commit_ids: local.dropped_commit_ids,
                    accepted_operation: local.accepted_operation,
                    recoveries: Vec::new(),
                };
            }
            cairn_core_base::jj::export_installed_branch_advance(&jj, local)
        })
        .await?;
        let mut installed = installed;
        let recoveries = std::mem::take(&mut installed.recoveries);
        if let Some(fenced) = self
            .persist_recoveries(&guard, "export of the installed advance", recoveries)
            .await
        {
            installed.export = Err(fenced);
        }
        let (guard, export) = self.settle_export(guard, &installed, &acceptance).await;
        self.with_cost(|cost| {
            cost.phases.export_ms = Some(super::replay_cost::millis(export_started.elapsed()));
        });
        if let Some(fenced) = self.take_fenced_here() {
            warnings.push(fenced);
        }
        keep(
            &mut warnings,
            "close the absorbed conflict session",
            close_open_sessions_for_branch(self.db, branch).await,
        );
        keep(
            &mut warnings,
            "release the timeout cooldown",
            release_reconcile_quarantine(self.db, &request.project_id, &self.store, branch).await,
        );
        keep(
            &mut warnings,
            "release the explicit replay timeout blockers",
            super::replay_cost::clear_blockers(self.db, &request.project_id, &self.store, branch)
                .await,
        );
        let jobs = match load_on_branch_jobs(self.db, &request.project_id, branch).await {
            Ok(jobs) => jobs,
            Err(error) => {
                keep(&mut warnings, "load the branch's jobs", Err(error));
                Vec::new()
            }
        };
        for job in &jobs {
            keep(
                &mut warnings,
                "record the durable base",
                advance_sibling_durable_base(self.db, job, &installed.coordinate.base).await,
            );
        }

        drop(guard);

        let (siblings, installed_relationship, advanced) = (&jobs, &relationship, &installed);
        let warned = &mut warnings;
        off_frame(move || self.after_install(siblings, installed_relationship, advanced, warned))
            .await;
        if let Some(hold) = self
            .dispatch_regenerations(&regenerations, &mut warnings)
            .await
        {
            if request.purpose == PreparationPurpose::OwnerMerge {
                return Err(PreparationRefusal::Busy(BusyReason::Regenerating(hold)));
            }
        }
        Ok(Attempt::Prepared(Box::new(PreparedBranch {
            project_id: request.project_id.clone(),
            store: self.store.clone(),
            branch: branch.to_string(),
            head_before: installed.coordinate.head.clone(),
            head_after: installed.head.clone(),
            tree: installed.tree.clone(),
            provenance: Provenance::Prepared { relationship },
            pinned_base: self.is_pinned(&installed.coordinate.base),
            base_commit: installed.coordinate.base.clone(),
            advanced: true,
            export,
            attempts: attempt,
            session: None,
            warnings,
            advance_pending: None,
            declined_carry: None,
        })))
    }

    async fn decline_unchanged_carry(
        &self,
        attempt: u32,
        relationship: &BaseRelationship,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        candidate: String,
        recovered_export: &PreparedExport,
    ) -> Result<Option<Attempt>, PreparationRefusal> {
        let request = self.request;
        let branch = request.branch.as_str();
        let compare_budget = within_deadline(request, PATCH_COMPARE_BUDGET);
        #[cfg(any(test, feature = "test-utils"))]
        let compare_budget = testing::patch_compare_budget(&self.store).unwrap_or(compare_budget);
        let (comparison, fork) = super::read_replayed_patch_bounded(
            self.jj.clone(),
            self.store.clone(),
            coordinate.head.clone(),
            candidate.clone(),
            coordinate.base.clone(),
            self.landing_config(&coordinate.base).await,
            compare_budget,
        )
        .await;
        let fork = match (&comparison, fork) {
            (super::ReplayComparison::Unchanged, Some(fork)) if fork != coordinate.base => fork,
            _ => {
                *self.compared.lock().unwrap() = Some((candidate, comparison));
                return Ok(None);
            }
        };
        let guard = self.lock("judge the handed-off head").await?;
        if let Some(raced) = self.moved_since(relationship, coordinate).await? {
            drop(guard);
            return Ok(Some(Attempt::Raced(raced)));
        }
        let (guard, tree) = self.tree_of(guard, &coordinate.head).await?;
        drop(guard);
        crate::orchestrator::conflict_wake::clean_ordered(
            self.orch,
            self.db,
            &request.project_id,
            branch,
            &coordinate.head,
            &coordinate.base,
            self.observation_ticket
                .load(std::sync::atomic::Ordering::SeqCst),
        )
        .await
        .map_err(PreparationRefusal::Repository)?;
        log::info!(
            "branch preparation[{branch}]: carry onto `{}` at {} declined (replay {candidate} \
             dropped), own patch unchanged; judging {} against {fork}",
            coordinate.base_branch,
            coordinate.base,
            coordinate.head
        );
        Ok(Some(Attempt::Prepared(Box::new(PreparedBranch {
            project_id: request.project_id.clone(),
            store: self.store.clone(),
            branch: branch.to_string(),
            head_before: coordinate.head.clone(),
            head_after: coordinate.head.clone(),
            tree,
            provenance: Provenance::Prepared {
                relationship: relationship.clone(),
            },
            base_commit: fork,
            pinned_base: true,
            advanced: false,
            export: recovered_export.clone(),
            attempts: attempt,
            session: None,
            warnings: Vec::new(),
            advance_pending: None,
            declined_carry: Some(DeclinedCarry {
                onto_base: coordinate.base.clone(),
            }),
        }))))
    }

    async fn record_regenerations(
        &self,
        candidate: &cairn_core_base::jj::BranchAdvanceCandidate,
        settlement: &Settlement,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
    ) -> Result<Vec<i64>, PreparationRefusal> {
        let stale = candidate.stale_regenerable();
        if stale.is_empty() {
            return Ok(Vec::new());
        }
        let Some(plan) = &settlement.regenerable else {
            return Err(PreparationRefusal::Repository(
                "the replay took regenerable paths no declaration covers".to_string(),
            ));
        };
        let Some(grouped) = plan
            .rules
            .group(stale.iter().map(|taken| taken.path.as_str()))
        else {
            return Err(PreparationRefusal::Repository(
                "the replay took a path outside the declared regenerable globs".to_string(),
            ));
        };
        let rules: Vec<_> = grouped
            .into_iter()
            .map(|(rule, paths)| {
                let taken: Vec<super::regenerate::StalePath> = stale
                    .iter()
                    .filter(|taken| paths.contains(&taken.path))
                    .map(|taken| super::regenerate::StalePath {
                        path: taken.path.clone(),
                        blob: taken.blob.clone(),
                    })
                    .collect();
                (rule, taken)
            })
            .collect();
        super::regenerate::record_install(
            self.db,
            &self.request.project_id,
            &self.store,
            &self.request.branch,
            &rules,
            &candidate.head(),
            &coordinate.base,
        )
        .await
        .map_err(PreparationRefusal::Repository)
    }

    async fn dispatch_regenerations(
        &self,
        ids: &[i64],
        warnings: &mut Vec<String>,
    ) -> Option<String> {
        if ids.is_empty() {
            return None;
        }
        super::regenerate::dispatch(
            self.orch,
            self.shared_db.clone(),
            &self.request.project_id,
            ids,
        );
        let mut first = None;
        for id in ids {
            if let Ok(Some(row)) = super::regenerate::load(self.db, *id).await {
                let now = if row.holds() {
                    row.hold_text()
                } else {
                    format!("its regeneration already settled ({})", row.state)
                };
                warnings.push(format!(
                    "{} carry the branch's bytes and are stale until regenerated: {now}",
                    row.globs()
                ));
                first.get_or_insert(now);
            }
        }
        first
    }

    async fn after_install(
        &self,
        jobs: &[super::SiblingJob],
        relationship: &BaseRelationship,
        installed: &cairn_core_base::jj::InstalledBranchAdvance,
        warnings: &mut Vec<String>,
    ) {
        let request = self.request;
        let branch = request.branch.as_str();
        if request.landing_issue.is_none() {
            match tokio::time::timeout(
                RESIDENCY_REFRESH_BUDGET,
                refresh_residencies_for_branch(
                    self.orch,
                    self.db,
                    &request.project_id,
                    branch,
                    &installed.head,
                ),
            )
            .await
            {
                Ok(refresh) => {
                    for (job, batch) in refresh.deferred {
                        warnings.push(format!(
                            "terminal checkout of `{branch}` for job `{job}` will refresh to the branch's then-current head when batch `{batch}` (running in this job's home) settles"
                        ));
                    }
                    if let Some(held) = super::terminal_checkout_hold(&refresh.held) {
                        warnings.push(held);
                    }
                    if refresh.failed != 0 {
                        warnings.push(format!(
                            "{} held checkout(s) of `{branch}` were not refreshed to {}",
                            refresh.failed, installed.head
                        ));
                    }
                }
                Err(_) => warnings.push(format!(
                    "refreshing held checkouts of `{branch}` exceeded {}s",
                    RESIDENCY_REFRESH_BUDGET.as_secs()
                )),
            }
        }

        let jj = self.jj.clone();
        let (store, before, after, base) = (
            self.store.clone(),
            installed.coordinate.head.clone(),
            installed.head.clone(),
            installed.coordinate.base.clone(),
        );
        let merge_mode = crate::orchestrator::catch_up::mode_for(
            self.db,
            &request.project_id,
            &self.store,
            branch,
        )
        .await
        .ok()
        .flatten()
        .is_some();
        let compare_budget = within_deadline(request, PATCH_COMPARE_BUDGET);
        #[cfg(any(test, feature = "test-utils"))]
        let compare_budget = testing::patch_compare_budget(&self.store).unwrap_or(compare_budget);
        let compared = self
            .compared
            .lock()
            .unwrap()
            .take()
            .filter(|(candidate, _)| *candidate == installed.head)
            .map(|(_, comparison)| comparison);
        let comparison = if let Some(compared) = compared {
            Some(compared)
        } else if merge_mode && request.carry.is_none() {
            None
        } else {
            Some(
                compare_replayed_patch_bounded(
                    jj,
                    store,
                    before,
                    after,
                    base,
                    self.landing_config(&installed.coordinate.base).await,
                    compare_budget,
                )
                .await,
            )
        };
        let advance = match &comparison {
            Some(comparison) => crate::execution::checks::BranchAdvance::BaseReplay {
                comparison: comparison.clone(),
            },
            None => crate::execution::checks::BranchAdvance::MergePreserved,
        };
        crate::execution::checks::cancel_stale_review_on_branch_advance_except(
            self.orch,
            &relationship.owner_job_id,
            advance,
            request.capturing_review_of.as_deref(),
        )
        .await;
        if let Some(comparison) = &comparison {
            if let Err(error) = super::replay_comparisons::record(
                self.db,
                &request.project_id,
                &self.store,
                branch,
                Some(&installed.coordinate.head),
                Some(&installed.head),
                comparison,
            )
            .await
            {
                warnings.push(format!("recording replay comparison failed: {error}"));
            }
        }
        {
            let (orch, job_id) = (self.orch.clone(), relationship.owner_job_id.clone());
            cairn_common::task::spawn(async move {
                match crate::execution::checks::handoff::file_carried_head_lanes(&orch, &job_id)
                    .await
                {
                    Ok(armed) => {
                        log::info!("carried-head lanes for job {job_id}: {}", armed.summary())
                    }
                    Err(error) => log::warn!("carried-head lanes for job {job_id}: {error}"),
                }
            });
        }

        let gained_paths = comparison
            .as_ref()
            .map_or(&[][..], super::ReplayComparison::gained_paths);
        if !gained_paths.is_empty() {
            self.notify_gained(jobs, relationship, installed, gained_paths)
                .await;
        }

        if merge_mode && installed.head != installed.coordinate.base {
            let mut report = cairn_core_base::jj::ReconcileReport::default();
            let jj = self.jj.with_operation_budget(PATCH_COMPARE_BUDGET);
            let (store, before, base) = (
                self.store.clone(),
                installed.coordinate.head.clone(),
                installed.coordinate.base.clone(),
            );
            let old_base = tokio::task::spawn_blocking(move || {
                let jj = jj.pin_immutable_read(&store, &[before.as_str(), base.as_str()])?;
                cairn_core_base::jj::merge_bases(&jj, &store, &before, &base)
            })
            .await
            .ok()
            .and_then(Result::ok)
            .and_then(|bases| bases.into_iter().next());
            if let Some(old_base) = old_base {
                report.merged_clean.insert(
                    branch.to_string(),
                    cairn_core_base::jj::MergedCatchUp {
                        merge: installed.head.clone(),
                        old_base,
                        new_base: installed.coordinate.base.clone(),
                        resolved: request.carry.is_some(),
                    },
                );
                crate::orchestrator::catch_up::announce_reconcile_outcome(
                    self.orch,
                    self.db,
                    &request.project_id,
                    &self.store,
                    branch,
                    &relationship.base_branch,
                    &report,
                )
                .await;
            }
        } else {
            self.notify_clean(jobs, relationship, installed, comparison.as_ref())
                .await;
        }
    }

    async fn direct_target(
        &self,
        guard: JjStoreGuard,
        relationship: BaseRelationship,
        attempt: u32,
    ) -> Result<Attempt, PreparationRefusal> {
        let branch = self.request.branch.as_str();
        let head = cairn_vcs::resolve_coordinate(&self.store, branch)
            .await
            .map_err(|error| PreparationRefusal::Unresolved {
                coordinate: branch.to_string(),
                reason: error.to_string(),
            })?;
        if let Some(expected) = &self.request.expected_head {
            if *expected != head {
                drop(guard);
                return Err(PreparationRefusal::Moved {
                    what: format!(
                        "`{branch}` is at {head}, not the {expected} this preparation is for"
                    ),
                });
            }
        }
        let (guard, tree) = self.tree_of(guard, &head).await?;
        drop(guard);
        Ok(Attempt::Prepared(Box::new(PreparedBranch {
            project_id: self.request.project_id.clone(),
            store: self.store.clone(),
            branch: branch.to_string(),
            head_before: head.clone(),
            head_after: head.clone(),
            tree,
            provenance: Provenance::Prepared { relationship },
            base_commit: head,
            pinned_base: false,
            advanced: false,
            export: PreparedExport::NotNeeded,
            attempts: attempt,
            session: None,
            warnings: Vec::new(),
            advance_pending: None,
            declined_carry: None,
        })))
    }

    async fn initialize_store(&self) -> Result<(), PreparationRefusal> {
        let guard = self.lock("initialize store").await?;
        self.refuse_published(&guard).await?;
        self.refuse_foreign(&guard)?;
        let (jj, store, repo) = (
            self.jj.clone(),
            self.store.clone(),
            PathBuf::from(&self.repo_path),
        );
        let default = load_project_default_branch(
            &self.shared_db,
            &self.orch.config_dir,
            &self.request.project_id,
        )
        .await
        .ok()
        .flatten();
        let owned = self.reserved();
        let (guard, ()) = self
            .orch
            .bracket_store_mutation(
                guard,
                owned.as_deref(),
                self.shared_db.clone(),
                &self.request.project_id,
                move || {
                    if cairn_core_base::jj::is_jj_dir(&store) {
                        if let Some(branch) = default.as_deref() {
                            cairn_core_base::jj::declare_origin_authority(&store, branch)?;
                        }
                        return Ok(());
                    }
                    cairn_core_base::jj::ensure_project_store_with_default(
                        &jj,
                        &store,
                        &repo,
                        default.as_deref(),
                    )
                },
            )
            .await
            .map_err(|error| PreparationRefusal::Unresolved {
                coordinate: self.repo_path.clone(),
                reason: format!("the project store could not be created: {error}"),
            })?;
        drop(guard);
        Ok(())
    }

    async fn bound_session(
        &self,
        guard: JjStoreGuard,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        any_base: bool,
    ) -> Result<(JjStoreGuard, Option<BoundSession>), PreparationRefusal> {
        let Some(session) = load_active_session(self.db, &self.request.branch)
            .await
            .map_err(PreparationRefusal::Repository)?
        else {
            return Ok((guard, None));
        };
        let store_path = self.store.to_string_lossy();
        let Some(ours) = session.ours.clone() else {
            return Ok((guard, None));
        };
        if session.project_id != self.request.project_id
            || session.store_path != store_path
            || session.target_branch != coordinate.base_branch
            || (!any_base && session.destination_commit != coordinate.base)
            || !session.version_is_current()
        {
            return Ok((guard, None));
        }
        let bound = BoundSession {
            intent_id: session.intent_id.clone(),
            diagnostic_version: session.diagnostic_version,
            fingerprint: session.fingerprint(),
            ours: ours.clone(),
        };
        if ours == coordinate.head {
            return Ok((guard, Some(bound)));
        }
        let (jj, store, head) = (self.jj.clone(), self.store.clone(), coordinate.head.clone());
        let (guard, descends) = under_guard(guard, "bind resolution commit", move || {
            cairn_core_base::jj::revset_descends_from(&jj, &store, &head, &ours)
        })
        .await?;
        Ok((guard, descends.then_some(bound)))
    }

    fn is_pinned(&self, base: &str) -> bool {
        self.pinned.lock().unwrap().as_deref() == Some(base)
    }

    async fn session_base_ahead(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
    ) -> Result<Option<ConflictSession>, PreparationRefusal> {
        let Some(session) = load_active_session(self.db, &self.request.branch)
            .await
            .map_err(PreparationRefusal::Repository)?
        else {
            return Ok(None);
        };
        if session.project_id != self.request.project_id
            || session.store_path != self.store.to_string_lossy()
            || session.target_branch != coordinate.base_branch
            || session.destination_commit == coordinate.base
        {
            return Ok(None);
        }
        let recorded = session.destination_commit.as_str();
        let on_base = cairn_vcs::history::contains(&self.store, recorded, &coordinate.base).await;
        let landed = cairn_vcs::history::contains(&self.store, recorded, &coordinate.head).await;
        match (on_base, landed) {
            (Ok(true), Ok(false)) => Ok(Some(session)),
            (Ok(_), Ok(_)) => Ok(None),
            (Err(error), _) | (_, Err(error)) => {
                log::warn!(
                    "branch preparation of `{}`: whether session base {recorded} is still ahead \
                     could not be read ({error}); preparing against the live base",
                    self.request.branch
                );
                Ok(None)
            }
        }
    }

    async fn regenerated_base(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
    ) -> Result<Option<String>, PreparationRefusal> {
        let request = self.request;
        if request.purpose != PreparationPurpose::OwnerCommit
            || request.explicit_replay
            || request.exact_destination.is_some()
            || request.recovery_base.is_some()
            || request.carry.is_some()
            || request.carry_base.is_some()
            || request.integration_withdrawal.is_some()
        {
            return Ok(None);
        }
        let sealing = match &request.sealed {
            Some(sealed) => super::regenerate::sealing(
                self.db,
                &request.project_id,
                &request.branch,
                sealed.job_id(),
                sealed.request_id(),
            )
            .await
            .map_err(PreparationRefusal::Repository)?,
            None => None,
        };
        let row = match sealing {
            Some(row) => row,
            None => {
                let resting =
                    super::regenerate::resting(self.db, &request.project_id, &request.branch)
                        .await
                        .map_err(PreparationRefusal::Repository)?;
                let Some(row) = resting else {
                    return Ok(None);
                };
                if load_active_session(self.db, &request.branch)
                    .await
                    .map_err(PreparationRefusal::Repository)?
                    .is_some()
                {
                    return Ok(None);
                }
                row
            }
        };
        let base = row.base_commit;
        if base == coordinate.base {
            return Ok(None);
        }
        let contains = |ancestor: String, descendant: String| async move {
            cairn_vcs::history::contains(&self.store, &ancestor, &descendant)
                .await
                .map_err(|error| {
                    PreparationRefusal::Repository(format!(
                        "whether {descendant} contains {ancestor} could not be read: {error}"
                    ))
                })
        };
        let usable = contains(base.clone(), coordinate.head.clone()).await?
            && contains(base.clone(), coordinate.base.clone()).await?
            && !contains(coordinate.base.clone(), coordinate.head.clone()).await?;
        Ok(usable.then_some(base))
    }

    async fn pin_regenerated_base(
        &self,
        guard: JjStoreGuard,
        relationship: &BaseRelationship,
        snapshot: cairn_core_base::jj::BranchAdvanceSnapshot,
    ) -> Result<
        (
            JjStoreGuard,
            cairn_core_base::jj::BranchAdvanceSnapshot,
            bool,
        ),
        PreparationRefusal,
    > {
        let coordinate = snapshot.coordinate().clone();
        let Some(base) = self.regenerated_base(&coordinate).await? else {
            return Ok((guard, snapshot, false));
        };
        drop(snapshot);
        log::info!(
            "branch preparation of `{}`: kept on its regenerated base {base}, not `{}` at {}",
            self.request.branch,
            coordinate.base_branch,
            coordinate.base
        );
        *self.pinned.lock().unwrap() = Some(base);
        let (guard, captured) = self
            .capture_once(guard, &self.request.branch, &relationship.base_branch)
            .await?;
        let snapshot = captured.map_err(|error| capture_refusal(error, &self.store))?;
        Ok((guard, snapshot, true))
    }

    async fn pin_session_base(
        &self,
        guard: JjStoreGuard,
        relationship: &BaseRelationship,
        snapshot: cairn_core_base::jj::BranchAdvanceSnapshot,
    ) -> Result<(JjStoreGuard, cairn_core_base::jj::BranchAdvanceSnapshot), PreparationRefusal>
    {
        let request = self.request;
        if request.exact_destination.is_some()
            || request.recovery_base.is_some()
            || !request.purpose.actionable()
        {
            return Ok((guard, snapshot));
        }
        let coordinate = snapshot.coordinate().clone();
        let Some(session) = self.session_base_ahead(&coordinate).await? else {
            return Ok((guard, snapshot));
        };
        let recorded = session.destination_commit.clone();
        if request.purpose == PreparationPurpose::OwnerMerge {
            drop(snapshot);
            drop(guard);
            return Err(PreparationRefusal::Conflict(session_conflict(
                &request.branch,
                coordinate.head,
                coordinate.base_branch,
                recorded,
                session,
            )));
        }
        drop(snapshot);
        log::info!(
            "branch preparation of `{}`: judged against its open session's base {recorded}, \
             not `{}` at {}",
            request.branch,
            coordinate.base_branch,
            coordinate.base
        );
        *self.pinned.lock().unwrap() = Some(recorded);
        let (guard, captured) = self
            .capture_once(guard, &request.branch, &relationship.base_branch)
            .await?;
        let snapshot = captured.map_err(|error| capture_refusal(error, &self.store))?;
        Ok((guard, snapshot))
    }

    async fn session_at(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
    ) -> Result<Option<Box<BaseConflict>>, PreparationRefusal> {
        let Some(session) = load_active_session(self.db, &self.request.branch)
            .await
            .map_err(PreparationRefusal::Repository)?
        else {
            return Ok(None);
        };
        if session.project_id != self.request.project_id
            || session.store_path != self.store.to_string_lossy()
            || session.target_branch != coordinate.base_branch
            || session.destination_commit != coordinate.base
            || session.ours.as_deref() != Some(coordinate.head.as_str())
            || !session.version_is_current()
            || session.is_heal_refused()
        {
            return Ok(None);
        }
        Ok(Some(session_conflict(
            &self.request.branch,
            coordinate.head.clone(),
            coordinate.base_branch.clone(),
            coordinate.base.clone(),
            session,
        )))
    }

    async fn with_advance_pending(
        &self,
        merge_mode: bool,
        relationship: &BaseRelationship,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        attempt: u32,
        export: PreparedExport,
        outcome: Result<Attempt, PreparationRefusal>,
    ) -> Result<Attempt, PreparationRefusal> {
        let refusal = match outcome {
            Ok(attempt) => return Ok(attempt),
            Err(refusal) => refusal,
        };
        let request = self.request;
        let timeout_class = matches!(
            refusal,
            PreparationRefusal::TimedOut { .. } | PreparationRefusal::Cooldown { .. }
        );
        let merge_conflict = merge_mode
            && matches!(
                &refusal,
                PreparationRefusal::Conflict(conflict)
                    if matches!(conflict.record, ConflictRecord::Session { .. })
            );
        let batch_hold = request.beside_run_batches
            && matches!(refusal, PreparationRefusal::Busy(BusyReason::RunBatch(_)));
        let unconditional = timeout_class || batch_hold;
        if request.purpose != PreparationPurpose::OwnerCommit
            || request.explicit_replay
            || request.recovery_base.is_some()
            || !(unconditional || merge_conflict)
        {
            return Err(refusal);
        }
        let branch = request.branch.as_str();
        let guard = self.lock("publish with the base advance pending").await?;
        if let Some(raced) = self.moved_since(relationship, coordinate).await? {
            return Ok(Attempt::Raced(raced));
        }
        self.refuse_fenced(&guard, &[branch]).await?;
        let (guard, bound) = self.bound_session(guard, coordinate, merge_mode).await?;
        if bound.is_none() && !unconditional {
            return Err(refusal);
        }
        let (guard, tree) = self.tree_of(guard, &coordinate.head).await?;
        drop(guard);
        let pending = match &bound {
            Some(bound) if !unconditional => format!(
                "`{branch}` catches up by merge: this commit lands on its head under conflict \
                 session {}, and the merge onto `{}` at {} is still pending ({refusal})",
                bound.intent_id, coordinate.base_branch, coordinate.base
            ),
            _ => format!(
                "the {} of `{branch}` onto `{}` at {} is deferred ({}); this commit lands on the \
                 branch's own head{}. The rebase page's `replay` action (`cairn:~/rebase`) runs \
                 it now under its own budget",
                if merge_mode {
                    "catch-up merge"
                } else {
                    "base advance"
                },
                coordinate.base_branch,
                coordinate.base,
                deferral_reason(&refusal),
                match &bound {
                    Some(bound) => format!(" under conflict session {}", bound.intent_id),
                    None => String::new(),
                },
            ),
        };
        log::info!(
            "branch preparation[{branch}] owner commit published, advance pending: {pending}"
        );
        self.with_cost(|cost| {
            cost.deferred = Some(refusal_outcome(&refusal, cost.compute_exhausted));
        });
        Ok(Attempt::Prepared(Box::new(PreparedBranch {
            project_id: request.project_id.clone(),
            store: self.store.clone(),
            branch: branch.to_string(),
            head_before: coordinate.head.clone(),
            head_after: coordinate.head.clone(),
            tree,
            provenance: Provenance::Prepared {
                relationship: relationship.clone(),
            },
            base_commit: coordinate.base.clone(),
            pinned_base: self.is_pinned(&coordinate.base),
            advanced: false,
            export,
            attempts: attempt,
            session: bound,
            warnings: Vec::new(),
            advance_pending: Some(pending),
            declined_carry: None,
        })))
    }

    async fn tree_of(
        &self,
        guard: JjStoreGuard,
        commit: &str,
    ) -> Result<(JjStoreGuard, String), PreparationRefusal> {
        let git_dir = cairn_core_base::jj::store_git_dir(&self.store).ok_or_else(|| {
            PreparationRefusal::Repository(format!(
                "no backing Git directory for {}",
                self.store.display()
            ))
        })?;
        let spec = format!("{commit}^{{tree}}");
        let (guard, output) = under_guard(guard, "read prepared tree", move || {
            crate::env::git()
                .arg("--git-dir")
                .arg(&git_dir)
                .args(["rev-parse", "--verify", &spec])
                .output()
        })
        .await?;
        let output = output.map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
        if !output.status.success() {
            return Err(PreparationRefusal::Repository(format!(
                "read the tree of {commit}: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }
        Ok((
            guard,
            String::from_utf8_lossy(&output.stdout).trim().to_string(),
        ))
    }

    async fn lock(&self, phase: &str) -> Result<JjStoreGuard, PreparationRefusal> {
        let purpose = if self.request.explicit_replay {
            format!("explicit replay, budget={}s", self.compute_budget.as_secs())
        } else {
            self.request.purpose.label().to_string()
        };
        let operation = format!(
            "branch preparation ({phase}) of `{}` for {purpose}",
            self.request.branch
        );
        self.orch
            .acquire_jj_store_lock_with_timeout(
                &self.store,
                StoreLockClass::Foreground,
                operation,
                Some(within_deadline(self.request, self.request.lock_wait)),
            )
            .await
            .map_err(|crate::orchestrator::StoreLockTimedOut| {
                PreparationRefusal::Busy(BusyReason::StoreLock {
                    holder: self
                        .orch
                        .store_lock_status(&self.store)
                        .map(|status| status.describe_holder()),
                })
            })
    }

    async fn refuse_retired_check_target(
        &self,
        guard: &JjStoreGuard,
    ) -> Result<(), PreparationRefusal> {
        use crate::runs::branch::{publication_authority_in, PublicationAuthority};

        if self.request.purpose != PreparationPurpose::Check {
            return Ok(());
        }
        // WHY: Resolution revokes publication under this writer lock, including while
        // preparation is computing outside the lock.
        debug_assert!(guard.covers(&self.store));
        let branch = &self.request.branch;
        let owner = match &self.request.owner_job_id {
            Some(owner) => owner.clone(),
            None => live_branch_owner(self.db, &self.request.project_id, branch)
                .await
                .map_err(PreparationRefusal::Repository)?
                .ok_or_else(|| PreparationRefusal::Unmanaged {
                    branch: branch.clone(),
                })?,
        };
        match publication_authority_in(self.db, &owner, None, Some(branch)).await {
            PublicationAuthority::Authorized => Ok(()),
            PublicationAuthority::Retired(target) => {
                Err(PreparationRefusal::RetiredCheckTarget(Box::new(target)))
            }
            PublicationAuthority::Unsettled(_) => Err(PreparationRefusal::UnsettledCheckTarget {
                branch: branch.clone(),
            }),
            PublicationAuthority::Unknown(error) => Err(PreparationRefusal::Repository(error)),
        }
    }

    async fn relationship(&self) -> Result<BaseRelationship, PreparationRefusal> {
        load_relationship(
            self.db,
            &self.orch.config_dir,
            &self.request.project_id,
            &self.request.branch,
            self.request.owner_job_id.as_deref(),
            self.request.target_override.as_deref(),
        )
        .await
    }

    async fn refuse_held_branch(
        &self,
        relationship: &BaseRelationship,
    ) -> Result<(), PreparationRefusal> {
        *self.held_by_batch.lock().unwrap() = None;
        if !self.request.purpose.actionable() {
            return Ok(());
        }
        let request = self.request;
        let exempt = request
            .sealed
            .as_ref()
            .filter(|sealed| sealed.is_for(&request.project_id, &self.store, &request.branch))
            .map(|sealed| (sealed.job_id(), sealed.request_id()));
        if request.landing_issue.is_some()
            && (request.purpose != PreparationPurpose::OwnerMerge
                || !request
                    .reservation
                    .as_ref()
                    .is_some_and(|reservation| reservation.covers(&self.store, &request.branch)))
        {
            return Err(PreparationRefusal::Repository(
                "landing preparation requires the owner's merge and branch reservation".to_string(),
            ));
        }
        match super::inflight_run_batch_for_landing(
            self.db,
            &request.project_id,
            &request.branch,
            Some(&relationship.owner_job_id),
            exempt,
            request.landing_issue.as_deref(),
        )
        .await
        {
            Ok(None) => {}
            Ok(Some(batch))
                if request.beside_run_batches
                    && request.purpose == PreparationPurpose::OwnerCommit =>
            {
                *self.held_by_batch.lock().unwrap() = Some(batch.hold_clause());
            }
            Ok(Some(batch)) => {
                return Err(PreparationRefusal::Busy(BusyReason::RunBatch(
                    batch.hold_clause(),
                )))
            }
            Err(error) => return Err(PreparationRefusal::Repository(error)),
        }
        match super::regenerate::holding_except(
            self.db,
            &request.project_id,
            &request.branch,
            exempt,
        )
        .await
        {
            Ok(None) => Ok(()),
            Ok(Some(row)) => Err(PreparationRefusal::Busy(BusyReason::Regenerating(
                row.hold_text(),
            ))),
            Err(error) => Err(PreparationRefusal::Repository(error)),
        }
    }

    fn held_by_batch(&self) -> Option<String> {
        self.held_by_batch.lock().unwrap().clone()
    }

    async fn refuse_parent_conflict(
        &self,
        relationship: &BaseRelationship,
    ) -> Result<(), PreparationRefusal> {
        match held_by_parent_conflict(
            self.db,
            &self.store,
            &self.request.branch,
            &relationship.base_branch,
        )
        .await
        {
            Ok(None) => Ok(()),
            Ok(Some(hold)) => Err(PreparationRefusal::HeldByParentConflict(Box::new(hold))),
            Err(error) => Err(PreparationRefusal::Repository(error)),
        }
    }

    async fn settle_acceptance_debt(
        &self,
        head: &str,
    ) -> Result<Option<AcceptanceDebt>, PreparationRefusal> {
        settle_acceptances_at(
            self.db,
            &self.request.project_id,
            &self.store,
            &self.request.branch,
            head,
        )
        .await
        .map_err(PreparationRefusal::Repository)
    }

    async fn inherited_drops(
        &self,
        guard: JjStoreGuard,
        snapshot: cairn_core_base::jj::BranchAdvanceSnapshot,
    ) -> Result<Inherited, PreparationRefusal> {
        let anchors = accepted_anchors(
            self.db,
            &self.request.project_id,
            &self.store,
            &self.request.branch,
        )
        .await
        .map_err(PreparationRefusal::Repository)?;
        if anchors.is_empty() {
            return Ok(Inherited::Claims(guard, Box::new(snapshot), Vec::new()));
        }
        let heads: Vec<String> = anchors.iter().map(|(_, head)| head.clone()).collect();
        let budget = self.compute_allowance(DEPENDENT_LOOKUP_BUDGET);
        let (guard, (snapshot, reachable)) = under_guard(guard, "inherit drop claims", move || {
            let reachable = snapshot.reachable_from_head(&heads, budget);
            (snapshot, reachable)
        })
        .await?;
        let reachable = match reachable {
            Ok(reachable) => reachable,
            Err(cairn_core_base::jj::AdvanceComputeError::TimedOut) => {
                return Ok(Inherited::TimedOut)
            }
            Err(other) => {
                return Err(PreparationRefusal::Repository(format!(
                    "read which accepted installs this head carries: {other:?}"
                )))
            }
        };
        let Some((anchor, _)) = anchors
            .into_iter()
            .find(|(_, head_after)| reachable.contains(head_after))
        else {
            return Ok(Inherited::Claims(guard, Box::new(snapshot), Vec::new()));
        };
        let checkpoint = acceptance_checkpoint(self.db, &anchor)
            .await
            .map_err(PreparationRefusal::Repository)?;
        let (guard, snapshot, reset) = match checkpoint {
            None => (guard, snapshot, false),
            Some(published) => {
                let budget = self.compute_allowance(DEPENDENT_LOOKUP_BUDGET);
                let probe = vec![published.clone()];
                let (guard, (snapshot, reachable)) =
                    under_guard(guard, "read the publication checkpoint", move || {
                        let reachable = snapshot.reachable_from_head(&probe, budget);
                        (snapshot, reachable)
                    })
                    .await?;
                match reachable {
                    Ok(reachable) => (guard, snapshot, reachable.contains(&published)),
                    Err(cairn_core_base::jj::AdvanceComputeError::TimedOut) => {
                        return Ok(Inherited::TimedOut)
                    }
                    Err(other) => {
                        return Err(PreparationRefusal::Repository(format!(
                            "read the publication checkpoint: {other:?}"
                        )))
                    }
                }
            }
        };
        if reset {
            return Ok(Inherited::Claims(guard, Box::new(snapshot), Vec::new()));
        }
        let claims = acceptance_claims(self.db, &anchor)
            .await
            .map_err(PreparationRefusal::Repository)?;
        if claims.len() > INHERITED_DROP_CAP {
            return Err(PreparationRefusal::Repository(format!(
                "`{}` has accumulated more than {INHERITED_DROP_CAP} removed-from-branch claims \
                 since its last confirmed publication; publish it (a confirmed publication \
                 resets the claims), then prepare it again",
                self.request.branch
            )));
        }
        Ok(Inherited::Claims(guard, Box::new(snapshot), claims))
    }

    async fn record_pending_acceptance(
        &self,
        candidate: &cairn_core_base::jj::BranchAdvanceCandidate,
        inherited: &[String],
    ) -> Result<String, PreparationRefusal> {
        let id = format!("acceptance-{}", uuid::Uuid::new_v4());
        let coordinate = candidate.coordinate();
        let claimed = candidate.dropped_commit_ids().len() + inherited.len();
        if claimed > INHERITED_DROP_CAP {
            return Err(PreparationRefusal::Repository(format!(
                "replaying `{}` would leave {claimed} removed-from-branch claims on it, more than \
                 {INHERITED_DROP_CAP}; publish it (a confirmed publication resets the claims), \
                 then prepare it again",
                self.request.branch
            )));
        }
        let dropped = serde_json::to_string(candidate.dropped_commit_ids())
            .map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
        let inherited = serde_json::to_string(inherited)
            .map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
        if (dropped.len() + inherited.len()) as i64 > ACCEPTED_CLAIM_BYTES {
            return Err(PreparationRefusal::Repository(format!(
                "replaying `{}` would record more than {ACCEPTED_CLAIM_BYTES} bytes of \
                 removed-from-branch claims; publish it, then prepare it again",
                self.request.branch
            )));
        }
        let store_key = journal_store_key(&self.store).map_err(PreparationRefusal::Repository)?;
        self.db
            .execute(
                "INSERT INTO branch_advance_acceptances
                   (id, project_id, store_path, branch, head_before, head_after, base_branch,
                    base_commit, captured_operation, dropped_commits_json, inherited_drops_json,
                    status, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 'pending', ?12)",
                params![
                    id.as_str(),
                    self.request.project_id.as_str(),
                    store_key.as_str(),
                    self.request.branch.as_str(),
                    coordinate.head.as_str(),
                    candidate.head(),
                    coordinate.base_branch.as_str(),
                    coordinate.base.as_str(),
                    coordinate.operation.as_str(),
                    dropped,
                    inherited,
                    chrono::Utc::now().timestamp()
                ],
            )
            .await
            .map_err(|error| {
                PreparationRefusal::Repository(format!(
                    "record the pending acceptance; nothing was installed: {error}"
                ))
            })?;
        Ok(id)
    }

    async fn accept_acceptance(&self, id: &str, operation: &str) -> Result<(), String> {
        #[cfg(any(test, feature = "test-utils"))]
        if testing::acceptance_write_fails(&self.store) {
            return Err("injected acceptance write failure".to_string());
        }
        set_acceptance_status(self.db, id, "accepted", Some(operation)).await
    }

    async fn abandon_acceptance(&self, id: &str) {
        if let Err(error) = set_acceptance_status(self.db, id, "abandoned", None).await {
            log::warn!("abandon acceptance {id}: {error}");
        }
    }

    async fn dependents(&self) -> Result<Vec<String>, PreparationRefusal> {
        let deadline =
            std::time::Instant::now() + within_deadline(self.request, DEPENDENT_LOOKUP_BUDGET);
        dependent_branches(
            self.db,
            &self.request.project_id,
            &self.request.branch,
            deadline,
        )
        .await
        .map_err(PreparationRefusal::Repository)
    }

    async fn capture(
        &self,
        guard: JjStoreGuard,
        relationship: &BaseRelationship,
    ) -> Result<(JjStoreGuard, cairn_core_base::jj::BranchAdvanceSnapshot), PreparationRefusal>
    {
        let branch = self.request.branch.clone();
        let base = relationship.base_branch.clone();
        let (mut guard, captured) = self.capture_once(guard, &branch, &base).await?;
        let mut error = match captured {
            Ok(snapshot) => return Ok((guard, snapshot)),
            Err(error) => error,
        };
        if let cairn_core_base::jj::AdvanceCaptureError::UnsettledOperations { heads } = &error {
            let heads = *heads;
            self.refuse_any_fence(&guard).await?;
            self.refuse_foreign(&guard)?;
            self.require_reserved()?;
            let (jj, store) = (self.jj.clone(), self.store.clone());
            let owned = self.reserved();
            let (returned, settled) = self
                .orch
                .bracket_store_mutation(
                    guard,
                    owned.as_deref(),
                    self.shared_db.clone(),
                    &self.request.project_id,
                    move || cairn_core_base::jj::settle_operation_heads(&jj, &store),
                )
                .await
                .map_err(|reason| PreparationRefusal::Unresolved {
                    coordinate: self.store.display().to_string(),
                    reason: format!(
                        "its {heads} concurrent operations could not be settled: {reason}"
                    ),
                })?;
            guard = returned;
            log::warn!(
                "branch preparation of `{branch}` settled {} operation heads into {}",
                settled.before.len(),
                settled.after
            );
            let (returned, captured) = self.capture_once(guard, &branch, &base).await?;
            guard = returned;
            error = match captured {
                Ok(snapshot) => return Ok((guard, snapshot)),
                Err(error) => error,
            };
        }
        let name = match error {
            cairn_core_base::jj::AdvanceCaptureError::UnresolvedCoordinate { name } => name,
            other => return Err(capture_refusal(other, &self.store)),
        };
        match cairn_vcs::resolve_coordinate(&self.store, &name).await {
            Err(cairn_vcs::CoordinateResolutionError::Conflicted { .. }) => {}
            Err(cairn_vcs::CoordinateResolutionError::Absent { .. }) => {
                return Err(PreparationRefusal::Absent { coordinate: name });
            }
            Err(other) => {
                return Err(PreparationRefusal::Unresolved {
                    coordinate: name,
                    reason: other.to_string(),
                });
            }
            Ok(commit) => {
                return Err(PreparationRefusal::Unresolved {
                    coordinate: name,
                    reason: format!("capture refused it, though it now resolves to {commit}"),
                });
            }
        }
        if !self.request.purpose.actionable() {
            return Err(PreparationRefusal::Unresolved {
                coordinate: name,
                reason: format!(
                    "its name has competing targets; a {} never repairs it, the owner's next \
                     commit or merge does",
                    self.request.purpose.label()
                ),
            });
        }
        if let Some(debt) =
            outstanding_acceptances(self.db, &self.request.project_id, &self.store, &name)
                .await
                .map_err(PreparationRefusal::Repository)?
                .into_iter()
                .next()
        {
            return Err(PreparationRefusal::Busy(BusyReason::AcceptanceDebt {
                acceptance_id: debt.id,
                status: debt.status,
            }));
        }
        if name == branch {
            self.require_reserved()?;
        } else {
            self.refuse_foreign(&guard)?;
        }
        self.refuse_fenced(&guard, &[name.as_str()]).await?;
        let authority = if name == relationship.project_default {
            cairn_core_base::jj::BranchAuthority::Origin
        } else {
            cairn_core_base::jj::BranchAuthority::Store
        };
        let (jj, store, target) = (self.jj.clone(), self.store.clone(), name.clone());
        let (guard, repair) = under_guard(guard, "conflicted branch name repair", move || {
            cairn_core_base::jj::repair_conflicted_branch_name(&jj, &store, &target, authority)
                .map_err(|error| error.to_string())
        })
        .await?;
        crate::projects::crud::announce_recorded_settings(
            self.orch,
            &self.shared_db,
            &self.request.project_id,
            &guard,
        )
        .await;
        repair.map_err(|reason| PreparationRefusal::Unresolved {
            coordinate: name.clone(),
            reason: format!("its competing targets could not be repaired: {reason}"),
        })?;
        let (guard, captured) = self.capture_once(guard, &branch, &base).await?;
        match captured {
            Ok(snapshot) => Ok((guard, snapshot)),
            Err(error) => Err(capture_refusal(error, &self.store)),
        }
    }

    async fn capture_once(
        &self,
        guard: JjStoreGuard,
        branch: &str,
        base: &str,
    ) -> Result<
        (
            JjStoreGuard,
            Result<
                cairn_core_base::jj::BranchAdvanceSnapshot,
                cairn_core_base::jj::AdvanceCaptureError,
            >,
        ),
        PreparationRefusal,
    > {
        let destination = self.pinned.lock().unwrap().clone();
        if destination.is_some() && self.request.purpose != PreparationPurpose::OwnerCommit {
            return Err(PreparationRefusal::Repository(
                "an exact destination is only for an owner's commit".to_string(),
            ));
        }
        let (store, branch, base) = (self.store.clone(), branch.to_string(), base.to_string());
        under_guard(
            guard,
            "capture branch and base",
            move || match destination {
                Some(destination) => {
                    cairn_core_base::jj::capture_branch_onto(&store, &branch, &base, &destination)
                }
                None => cairn_core_base::jj::capture_branch_advance(&store, &branch, &base),
            },
        )
        .await
    }

    async fn recover_pending_export(
        &self,
        guard: JjStoreGuard,
        head: &str,
        debt_free: bool,
    ) -> Result<(JjStoreGuard, PreparedExport), PreparationRefusal> {
        let (guard, journal) = self.recover_journal_exports(guard, head, debt_free).await?;
        let (guard, legacy) = self.recover_legacy_export(guard, head).await?;
        let outcome = match (journal, legacy) {
            (failed @ PreparedExport::Failed { .. }, _)
            | (_, failed @ PreparedExport::Failed { .. }) => failed,
            (PreparedExport::Exported, _) | (_, PreparedExport::Exported) => {
                PreparedExport::Exported
            }
            _ => PreparedExport::NotNeeded,
        };
        Ok((guard, outcome))
    }

    async fn recover_legacy_export(
        &self,
        guard: JjStoreGuard,
        head: &str,
    ) -> Result<(JjStoreGuard, PreparedExport), PreparationRefusal> {
        let pending = match pending_exports(
            self.db,
            &self.request.project_id,
            &self.store,
            &self.request.branch,
        )
        .await
        {
            Ok(pending) => pending,
            Err(error) => {
                log::warn!(
                    "branch preparation: pending exports of `{}` unreadable: {error}",
                    self.request.branch
                );
                return Ok((
                    guard,
                    PreparedExport::Failed {
                        error: format!("whether an earlier export is pending is unknown: {error}"),
                        recorded: None,
                    },
                ));
            }
        };
        if pending.is_empty() {
            return Ok((guard, PreparedExport::NotNeeded));
        }
        self.require_reserved()?;
        let mut guard = guard;
        let mut outcome = PreparedExport::NotNeeded;
        for (intent_id, observed) in pending {
            if observed != head {
                let _ = set_item_outcome(
                    self.db,
                    &intent_id,
                    &self.request.branch,
                    OUTCOME_EXPORT_SUPERSEDED,
                )
                .await;
                continue;
            }
            let (returned, exported) = self.export(guard, head).await;
            guard = returned;
            outcome = match exported {
                Ok(()) => {
                    let _ = set_item_outcome(
                        self.db,
                        &intent_id,
                        &self.request.branch,
                        OUTCOME_EXPORTED,
                    )
                    .await;
                    PreparedExport::Exported
                }
                Err(error) => PreparedExport::Failed {
                    error,
                    recorded: Some(intent_id),
                },
            };
        }
        Ok((guard, outcome))
    }

    async fn export(&self, guard: JjStoreGuard, head: &str) -> (JjStoreGuard, Result<(), String>) {
        if let Some(fenced) = self.fenced_here.lock().unwrap().clone() {
            return (guard, Err(fenced));
        }
        #[cfg(any(test, feature = "test-utils"))]
        if testing::export_fails(&self.store) {
            return (guard, Err("injected export failure".to_string()));
        }
        let jj = self.jj.with_operation_budget(EXPORT_RECOVERY_BUDGET);
        let ledger = jj.clone();
        let (store, branch, head) = (
            self.store.clone(),
            self.request.branch.clone(),
            head.to_string(),
        );
        let outcome = under_guard(guard, "recover prepared branch export", move || {
            cairn_core_base::jj::export_accepted_branch(&jj, &store, &branch, &head)
        })
        .await;
        let (guard, result) = match outcome {
            Ok((guard, result)) => (guard, result),
            Err(error) => {
                let guard = self
                    .lock("export recovery")
                    .await
                    .expect("re-acquire the writer lock after a failed export worker");
                (guard, Err(error.to_string()))
            }
        };
        match self
            .persist_recoveries(&guard, "export recovery", ledger.take_recoveries())
            .await
        {
            Some(fenced) => (guard, Err(fenced)),
            None => (guard, result),
        }
    }

    async fn settle_export(
        &self,
        guard: JjStoreGuard,
        installed: &cairn_core_base::jj::InstalledBranchAdvance,
        acceptance: &str,
    ) -> (JjStoreGuard, PreparedExport) {
        let branch = &self.request.branch;
        let (guard, outcome) = match &installed.export {
            Ok(()) => (guard, Ok(())),
            Err(fenced) if self.fenced_here.lock().unwrap().is_some() => {
                (guard, Err(fenced.clone()))
            }
            Err(first) => {
                let (guard, retried) = self.export(guard, &installed.head).await;
                (
                    guard,
                    retried.map_err(|error| format!("{first}; retry: {error}")),
                )
            }
        };
        match outcome {
            Ok(()) => {
                if let Err(error) = set_export_state(self.db, acceptance, "exported").await {
                    log::warn!("record the export of acceptance {acceptance}: {error}");
                }
                (guard, PreparedExport::Exported)
            }
            Err(error) => {
                log::error!(
                    "branch preparation installed `{branch}` at {} but could not export it: \
                     {error}",
                    installed.head
                );
                if let Err(error) = mark_publication_unconfirmed(
                    self.orch,
                    self.db,
                    &self.request.project_id,
                    branch,
                )
                .await
                {
                    log::error!("downgrade the cached verdict of `{branch}`: {error}");
                }
                (
                    guard,
                    PreparedExport::Failed {
                        error,
                        recorded: Some(acceptance.to_string()),
                    },
                )
            }
        }
    }

    async fn recover_journal_exports(
        &self,
        guard: JjStoreGuard,
        head: &str,
        debt_free: bool,
    ) -> Result<(JjStoreGuard, PreparedExport), PreparationRefusal> {
        let owed = match accepted_unexported(
            self.db,
            &self.request.project_id,
            &self.store,
            &self.request.branch,
        )
        .await
        {
            Ok(owed) => owed,
            Err(error) => {
                return Ok((
                    guard,
                    PreparedExport::Failed {
                        error: format!("whether an accepted export is owed is unknown: {error}"),
                        recorded: None,
                    },
                ))
            }
        };
        if !debt_free {
            if let Some((id, _)) = owed.into_iter().next() {
                return Ok((
                    guard,
                    PreparedExport::Failed {
                        error: "an accepted export is owed but waits for the branch's acceptance \
                                to settle"
                            .to_string(),
                        recorded: Some(id),
                    },
                ));
            }
            return Ok((guard, PreparedExport::NotNeeded));
        }
        let mut guard = guard;
        let mut outcome = PreparedExport::NotNeeded;
        for (id, head_after) in owed {
            if head_after != head {
                if let Err(error) = set_export_state(self.db, &id, "superseded").await {
                    log::warn!("mark the export of acceptance {id} superseded: {error}");
                }
                continue;
            }
            if self.reserved().is_none() && !self.request.purpose.actionable() {
                outcome = PreparedExport::Failed {
                    error: "an accepted export is owed; a check or run does not hold the \
                            branch's reservation to perform it"
                        .to_string(),
                    recorded: Some(id),
                };
                continue;
            }
            self.require_reserved()?;
            let (returned, exported) = self.export(guard, head).await;
            guard = returned;
            outcome = match exported {
                Ok(()) => {
                    if let Err(error) = set_export_state(self.db, &id, "exported").await {
                        log::warn!("record the export of acceptance {id}: {error}");
                    }
                    PreparedExport::Exported
                }
                Err(error) => PreparedExport::Failed {
                    error,
                    recorded: Some(id),
                },
            };
        }
        Ok((guard, outcome))
    }

    async fn merge_quarantine_payload(&self) -> Result<String, PreparationRefusal> {
        let (project, store, branch) = (
            self.request.project_id.clone(),
            self.store.to_string_lossy().into_owned(),
            self.request.branch.clone(),
        );
        self.db.read(move |conn| Box::pin(async move {
            let mut rows = conn.query("SELECT last_diagnostic FROM jj_reconcile_quarantines WHERE project_id=?1 AND store_path=?2 AND bookmark=?3", params![project, store, branch]).await?;
            Ok(match rows.next().await? { Some(row) => row.text(0)?, None => String::new() })
        })).await.map_err(|error| PreparationRefusal::Repository(error.to_string()))
    }

    async fn record_merge_quarantine(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        kind: &str,
        diagnostic: &str,
    ) -> Result<(), PreparationRefusal> {
        let now = chrono::Utc::now().timestamp();
        self.db.execute(
            "INSERT INTO jj_reconcile_quarantines (project_id,store_path,bookmark,failure_kind,fingerprint,last_diagnostic,strike_count,created_at,updated_at)
             VALUES (?1,?2,?3,?4,?5,?6,1,?7,?7)
             ON CONFLICT(project_id,store_path,bookmark) DO UPDATE SET failure_kind=excluded.failure_kind,fingerprint=excluded.fingerprint,last_diagnostic=excluded.last_diagnostic,updated_at=excluded.updated_at",
            params![self.request.project_id.as_str(), self.store.to_string_lossy().as_ref(), self.request.branch.as_str(), kind,
                format!("{}:{}", coordinate.head, coordinate.base), diagnostic, now],
        ).await.map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
        Ok(())
    }

    async fn timed_out(
        &self,
        relationship: &BaseRelationship,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        phase: TimeoutPhase,
    ) -> Result<Attempt, PreparationRefusal> {
        let guard = self.lock("record timeout").await?;
        if let Some(raced) = self.moved_since(relationship, coordinate).await? {
            return Ok(Attempt::Raced(raced));
        }
        let budget = if phase == TimeoutPhase::Compute {
            self.detached_budget
        } else {
            self.compute_budget
        };
        let error = format!(
            "{}: detached preparation exceeded its {}s budget in {}",
            cairn_core_base::jj::RECONCILE_TIMEOUT,
            budget.as_secs(),
            phase.label()
        );
        self.with_cost(|cost| {
            let reached = cost
                .probe
                .as_ref()
                .and_then(|probe| probe.observation().phase)
                .filter(|_| phase == TimeoutPhase::Compute);
            cost.failure_phase = Some(match reached {
                Some(reached) => format!("{} ({})", phase.label(), reached.label()),
                None => phase.label().to_string(),
            });
        });
        let mut blocker = None;
        if self.request.explicit_replay {
            let blocked = if phase == TimeoutPhase::Compute {
                self.record_timeout_blocker(coordinate).await
            } else {
                Ok(None)
            };
            match blocked {
                Ok(Some(recorded)) => {
                    log::warn!(
                        "explicit replay of `{}` exhausted its compute budget; an identical \
                         repeat is now refused: {error}",
                        self.request.branch
                    );
                    blocker = Some(Box::new(recorded));
                }
                Ok(None) => log::warn!(
                    "explicit replay of `{}` timed out without a cooldown or blocker: {error}",
                    self.request.branch
                ),
                Err(record) => log::warn!(
                    "explicit replay of `{}` timed out ({error}); its blocker could not be \
                     recorded: {record}",
                    self.request.branch
                ),
            }
        } else {
            record_reconcile_timeout(
                self.db,
                &self.request.project_id,
                &self.store,
                &self.request.branch,
                &coordinate.head,
                &coordinate.base,
                &error,
            )
            .await
            .map_err(PreparationRefusal::Repository)?;
        }
        drop(guard);
        Err(PreparationRefusal::TimedOut {
            head: coordinate.head.clone(),
            base_branch: coordinate.base_branch.clone(),
            base_commit: coordinate.base.clone(),
            budget,
            blocker,
        })
    }

    async fn landing_config(
        &self,
        base: &str,
    ) -> Option<Arc<cairn_core_base::project_source_context::ProjectSourceContext>> {
        cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            self.db,
            &self.orch.config_dir,
            &self.request.project_id,
        )
        .await
        .map(Arc::new)
        .map_err(|error| {
            log::warn!(
                "the config source of project {} could not be selected, so no declared landing \
                 rule applies at {base}: {error}",
                self.request.project_id,
            );
        })
        .ok()
    }

    async fn settle_conflict(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        diagnostic: &cairn_core_base::jj::ConflictDiagnostic,
        merge_mode: bool,
    ) -> Result<SettleOutcome, PreparationRefusal> {
        let paths = diagnostic.conflicting_paths();
        let plain_conflict = diagnostic.condition
            == cairn_core_base::jj::ConflictCondition::ContentConflict
            && diagnostic.validation.is_none()
            && diagnostic.scaffolding.is_none();
        let Some(config) = self.landing_config(&coordinate.base).await else {
            return Ok(SettleOutcome::None);
        };
        let regenerable = if plain_conflict && !paths.is_empty() {
            self.regenerate_rules_at(coordinate, config.clone())
                .await
                .filter(|rules| paths.iter().any(|path| rules.covers(path)))
                .map(|rules| {
                    Arc::new(RegenerablePlan {
                        base: coordinate.base.clone(),
                        rules,
                    })
                })
        } else {
            None
        };
        let actionable = self.request.purpose.actionable();
        if let Some(plan) = &regenerable {
            if paths.iter().all(|path| plan.rules.covers(path)) {
                return Ok(if actionable {
                    SettleOutcome::Settle(Settlement {
                        declared: None,
                        regenerable,
                    })
                } else {
                    SettleOutcome::Pending {
                        regenerable_only: true,
                    }
                });
            }
        }
        if merge_mode {
            return Ok(SettleOutcome::None);
        }
        Ok(
            match self
                .declared_plan(coordinate, diagnostic, regenerable.clone(), config)
                .await?
            {
                DeclaredOutcome::Plan(_) if regenerable.is_some() && !actionable => {
                    SettleOutcome::Pending {
                        regenerable_only: false,
                    }
                }
                DeclaredOutcome::Plan(edits) => SettleOutcome::Settle(Settlement {
                    declared: Some(Arc::new(edits)),
                    regenerable,
                }),
                DeclaredOutcome::TimedOut => SettleOutcome::TimedOut,
                DeclaredOutcome::None => SettleOutcome::None,
            },
        )
    }

    async fn regenerate_rules_at(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        config: Arc<cairn_core_base::project_source_context::ProjectSourceContext>,
    ) -> Option<crate::orchestrator::landing::RegenerateRules> {
        let budget = self.compute_allowance(self.compute_budget);
        let jj = budget.scope(&self.jj.at_operation(&coordinate.operation));
        let (store, base) = (self.store.clone(), coordinate.base.clone());
        let read =
            tokio::task::spawn_blocking(move || regenerate_rules_at(&config, &jj, &store, &base));
        let result = match budget.duration() {
            Some(duration) => tokio::time::timeout(duration, read).await,
            None => Ok(read.await),
        };
        match result {
            Ok(Ok(rules)) if !rules.is_empty() => Some(rules),
            Ok(Ok(_)) => None,
            Ok(Err(error)) => {
                log::warn!(
                    "reading the regenerable paths at {}: {error}",
                    coordinate.base
                );
                None
            }
            Err(_) => {
                log::warn!(
                    "reading the regenerable paths at {} exceeded the budget",
                    coordinate.base
                );
                None
            }
        }
    }

    async fn declared_plan(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        diagnostic: &cairn_core_base::jj::ConflictDiagnostic,
        regenerable: Option<Arc<RegenerablePlan>>,
        config: Arc<cairn_core_base::project_source_context::ProjectSourceContext>,
    ) -> Result<DeclaredOutcome, PreparationRefusal> {
        use crate::orchestrator::conflict_session::{bounded_store_assessment, AssessmentScope};
        let session = load_active_session(self.db, &self.request.branch)
            .await
            .map_err(PreparationRefusal::Repository)?;
        let Some(fork) = diagnostic.base.clone() else {
            return Ok(DeclaredOutcome::None);
        };
        let paths = diagnostic.conflicting_paths().len();
        let (store, branch, diagnostic_owned, head, base) = (
            self.store.clone(),
            self.request.branch.clone(),
            diagnostic.clone(),
            coordinate.head.clone(),
            coordinate.base.clone(),
        );
        let planned = bounded_store_assessment(
            &self.jj.at_operation(&coordinate.operation),
            self.compute_allowance(self.compute_budget),
            AssessmentScope {
                phase: "declared merge plan",
                branch: &self.request.branch,
                candidate_paths: paths,
            },
            move |jj| {
                let baseline =
                    super::replay_baseline_at(jj, &store, &branch, session.as_ref(), &head, &base)?
                        .unwrap_or_else(|| super::ReplayBaseline::fork_only(&fork));
                let rules = crate::orchestrator::landing::merge_rules_at(
                    &config.source(),
                    jj,
                    &store,
                    &base,
                );
                let regenerated = |path: &str| {
                    regenerable
                        .as_ref()
                        .is_some_and(|plan| plan.rules.covers(path))
                };
                super::prepare_structural_merge(
                    jj,
                    &store,
                    &diagnostic_owned,
                    &baseline,
                    &rules,
                    &regenerated,
                )
            },
        )
        .await;
        let plan = match planned {
            Ok(Some(plan)) => plan,
            Ok(None) => return Ok(DeclaredOutcome::None),
            Err(error) if cairn_core_base::jj::is_jj_timeout_error(&error) => {
                return Ok(DeclaredOutcome::TimedOut);
            }
            Err(error) => {
                log::warn!(
                    "declared merge plan for `{}` unreadable: {error}",
                    self.request.branch
                );
                return Ok(DeclaredOutcome::None);
            }
        };
        if plan.tip != coordinate.head || plan.destination != coordinate.base {
            return Ok(DeclaredOutcome::None);
        }
        let edits = plan
            .edits
            .into_iter()
            .filter_map(|edit| match edit {
                crate::orchestrator::landing::bind::FileEdit::Rewrite { path, content } => {
                    Some((path, content))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        if edits.len() != plan.paths.len() {
            return Ok(DeclaredOutcome::None);
        }
        Ok(DeclaredOutcome::Plan(
            cairn_core_base::jj::DeclaredMergeEdits {
                expected_head: coordinate.head.clone(),
                expected_base: coordinate.base.clone(),
                edits,
            },
        ))
    }

    async fn bounded_inherited_basis(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        previous: Option<&crate::orchestrator::conflict_session::ConflictSession>,
        diagnostic: &cairn_core_base::jj::ConflictDiagnostic,
    ) -> crate::orchestrator::conflict_session::ResolutionBasis {
        use crate::orchestrator::conflict_session::{bounded_store_assessment, AssessmentScope};
        let (Some(previous), Some(ours)) = (previous, diagnostic.ours.clone()) else {
            return previous
                .map(|previous| previous.resolution_basis.clone())
                .unwrap_or_default();
        };
        let (session, store) = (previous.clone(), self.store.clone());
        let mut reopened = previous.clone();
        reopened.base = diagnostic.base.clone();
        let assessed = bounded_store_assessment(
            &self.jj.at_operation(&coordinate.operation),
            self.compute_allowance(self.compute_budget),
            AssessmentScope {
                phase: "conflict session basis",
                branch: &self.request.branch,
                candidate_paths: previous.conflicting().count(),
            },
            move |jj| {
                let basis = session.resolution_basis_at(jj, &store, &ours)?;
                reopened.without_superseded(jj, &store, basis)
            },
        )
        .await;
        match assessed {
            Ok(basis) => basis,
            Err(error) => {
                log::warn!(
                    "conflict session for `{}`: could not tell which files changed since `{}` \
                     ({error}); keeping the earlier resolution basis",
                    previous.bookmark,
                    previous.ours.as_deref().unwrap_or("?")
                );
                previous.resolution_basis.clone()
            }
        }
    }

    async fn conflicted(
        &self,
        relationship: &BaseRelationship,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        diagnostic: cairn_core_base::jj::ConflictDiagnostic,
        assess_basis: bool,
    ) -> Result<Attempt, PreparationRefusal> {
        let branch = self.request.branch.as_str();
        let paths = diagnostic.conflicting_paths();
        let diagnostic = match self.request.carry.as_deref() {
            Some(carry) => with_carried_paths(diagnostic, carry),
            None => diagnostic,
        };
        let (open, basis) = if self.request.purpose.actionable() {
            let open = load_active_session(self.db, branch)
                .await
                .map_err(PreparationRefusal::Repository)?;
            let basis = if assess_basis {
                self.bounded_inherited_basis(coordinate, open.as_ref(), &diagnostic)
                    .await
            } else {
                open.as_ref()
                    .map(|session| session.resolution_basis.clone())
                    .unwrap_or_default()
            };
            (open, basis)
        } else {
            (None, Default::default())
        };
        #[cfg(any(test, feature = "test-utils"))]
        testing::after_basis_assessment(&self.store);
        let guard = self.lock("record conflict").await?;
        if let Some(raced) = self.moved_since(relationship, coordinate).await? {
            return Ok(Attempt::Raced(raced));
        }
        self.refuse_fenced(&guard, &[branch]).await?;
        let current = self.relationship().await?;
        if !current.same_base(relationship) {
            return Ok(Attempt::Raced(relationship_change(relationship, &current)));
        }

        let intent_id = self
            .outcome_intent(&coordinate.base_branch, &coordinate.base)
            .await?;
        let fingerprint = diagnostic.fingerprint();
        let heal_refusal = diagnostic.heal_refusal.clone().map(|refusal| {
            crate::orchestrator::conflict_session::RecordedHealRefusal {
                refusal,
                head: coordinate.head.clone(),
                destination: coordinate.base.clone(),
                resolution: self.resolution(),
                engine_version: cairn_core_base::jj::REPLAY_ENGINE_VERSION,
            }
        });
        if crate::orchestrator::catch_up::mode_for(
            self.db,
            &self.request.project_id,
            &self.store,
            branch,
        )
        .await
        .map_err(PreparationRefusal::Repository)?
        .is_some()
        {
            let cached = serde_json::to_string(&CachedMergeConflict::of(&diagnostic))
                .map_err(|error| PreparationRefusal::Repository(error.to_string()))?;
            self.record_merge_quarantine(
                coordinate,
                crate::orchestrator::catch_up::MERGE_CONFLICT_QUARANTINE,
                &cached,
            )
            .await?;
        }
        let record = if self.request.purpose.actionable() {
            let now_open = load_active_session(self.db, branch)
                .await
                .map_err(PreparationRefusal::Repository)?;
            if now_open.as_ref().map(SessionProof::of) != open.as_ref().map(SessionProof::of) {
                return Ok(Attempt::Raced(
                    "the open conflict session changed while its basis was assessed".to_string(),
                ));
            }
            let already_open = open.as_ref().is_some_and(|session| {
                let listed: std::collections::BTreeSet<&str> = session
                    .conflicting()
                    .map(|file| file.path.as_str())
                    .collect();
                session.intent_id == intent_id
                    && session.fingerprint() == fingerprint
                    && session.condition == diagnostic.condition.as_str()
                    && session.heal_refusal == heal_refusal
                    && diagnostic
                        .conflicting_paths()
                        .iter()
                        .all(|path| listed.contains(path.as_str()))
            });
            persist_reconcile_item(
                self.db,
                ReconcileItemUpdate {
                    intent_id: &intent_id,
                    bookmark: branch,
                    observed_tip: Some(&coordinate.head),
                    status: "completed",
                    failure_kind: Some("conflict"),
                    outcome_kind: Some(OUTCOME_CONFLICTED),
                    fingerprint: Some(&fingerprint),
                    diagnostic: None,
                },
            )
            .await
            .map_err(PreparationRefusal::Repository)?;
            if !already_open {
                let incoming = IncomingIdentity {
                    base_branch: coordinate.base_branch.clone(),
                    pr_number: None,
                    issue: None,
                };
                record_conflict_session(
                    self.db,
                    &intent_id,
                    branch,
                    &diagnostic,
                    &incoming,
                    &basis,
                    heal_refusal.as_ref(),
                )
                .await
                .map_err(PreparationRefusal::Repository)?;
                supersede_stale_sessions(self.db, branch, &intent_id)
                    .await
                    .map_err(PreparationRefusal::Repository)?;
            }
            if self.request.explicit_replay {
                if let Err(error) = release_timeout_cooldown_at(
                    self.db,
                    &self.request.project_id,
                    &self.store,
                    branch,
                    &coordinate.head,
                )
                .await
                {
                    log::warn!("branch preparation of `{branch}`: {error}");
                }
            }

            drop(guard);
            #[cfg(any(test, feature = "test-utils"))]
            testing::before_conflict_notice(&self.store);
            let current = self.relationship().await?;
            if !current.same_base(relationship) {
                return Ok(Attempt::Raced(relationship_change(relationship, &current)));
            }

            let marker_state = self
                .prepare_conflict_markers(&intent_id, &diagnostic, already_open)
                .await?;
            self.steer_owner(coordinate, &diagnostic, marker_state)
                .await?;
            if !already_open {
                let mut report = cairn_core_base::jj::ReconcileReport::default();
                report
                    .conflict_diagnostics
                    .insert(branch.to_string(), diagnostic.clone());
                crate::orchestrator::catch_up::announce_reconcile_outcome(
                    self.orch,
                    self.db,
                    &self.request.project_id,
                    &self.store,
                    branch,
                    &relationship.base_branch,
                    &report,
                )
                .await;
            }
            ConflictRecord::Session {
                intent_id,
                reopened: !already_open,
            }
        } else {
            self.record_check_evidence(
                &intent_id,
                coordinate,
                &fingerprint,
                &paths,
                diagnostic.heal_refusal.as_ref(),
            )
            .await?;

            drop(guard);
            let current = self.relationship().await?;
            if !current.same_base(relationship) {
                return Ok(Attempt::Raced(relationship_change(relationship, &current)));
            }

            if diagnostic.heal_refusal.is_none() {
                if let Err(error) = crate::orchestrator::conflict_wake::observe_ordered(
                    self.orch,
                    self.db,
                    crate::orchestrator::conflict_wake::Observation {
                        project_id: &self.request.project_id,
                        branch,
                        source_head: &coordinate.head,
                        base_head: &coordinate.base,
                        paths: &paths,
                        detail: None,
                    },
                    self.observation_ticket
                        .load(std::sync::atomic::Ordering::SeqCst),
                )
                .await
                {
                    log::warn!("conflict wake for `{branch}`: {error}");
                }
            }
            let owner_notice = if diagnostic.heal_refusal.is_none() {
                cairn_core_base::merge_requests::conflict_notice::owner_notice(
                    self.db,
                    &self.request.project_id,
                    branch,
                )
                .await
                .unwrap_or_else(|error| {
                    log::warn!("conflict notice state for `{branch}`: {error}");
                    None
                })
            } else {
                None
            };
            ConflictRecord::CheckEvidence {
                intent_id,
                owner_notice,
            }
        };
        Err(PreparationRefusal::Conflict(Box::new(BaseConflict {
            branch: branch.to_string(),
            head: coordinate.head.clone(),
            base_branch: coordinate.base_branch.clone(),
            base_commit: coordinate.base.clone(),
            paths,
            record,
        })))
    }

    async fn record_check_evidence(
        &self,
        intent_id: &str,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        fingerprint: &str,
        paths: &[String],
        heal_refusal: Option<&cairn_core_base::jj::HealRefusal>,
    ) -> Result<(), PreparationRefusal> {
        let branch = self.request.branch.as_str();
        if item_has_session(self.db, intent_id, branch)
            .await
            .map_err(PreparationRefusal::Repository)?
        {
            return Ok(());
        }
        let evidence = match heal_refusal {
            Some(refusal) => format!(
                "{} preparation of `{branch}` at {} onto base `{}` at {} was not installed. {}",
                self.request.purpose.label(),
                coordinate.head,
                coordinate.base_branch,
                coordinate.base,
                crate::orchestrator::conflict_session::heal_refused_condition(refusal)
            ),
            None => format!(
                "{} preparation of `{branch}` at {} conflicts with base `{}` at {}{}",
                self.request.purpose.label(),
                coordinate.head,
                coordinate.base_branch,
                coordinate.base,
                if paths.is_empty() {
                    String::new()
                } else {
                    format!(": {}", paths.join(", "))
                }
            ),
        };
        persist_reconcile_item(
            self.db,
            ReconcileItemUpdate {
                intent_id,
                bookmark: branch,
                observed_tip: Some(&coordinate.head),
                status: "completed",
                failure_kind: Some("conflict"),
                outcome_kind: Some(OUTCOME_CHECK_CONFLICT),
                fingerprint: Some(fingerprint),
                diagnostic: Some(&evidence),
            },
        )
        .await
        .map_err(PreparationRefusal::Repository)
    }

    async fn prepare_conflict_markers(
        &self,
        intent_id: &str,
        diagnostic: &cairn_core_base::jj::ConflictDiagnostic,
        already_open: bool,
    ) -> Result<MarkerState, PreparationRefusal> {
        let request = self.request;
        let branch = request.branch.as_str();
        let marker_state = if already_open || request.landing_issue.is_some() {
            load_active_session(self.db, branch)
                .await
                .ok()
                .flatten()
                .map(|session| session.marker_state)
                .unwrap_or_default()
        } else {
            let (state, marker_diagnostic, dispositions) = materialize_markers_for_branch(
                self.orch,
                self.db,
                &request.project_id,
                branch,
                diagnostic,
            )
            .await;
            record_marker_state(
                self.db,
                intent_id,
                branch,
                state,
                marker_diagnostic.as_deref(),
                &dispositions,
            )
            .await
            .map_err(PreparationRefusal::Repository)?;
            state
        };
        Ok(marker_state)
    }

    async fn steer_owner(
        &self,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        diagnostic: &cairn_core_base::jj::ConflictDiagnostic,
        marker_state: MarkerState,
    ) -> Result<(), PreparationRefusal> {
        let request = self.request;
        let branch = request.branch.as_str();
        let note = match &diagnostic.heal_refusal {
            Some(refusal) => build_preparation_heal_refused_note(
                branch,
                &coordinate.base_branch,
                &coordinate.base,
                request.purpose,
                refusal,
            ),
            None => build_preparation_conflict_note(
                branch,
                &coordinate.base_branch,
                &coordinate.base,
                request.purpose,
            ),
        };
        let message = append_conflict_diagnostic(&note, Some(diagnostic), marker_state);
        let fingerprint = diagnostic.fingerprint();
        let jobs = load_on_branch_jobs(self.db, &request.project_id, branch)
            .await
            .map_err(PreparationRefusal::Repository)?;
        let owners = branch_owners(&jobs);
        if diagnostic.heal_refusal.is_none() {
            if let Err(error) = crate::orchestrator::conflict_wake::observe_ordered(
                self.orch,
                self.db,
                crate::orchestrator::conflict_wake::Observation {
                    project_id: &request.project_id,
                    branch,
                    source_head: &coordinate.head,
                    base_head: &coordinate.base,
                    paths: &diagnostic.conflicting_paths(),
                    detail: Some(&message),
                },
                self.observation_ticket
                    .load(std::sync::atomic::Ordering::SeqCst),
            )
            .await
            {
                log::warn!("steer owner about `{branch}`'s conflict: {error}");
            }
        }
        let Some(requester) = request.owner_job_id.as_deref() else {
            return Ok(());
        };
        let shares = jobs.iter().any(|job| job.id == requester)
            && !owners.iter().any(|job| job.id == requester);
        if !shares {
            return Ok(());
        }
        let Some(run_id) = latest_run_for_job(self.db, requester) else {
            return Ok(());
        };
        let mut named = Vec::with_capacity(owners.len());
        for owner in &owners {
            named.push(
                cairn_core_base::jobs::queries::home_uri_for_job(self.db, &owner.id)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_else(|| format!("job `{}`", owner.id)),
            );
        }
        let note = build_preparation_conflict_sharer_note(
            branch,
            &coordinate.base_branch,
            &coordinate.base,
            request.purpose,
            &named.join(", "),
        );
        let key =
            sharer_conflict_delivery_key(&request.project_id, branch, requester, &fingerprint);
        if let Err(error) =
            queue_system_direct_once(self.orch, &run_id, &note, DeliveryUrgency::Passive, &key)
        {
            log::warn!("tell job {requester} its commit to `{branch}` conflicted: {error}");
        }
        Ok(())
    }

    async fn notify_gained(
        &self,
        jobs: &[super::SiblingJob],
        relationship: &BaseRelationship,
        installed: &cairn_core_base::jj::InstalledBranchAdvance,
        gained_paths: &[String],
    ) {
        let request = self.request;
        // WHY: outside the clean notices' family, where a later quiet carry would delete this one
        // unread.
        let key = |job_id: &str| {
            format!(
                "prepare-gained:{}:{}:{job_id}:{}",
                request.project_id, request.branch, installed.head
            )
        };
        let note = build_gained_paths_note(
            &request.branch,
            &relationship.base_branch,
            installed,
            &request.trigger(),
            gained_paths,
        );
        for job in branch_owners(jobs) {
            let notices =
                crate::resource_notices::render_for_job(self.orch, self.db, &job.id).await;
            if let Err(error) = queue_system_direct_once_to_job(
                self.orch,
                &job.id,
                &format!("{note}\n{notices}"),
                DeliveryUrgency::Steer,
                &key(&job.id),
            ) {
                log::warn!("tell job {} its carry gained paths: {error}", job.id);
            }
        }
        let reviewer =
            match crate::execution::review_rounds::reviewer_of(self.db, &relationship.owner_job_id)
                .await
            {
                Ok(Some(reviewer)) => reviewer,
                Ok(None) => return,
                Err(error) => {
                    log::warn!(
                        "find the reviewer of job {}: {error}",
                        relationship.owner_job_id
                    );
                    return;
                }
            };
        if let Err(error) = queue_system_direct_once_to_job(
            self.orch,
            &reviewer,
            &build_gained_paths_review_note(
                &request.branch,
                &relationship.base_branch,
                installed,
                gained_paths,
            ),
            DeliveryUrgency::Passive,
            &key(&reviewer),
        ) {
            log::warn!("tell reviewer {reviewer} the carry gained paths: {error}");
        }
    }

    async fn notify_clean(
        &self,
        jobs: &[super::SiblingJob],
        relationship: &BaseRelationship,
        installed: &cairn_core_base::jj::InstalledBranchAdvance,
        comparison: Option<&super::ReplayComparison>,
    ) {
        let request = self.request;
        if let Err(error) = crate::orchestrator::conflict_wake::clean_ordered(
            self.orch,
            self.db,
            &request.project_id,
            &request.branch,
            &installed.head,
            &installed.coordinate.base,
            self.observation_ticket
                .load(std::sync::atomic::Ordering::SeqCst),
        )
        .await
        {
            log::warn!("close clean episode for branch {}: {error}", request.branch);
        }
        let told = comparison.is_some_and(|comparison| !comparison.gained_paths().is_empty());
        if told || request.recovery_base.is_some() {
            return;
        }
        let mut note = build_preparation_clean_note(
            &request.branch,
            &relationship.base_branch,
            &installed.coordinate.base,
            &installed.coordinate.head,
            &installed.head,
            &request.trigger(),
        );
        if matches!(comparison, Some(super::ReplayComparison::Changed { .. })) {
            note.push_str(" The branch's net patch changed in this carry.");
        }
        for job in branch_owners(jobs) {
            let Some(run_id) = latest_run_for_job(self.db, &job.id) else {
                continue;
            };
            let notices =
                crate::resource_notices::render_for_job(self.orch, self.db, &job.id).await;
            let note = format!("{note}\n{notices}");
            let family = clean_delivery_family(&request.project_id, &request.branch, &job.id);
            if let Err(error) = queue_latest_system_direct(
                self.orch,
                &run_id,
                &note,
                DeliveryUrgency::Passive,
                &family,
                &installed.coordinate.base,
            ) {
                log::warn!("note the prepared base to job {}: {error}", job.id);
            }
        }
    }

    async fn moved_since(
        &self,
        relationship: &BaseRelationship,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
    ) -> Result<Option<String>, PreparationRefusal> {
        let current = self.relationship().await?;
        if !current.same_base(relationship) {
            return Ok(Some(relationship_change(relationship, &current)));
        }
        let observed = if self.is_pinned(&coordinate.base) {
            cairn_vcs::resolve_coordinate(&self.store, &coordinate.branch)
                .await
                .map(|head| (head, coordinate.base.clone()))
                .map_err(|error| PreparationRefusal::Repository(error.to_string()))
        } else {
            literal_coordinates(&self.store, &coordinate.branch, &coordinate.base_branch).await
        };
        match observed {
            Ok((head, base)) if head == coordinate.head && base == coordinate.base => Ok(None),
            Ok((head, base)) => Ok(Some(format!(
                "`{}` is at {head} and `{}` at {base}, not the computed {} onto {}",
                coordinate.branch, coordinate.base_branch, coordinate.head, coordinate.base
            ))),
            Err(refusal) => Ok(Some(refusal.to_string())),
        }
    }

    async fn outcome_intent(
        &self,
        base_branch: &str,
        base_commit: &str,
    ) -> Result<String, PreparationRefusal> {
        demand_intent(
            self.db,
            &self.request.project_id,
            &self.store,
            base_branch,
            base_commit,
            self.request.purpose,
        )
        .await
    }
}

// WHY: The worker owns the writer guard so cancelling the caller cannot unlock an in-flight mutation.
async fn under_guard<T: Send + 'static>(
    guard: JjStoreGuard,
    phase: &'static str,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<(JjStoreGuard, T), PreparationRefusal> {
    tokio::task::spawn_blocking(move || {
        let output = guard.blocking_phase(phase, work);
        (guard, output)
    })
    .await
    .map_err(|error| PreparationRefusal::Repository(format!("{phase} worker: {error}")))
}

async fn literal_coordinates(
    store: &Path,
    branch: &str,
    base_branch: &str,
) -> Result<(String, String), PreparationRefusal> {
    let resolve = |name: &str| {
        let name = name.to_string();
        async move {
            cairn_vcs::resolve_coordinate(store, &name)
                .await
                .map_err(|error| PreparationRefusal::Unresolved {
                    coordinate: name.clone(),
                    reason: error.to_string(),
                })
        }
    };
    let base_coordinate = cairn_core_base::jj::store_base_revision(store, base_branch);
    Ok((resolve(branch).await?, resolve(&base_coordinate).await?))
}

fn relationship_change(before: &BaseRelationship, after: &BaseRelationship) -> String {
    format!(
        "the base relationship moved from `{}` (declared {:?}, default `{}`) to `{}` (declared \
         {:?}, default `{}`)",
        before.base_branch,
        before.declared,
        before.project_default,
        after.base_branch,
        after.declared,
        after.project_default
    )
}

pub async fn live_branch_owner(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
) -> Result<Option<String>, String> {
    Ok(live_owners(db, project_id, branch, None)
        .await?
        .into_iter()
        .next()
        .map(|owner| owner.job_id))
}

const DEPENDENT_DEPTH_CAP: usize = 32;
const DEPENDENT_COUNT_CAP: usize = 512;
const DEPENDENT_LOOKUP_BUDGET: Duration = Duration::from_secs(2);

#[doc(hidden)]
pub const DEPENDENT_BRANCHES_SQL: &str = "SELECT DISTINCT TRIM(j.branch) FROM jobs j
      WHERE j.project_id = ?1 AND j.base_branch = ?2
        AND TRIM(COALESCE(j.branch, '')) <> ''
      LIMIT ?3";

pub(super) async fn dependent_branches(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    deadline: std::time::Instant,
) -> Result<Vec<String>, String> {
    let incomplete =
        |why: String| format!("{why}; the ownership evidence for `{branch}` is not complete");
    let mut seen = std::collections::BTreeSet::new();
    let mut frontier = vec![branch.to_string()];
    for _ in 0..DEPENDENT_DEPTH_CAP {
        if frontier.is_empty() {
            return Ok(seen.into_iter().collect());
        }
        let mut next = Vec::new();
        for parent in frontier {
            if std::time::Instant::now() >= deadline {
                return Err(incomplete(
                    "reading the branches built on it ran out of time".into(),
                ));
            }
            let remaining = DEPENDENT_COUNT_CAP.saturating_sub(seen.len()) + 1;
            let (project, parent_owned) = (project_id.to_string(), parent.clone());
            let children: Vec<String> = db
                .read(move |conn| {
                    let (project, parent) = (project.clone(), parent_owned.clone());
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                DEPENDENT_BRANCHES_SQL,
                                params![project.as_str(), parent.as_str(), remaining as i64],
                            )
                            .await?;
                        let mut children = Vec::new();
                        while let Some(row) = rows.next().await? {
                            children.push(row.text(0)?);
                        }
                        Ok(children)
                    })
                })
                .await
                .map_err(|error| format!("read the branches built on `{parent}`: {error}"))?;
            for child in children {
                if child != branch && seen.insert(child.clone()) {
                    next.push(child);
                }
            }
            if seen.len() > DEPENDENT_COUNT_CAP {
                return Err(incomplete(format!(
                    "more than {DEPENDENT_COUNT_CAP} branches are built on it"
                )));
            }
        }
        frontier = next;
    }
    Err(format!(
        "branches built on `{branch}` nest deeper than {DEPENDENT_DEPTH_CAP}; their ownership \
         evidence is not complete"
    ))
}

#[derive(Clone)]
struct Owner {
    job_id: String,
    declared: Option<String>,
    branchless: bool,
}

#[doc(hidden)]
pub fn live_owners_on_branch_sql() -> String {
    format!(
        "SELECT j.id, j.base_branch, 0 FROM jobs j {DELEGATOR_ON_BRANCH_JOIN}
          WHERE j.project_id = ?1 AND j.branch = ?2
            AND {LIVE_JOB_PREDICATE}
          ORDER BY {OWNS_BRANCH} DESC, j.created_at DESC, j.id"
    )
}

async fn live_owners(
    db: &LocalDb,
    project_id: &str,
    branch: &str,
    owner_job_id: Option<&str>,
) -> Result<Vec<Owner>, String> {
    let (project, branch_owned) = (project_id.to_string(), branch.to_string());
    let owner = owner_job_id.map(str::to_string);
    db.read(move |conn| {
        let (project, branch, owner) = (project.clone(), branch_owned.clone(), owner.clone());
        Box::pin(async move {
            let mut rows = match &owner {
                Some(owner) => {
                    conn.query(
                        "SELECT id, base_branch, TRIM(COALESCE(branch, '')) = '' FROM jobs
                          WHERE id = ?1 AND project_id = ?2
                            AND (branch = ?3 OR TRIM(COALESCE(branch, '')) = '')",
                        params![owner.as_str(), project.as_str(), branch.as_str()],
                    )
                    .await?
                }
                None => {
                    conn.query(
                        &live_owners_on_branch_sql(),
                        params![project.as_str(), branch.as_str()],
                    )
                    .await?
                }
            };
            let mut owners = Vec::new();
            while let Some(row) = rows.next().await? {
                owners.push(Owner {
                    job_id: row.text(0)?,
                    declared: normalized(row.opt_text(1)?),
                    branchless: row.i64(2)? != 0,
                });
            }
            Ok(owners)
        })
    })
    .await
    .map_err(|error| format!("read the owners of `{branch}`: {error}"))
}

fn normalized(name: Option<String>) -> Option<String> {
    name.map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty())
}

pub(crate) async fn load_relationship(
    db: &LocalDb,
    home: &Path,
    project_id: &str,
    branch: &str,
    owner_job_id: Option<&str>,
    target_override: Option<&str>,
) -> Result<BaseRelationship, PreparationRefusal> {
    let owners = live_owners(db, project_id, branch, owner_job_id)
        .await
        .map_err(PreparationRefusal::Repository)?;
    let Some(Owner {
        job_id: owner_job_id,
        declared,
        branchless,
    }) = owners.first().cloned()
    else {
        return Err(PreparationRefusal::Unmanaged {
            branch: branch.to_string(),
        });
    };
    let mut bases: Vec<String> = owners
        .iter()
        .map(|owner| {
            owner
                .declared
                .clone()
                .unwrap_or_else(|| "(project default)".into())
        })
        .collect();
    bases.sort();
    bases.dedup();
    if bases.len() > 1 {
        return Err(PreparationRefusal::RelationshipAmbiguous {
            branch: branch.to_string(),
            bases,
        });
    }
    let project_default = load_project_default_branch(db, home, project_id)
        .await
        .map_err(PreparationRefusal::Repository)?
        .ok_or_else(|| PreparationRefusal::Unresolved {
            coordinate: "project default branch".to_string(),
            reason: "the project records no default branch".to_string(),
        })?;
    if branchless {
        let target = declared.clone().unwrap_or_else(|| project_default.clone());
        if target != branch {
            return Err(PreparationRefusal::Unmanaged {
                branch: branch.to_string(),
            });
        }
        return Ok(BaseRelationship {
            owner_job_id,
            declared,
            project_default,
            target_override: None,
            base_branch: target,
            home: home.to_path_buf(),
        });
    }
    let target_override = normalized(target_override.map(str::to_string));
    let base_branch = target_override
        .clone()
        .or_else(|| declared.clone())
        .unwrap_or_else(|| project_default.clone());
    crate::execution::contribution_branch::admit_upstream_base(
        db,
        Some(owner_job_id.as_str()),
        &base_branch,
    )
    .await
    .map_err(|reason| PreparationRefusal::Unresolved {
        coordinate: base_branch.clone(),
        reason,
    })?;
    if base_branch == branch {
        return Err(PreparationRefusal::Unresolved {
            coordinate: branch.to_string(),
            reason: "the branch is its own base".to_string(),
        });
    }
    Ok(BaseRelationship {
        owner_job_id,
        declared,
        project_default,
        target_override,
        base_branch,
        home: home.to_path_buf(),
    })
}

pub(super) async fn demand_intent(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    base_branch: &str,
    base_commit: &str,
    purpose: PreparationPurpose,
) -> Result<String, PreparationRefusal> {
    let store_path = store.to_string_lossy().into_owned();
    let lookup = || {
        let (project, store, target, destination) = (
            project_id.to_string(),
            store_path.clone(),
            base_branch.to_string(),
            base_commit.to_string(),
        );
        db.read(move |conn| {
            let (project, store, target, destination) = (
                project.clone(),
                store.clone(),
                target.clone(),
                destination.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, status FROM jj_reconcile_intents
                          WHERE project_id = ?1 AND store_path = ?2
                            AND target_branch = ?3 AND destination_commit = ?4",
                        params![
                            project.as_str(),
                            store.as_str(),
                            target.as_str(),
                            destination.as_str()
                        ],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => Some((row.text(0)?, row.text(1)?)),
                    None => None,
                })
            })
        })
    };
    let classify = |found: (String, String)| match found.1.as_str() {
        "completed" | "superseded" => Ok(found.0),
        _ => Err(PreparationRefusal::Busy(BusyReason::LegacyIntent {
            intent_id: found.0,
            status: found.1,
        })),
    };
    if let Some(found) = lookup()
        .await
        .map_err(|error| PreparationRefusal::Repository(error.to_string()))?
    {
        return classify(found);
    }
    let now = chrono::Utc::now().timestamp();
    let sources = serde_json::json!([format!("demand:{}", purpose.label())]).to_string();
    db.execute(
        "INSERT INTO jj_reconcile_intents
           (id, project_id, store_path, target_branch, destination_commit,
            trigger_sources_json, status, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'completed', ?7, ?7)
         ON CONFLICT(project_id, store_path, target_branch, destination_commit) DO NOTHING",
        params![
            format!("demand-{}", uuid::Uuid::new_v4()),
            project_id,
            store_path.as_str(),
            base_branch,
            base_commit,
            sources,
            now
        ],
    )
    .await
    .map_err(|error| PreparationRefusal::Repository(format!("mint outcome intent: {error}")))?;
    let found = lookup()
        .await
        .map_err(|error| PreparationRefusal::Repository(error.to_string()))?
        .ok_or_else(|| PreparationRefusal::Repository("outcome intent vanished".to_string()))?;
    classify(found)
}

async fn item_has_session(db: &LocalDb, intent_id: &str, branch: &str) -> Result<bool, String> {
    let (intent, branch) = (intent_id.to_string(), branch.to_string());
    db.read(move |conn| {
        let (intent, branch) = (intent.clone(), branch.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT resolution_state FROM jj_reconcile_items
                      WHERE intent_id = ?1 AND bookmark = ?2",
                    params![intent.as_str(), branch.as_str()],
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => row.opt_text(0)?.is_some(),
                None => false,
            })
        })
    })
    .await
    .map_err(|error| format!("inspect branch item: {error}"))
}

async fn pending_exports(
    db: &LocalDb,
    project_id: &str,
    store: &Path,
    branch: &str,
) -> Result<Vec<(String, String)>, String> {
    let (project, store, branch) = (
        project_id.to_string(),
        store.to_string_lossy().into_owned(),
        branch.to_string(),
    );
    db.read(move |conn| {
        let (project, store, branch) = (project.clone(), store.clone(), branch.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT i.intent_id, i.observed_tip FROM jj_reconcile_items i
                       JOIN jj_reconcile_intents n ON n.id = i.intent_id
                      WHERE n.project_id = ?1 AND n.store_path = ?2 AND i.bookmark = ?3
                        AND i.outcome_kind = ?4 AND i.observed_tip IS NOT NULL
                      ORDER BY i.updated_at",
                    params![
                        project.as_str(),
                        store.as_str(),
                        branch.as_str(),
                        OUTCOME_EXPORT_PENDING
                    ],
                )
                .await?;
            let mut pending = Vec::new();
            while let Some(row) = rows.next().await? {
                pending.push((row.text(0)?, row.text(1)?));
            }
            Ok(pending)
        })
    })
    .await
    .map_err(|error| format!("read pending exports: {error}"))
}

async fn set_item_outcome(
    db: &LocalDb,
    intent_id: &str,
    branch: &str,
    outcome: &str,
) -> Result<(), String> {
    db.execute(
        "UPDATE jj_reconcile_items SET outcome_kind = ?3, updated_at = ?4
          WHERE intent_id = ?1 AND bookmark = ?2",
        params![intent_id, branch, outcome, chrono::Utc::now().timestamp()],
    )
    .await
    .map(|_| ())
    .map_err(|error| format!("update branch item outcome: {error}"))
}

fn capture_refusal(
    error: cairn_core_base::jj::AdvanceCaptureError,
    store: &Path,
) -> PreparationRefusal {
    match error {
        cairn_core_base::jj::AdvanceCaptureError::UnsettledOperations { heads } => {
            PreparationRefusal::Unresolved {
                coordinate: store.display().to_string(),
                reason: format!("{heads} operation heads remain unsettled"),
            }
        }
        cairn_core_base::jj::AdvanceCaptureError::UnresolvedCoordinate { name } => {
            PreparationRefusal::Unresolved {
                coordinate: name,
                reason: "it does not resolve to a single commit".to_string(),
            }
        }
        cairn_core_base::jj::AdvanceCaptureError::DestinationOffBase {
            destination,
            base_branch,
        } => PreparationRefusal::Unresolved {
            coordinate: destination,
            reason: format!("it is no longer in `{base_branch}`'s history"),
        },
        cairn_core_base::jj::AdvanceCaptureError::Repository(error) => {
            PreparationRefusal::Repository(error)
        }
    }
}

fn with_carried_paths(
    mut diagnostic: cairn_core_base::jj::ConflictDiagnostic,
    carry: &cairn_core_base::jj::ResolutionCarry,
) -> cairn_core_base::jj::ConflictDiagnostic {
    for (path, _) in &carry.paths {
        match diagnostic
            .incoming
            .iter_mut()
            .find(|file| &file.path == path)
        {
            Some(file) => {
                file.classification = cairn_core_base::jj::IncomingClassification::Conflicting
            }
            None => diagnostic.incoming.push(cairn_core_base::jj::IncomingFile {
                path: path.clone(),
                status: "C".to_string(),
                classification: cairn_core_base::jj::IncomingClassification::Conflicting,
            }),
        }
    }
    diagnostic
}

fn session_conflict(
    branch: &str,
    head: String,
    base_branch: String,
    base_commit: String,
    session: ConflictSession,
) -> Box<BaseConflict> {
    Box::new(BaseConflict {
        branch: branch.to_string(),
        head,
        base_branch,
        base_commit,
        paths: session
            .conflicting()
            .map(|file| file.path.clone())
            .collect(),
        record: ConflictRecord::Session {
            intent_id: session.intent_id,
            reopened: false,
        },
    })
}

fn refusal_outcome(
    refusal: &PreparationRefusal,
    compute_exhausted: bool,
) -> super::replay_cost::CostOutcome {
    use super::replay_cost::CostOutcome;
    match refusal {
        PreparationRefusal::Conflict(_) => CostOutcome::Conflicted,
        PreparationRefusal::TimedOut { .. } if compute_exhausted => CostOutcome::ComputeExhausted,
        PreparationRefusal::TimedOut { .. } => CostOutcome::TimedOut,
        other => CostOutcome::Refused(other.kind().to_string()),
    }
}

fn deferral_reason(refusal: &PreparationRefusal) -> String {
    match refusal {
        PreparationRefusal::TimedOut { budget, .. } => {
            format!("preparing it exceeded its {}s budget", budget.as_secs())
        }
        PreparationRefusal::Cooldown { retry_at, .. } => format!(
            "an automatic attempt at this head timed out and is cooling down until {}",
            unix_rfc3339(*retry_at)
        ),
        PreparationRefusal::Busy(BusyReason::RunBatch(clause)) => format!(
            "{} holds the branch until its commit is published",
            hold_clause_batch(clause)
        ),
        other => other.to_string(),
    }
}

fn hold_clause_batch(clause: &str) -> &str {
    clause
        .split_once(super::HOLD_CLAUSE_RELEASE)
        .map_or(clause, |(batch, _)| batch)
}

fn cooldown_clause(fingerprint: &str, retry_at: i64) -> String {
    format!(
        "automatic preparation of this unchanged head timed out at {fingerprint} and is cooling \
         down until {} (Unix {retry_at})",
        unix_rfc3339(retry_at)
    )
}

fn held_detail(refusal: &PreparationRefusal) -> String {
    match refusal {
        PreparationRefusal::Cooldown {
            fingerprint,
            retry_at,
        } => cooldown_clause(fingerprint, *retry_at),
        other => other.to_string(),
    }
}

fn build_held_check_note(branch: &str, named: &str, refusal: &PreparationRefusal) -> String {
    format!(
        "[Check request without a verdict] {named} needed `{branch}` carried onto its current \
         base, and the carry did not complete: {}. Nothing was installed and no check ran, so \
         its requester has no verdict on your branch and has been told you were told. Your \
         `replay` action on your rebase page (`cairn:~/rebase`) runs the carry now under the \
         explicit replay budget, and your next commit restarts automatic preparation; if the \
         replay cannot fit its budget either, the rebase page names the exit.",
        held_detail(refusal)
    )
}

#[doc(hidden)]
pub fn unix_rfc3339(seconds: i64) -> String {
    chrono::DateTime::from_timestamp(seconds, 0).map_or_else(
        || format!("Unix time {seconds}"),
        |at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    )
}

fn keep(warnings: &mut Vec<String>, what: &str, result: Result<(), String>) {
    if let Err(error) = result {
        log::error!("branch preparation accepted its install but could not {what}: {error}");
        warnings.push(format!("could not {what}: {error}"));
    }
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

fn clean_delivery_family(project_id: &str, branch: &str, job_id: &str) -> String {
    format!("prepare:{project_id}:{branch}:{job_id}:clean:")
}

fn sharer_conflict_delivery_key(
    project_id: &str,
    branch: &str,
    job_id: &str,
    fingerprint: &str,
) -> String {
    format!("prepare-sharer:{project_id}:{branch}:{job_id}:conflicted:{fingerprint}")
}

fn build_preparation_clean_note(
    branch: &str,
    base_branch: &str,
    base_commit: &str,
    head_before: &str,
    head_after: &str,
    trigger: &str,
) -> String {
    format!(
        "[Base branch update] `{branch}` carried onto `{base_branch}` at {} for {trigger}: head \
         {} -> {}, no conflicts. Earlier check results do not cover the new base.",
        short(base_commit),
        short(head_before),
        short(head_after),
    )
}

fn carried_diff(installed: &cairn_core_base::jj::InstalledBranchAdvance) -> String {
    format!(
        "cairn:@/vcs/diff?from={}&to={}",
        installed.coordinate.base, installed.head
    )
}

fn build_gained_paths_note(
    branch: &str,
    base_branch: &str,
    installed: &cairn_core_base::jj::InstalledBranchAdvance,
    trigger: &str,
    gained_paths: &[String],
) -> String {
    format!(
        "[Base branch update] `{branch}` carried onto `{base_branch}` at {} for {trigger}: head \
         {} -> {}, no conflicts, but the carry added files to your branch's patch that it did not \
         change before ({}): {}. The branch now differs from `{base_branch}` there, which can \
         undo work that landed on it. Inspect with `{}`, and restore the base's version of any \
         change you did not intend. Earlier check results do not cover the new base.",
        short(&installed.coordinate.base),
        short(&installed.coordinate.head),
        short(&installed.head),
        gained_paths.len(),
        super::name_paths(gained_paths),
        carried_diff(installed),
    )
}

fn build_gained_paths_review_note(
    branch: &str,
    base_branch: &str,
    installed: &cairn_core_base::jj::InstalledBranchAdvance,
    gained_paths: &[String],
) -> String {
    format!(
        "[Base branch update] Carrying `{branch}` onto `{base_branch}` at {} (head {} -> {}) \
         added files to its patch that it did not change before ({}): {}. When you review a head \
         that includes this carry, check whether they undo work that landed on `{base_branch}`: \
         `{}`. The owner has been told. This does not start a review round.",
        short(&installed.coordinate.base),
        short(&installed.coordinate.head),
        short(&installed.head),
        gained_paths.len(),
        super::name_paths(gained_paths),
        carried_diff(installed),
    )
}

fn build_preparation_conflict_note(
    branch: &str,
    base_branch: &str,
    base_commit: &str,
    purpose: PreparationPurpose,
) -> String {
    format!(
        "⛔ BLOCKING [Base branch update] Your {} needed `{branch}` on its current base \
         `{base_branch}` at {}, and carrying it there conflicts. Nothing was installed: your \
         branch is unchanged. Resolve the conflict through `cairn:~/rebase`; your work cannot \
         land until it carries the base.",
        purpose.label(),
        short(base_commit),
    )
}

fn build_preparation_heal_refused_note(
    branch: &str,
    base_branch: &str,
    base_commit: &str,
    purpose: PreparationPurpose,
    refusal: &cairn_core_base::jj::HealRefusal,
) -> String {
    format!(
        "⛔ BLOCKING [Base branch update] Your {} needed `{branch}` on its current base \
         `{base_branch}` at {}. The replay rebased with your resolution and a clean tip, but \
         was not installed. {} Your content resolution stands and your branch is unchanged; \
         nothing in your checkout changes this. `cairn:~/rebase` holds it as an ancestry heal \
         refusal and names the next step.",
        purpose.label(),
        short(base_commit),
        crate::orchestrator::conflict_session::heal_refused_condition(refusal),
    )
}

fn build_preparation_conflict_sharer_note(
    branch: &str,
    base_branch: &str,
    base_commit: &str,
    purpose: PreparationPurpose,
    owners: &str,
) -> String {
    format!(
        "[Base branch update] Your {} to `{branch}` did not land: the branch needed its current \
         base `{base_branch}` at {}, carrying it there conflicts, and nothing was installed. \
         `{branch}` belongs to {owners}, which has been told and resolves the conflict; it is not \
         yours to resolve. Another commit to `{branch}` meets the same conflict until it is \
         resolved, so report what you were committing to the owner rather than retrying.",
        purpose.label(),
        short(base_commit),
    )
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use cairn_core_base::storage::DbError;
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    use tempfile::TempDir;

    pub type Barrier = Box<dyn FnMut(u32) + Send>;

    pub fn barriers() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
        static BARRIERS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
        BARRIERS.get_or_init(Default::default)
    }

    pub const JOB: &str = "job-prep";

    pub const RUN: &str = "run-prep";

    pub const BRANCH: &str = "agent/prep";

    pub const MAIN_LINE: &str = "agent/main-line";

    pub struct Harness {
        pub _home: TempDir,
        pub _repo: TempDir,
        pub workspaces: TempDir,
        pub repo: PathBuf,
        pub jj: cairn_core_base::jj::JjEnv,
        pub store: PathBuf,
        pub db: Arc<LocalDb>,
        pub orch: Orchestrator,
        pub main_ws: PathBuf,
        pub branch_ws: PathBuf,
    }

    impl Drop for Harness {
        fn drop(&mut self) {
            barriers().lock().unwrap().remove(&self.store);
            compute_hooks().lock().unwrap().remove(&self.store);
            unbounded_computes().lock().unwrap().remove(&self.store);
            replay_observations().lock().unwrap().remove(&self.store);
        }
    }

    pub fn git(repo: &Path, args: &[&str]) -> String {
        let out = crate::env::git()
            .args(args)
            .current_dir(repo)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    }

    pub async fn harness(bin: &str, name: &str) -> Harness {
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;

        let home = tempfile::tempdir().unwrap();
        let repo = tempfile::tempdir().unwrap();
        let workspaces = tempfile::tempdir().unwrap();
        let jj = cairn_core_base::jj::environment(bin, home.path());
        let store = cairn_core_base::jj::project_store_dir(home.path(), repo.path());
        let main_ws = workspaces.path().join("main-line");
        let branch_ws = workspaces.path().join("branch");
        cairn_vcs::jj::testing::VcsTemplate::get(
            bin,
            "cairn_core::orchestrator::base_advance::preparation::testing::harness",
            false,
            2,
            |jj, layout| {
                let repo = &layout.repo;
                std::fs::write(repo.join("shared.txt"), "original\n").unwrap();
                git(repo, &["init", "-q", "-b", "main"]);
                git(repo, &["config", "user.email", "tests@cairn.local"]);
                git(repo, &["config", "user.name", "Cairn tests"]);
                git(repo, &["add", "-A"]);
                git(repo, &["commit", "-q", "-m", "base"]);
                cairn_core_base::jj::ensure_project_store(jj, &layout.store, repo).unwrap();
                let [main_ws, branch_ws] = &layout.workspaces[..] else {
                    unreachable!("two workspaces")
                };
                cairn_core_base::jj::add_workspace(
                    jj,
                    &layout.store,
                    main_ws,
                    MAIN_LINE,
                    "main",
                    None,
                )
                .unwrap();
                cairn_core_base::jj::add_workspace(
                    jj,
                    &layout.store,
                    branch_ws,
                    BRANCH,
                    "main",
                    None,
                )
                .unwrap();
            },
        )
        .materialize(&cairn_vcs::jj::testing::VcsLayout {
            repo: repo.path().to_path_buf(),
            store: store.clone(),
            origin: None,
            workspaces: vec![main_ws.clone(), branch_ws.clone()],
        });

        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        let repo_sql = repo.path().to_string_lossy().replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1', 'default', 'Project', 'proj', '{repo_sql}', 'main', 1, 1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
               VALUES ('issue-1', 'proj-1', 1, 'Issue', 'active', 1, 1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1);
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, created_at, updated_at)
               VALUES ('{JOB}', 'exec-1', 'node', 'issue-1', 'proj-1', 'running', '{BRANCH}', NULL, 1, 1);
             INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES ('{RUN}', 'issue-1', 'proj-1', '{JOB}', 'live', 1, 1);"
        ))
        .await
        .unwrap();
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(
                db.clone(),
                Arc::new(SearchIndex::open_or_create(home.path().join("search")).unwrap()),
            )),
            Arc::new(TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin)
        .build();
        Harness {
            repo: repo.path().to_path_buf(),
            _home: home,
            _repo: repo,
            workspaces,
            jj,
            store,
            db,
            orch,
            main_ws,
            branch_ws,
        }
    }

    impl Harness {
        pub fn commit(
            &self,
            workspace: &Path,
            bookmark: &str,
            file: &str,
            content: &str,
        ) -> String {
            let _ = cairn_core_base::jj::update_stale(&self.jj, workspace);
            std::fs::write(workspace.join(file), content).unwrap();
            let message = format!("edit {file}");
            if let Err(error) = cairn_core_base::jj::seal(&self.jj, workspace, &message, None) {
                let error = error.to_string();
                assert!(error.contains("behind its branch tip"), "seal: {error}");
                self.jj
                    .run(workspace, &["new", bookmark], "start on the bookmark tip")
                    .unwrap();
                std::fs::write(workspace.join(file), content).unwrap();
                cairn_core_base::jj::seal(&self.jj, workspace, &message, None).unwrap();
            }
            self.tip(bookmark)
        }

        pub fn tip(&self, bookmark: &str) -> String {
            cairn_core_base::jj::bookmark_commit(&self.jj, &self.store, bookmark).unwrap()
        }

        pub fn set_bookmark(&self, bookmark: &str, revision: &str) {
            self.jj
                .run(
                    &self.store,
                    &[
                        "bookmark",
                        "set",
                        bookmark,
                        "-r",
                        revision,
                        "--allow-backwards",
                        "--ignore-working-copy",
                    ],
                    "move bookmark",
                )
                .unwrap();
        }

        pub fn advance_main(&self, file: &str, content: &str) -> String {
            let tip = self.commit(&self.main_ws, MAIN_LINE, file, content);
            self.set_bookmark("main", &tip);
            tip
        }

        pub fn is_ancestor(&self, ancestor: &str, descendant: &str) -> bool {
            crate::env::git()
                .args(["merge-base", "--is-ancestor", ancestor, descendant])
                .current_dir(&self.repo)
                .status()
                .unwrap()
                .success()
        }

        pub async fn prepare(
            &self,
            purpose: PreparationPurpose,
        ) -> Result<PreparedBranch, PreparationRefusal> {
            prepare_branch(
                &self.orch,
                PreparationRequest::new("proj-1", BRANCH, Some(JOB.to_string()), purpose),
            )
            .await
        }

        pub async fn messages(&self) -> Vec<(String, String)> {
            self.db
                .read(|conn| {
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT m.content, COALESCE(
                                    (SELECT wake FROM attention_pushes a WHERE a.recipient = ?1
                                      ORDER BY a.rowid DESC LIMIT 1), '')
                                   FROM messages m ORDER BY m.created_at",
                                (JOB,),
                            )
                            .await?;
                        let mut all = Vec::new();
                        while let Some(row) = rows.next().await? {
                            all.push((row.text(0)?, row.text(1)?));
                        }
                        Ok::<_, DbError>(all)
                    })
                })
                .await
                .unwrap()
        }

        pub async fn wakes(&self) -> Vec<String> {
            self.db
                .read(|conn| {
                    Box::pin(async move {
                        let mut rows = conn
                            .query("SELECT wake FROM attention_pushes ORDER BY rowid", ())
                            .await?;
                        let mut all = Vec::new();
                        while let Some(row) = rows.next().await? {
                            all.push(row.text(0)?);
                        }
                        Ok::<_, DbError>(all)
                    })
                })
                .await
                .unwrap()
        }
    }

    pub fn compute_hooks() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
        static HOOKS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
        HOOKS.get_or_init(Default::default)
    }

    pub fn unbounded_computes() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
        static STORES: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
        STORES.get_or_init(Default::default)
    }

    #[derive(Clone)]
    pub enum ReplayAdmissionObservation {
        Lookup {
            key: super::super::replay_cost::TimeoutKey,
            allowance: Duration,
            candidates: Vec<(
                super::super::replay_cost::TimeoutBlocker,
                super::super::replay_cost::Eligibility,
            )>,
            unreadable_rows: usize,
        },
        Dependents,
        Compute {
            allowance: cairn_core_base::jj::ComputeBudget,
        },
        Timeout {
            phase: String,
        },
    }

    impl std::fmt::Debug for ReplayAdmissionObservation {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Lookup {
                    key,
                    allowance,
                    candidates,
                    unreadable_rows,
                } => f
                    .debug_struct("Lookup")
                    .field("key", key)
                    .field("allowance", allowance)
                    .field("candidates", candidates)
                    .field("unreadable_rows", unreadable_rows)
                    .finish(),
                Self::Dependents => f.write_str("Dependents"),
                Self::Compute { allowance } => f
                    .debug_struct("Compute")
                    .field("allowance", allowance)
                    .finish(),
                Self::Timeout { phase } => f.debug_struct("Timeout").field("phase", phase).finish(),
            }
        }
    }

    pub fn replay_observations() -> &'static Mutex<HashMap<PathBuf, Vec<ReplayAdmissionObservation>>>
    {
        static OBSERVATIONS: OnceLock<Mutex<HashMap<PathBuf, Vec<ReplayAdmissionObservation>>>> =
            OnceLock::new();
        OBSERVATIONS.get_or_init(Default::default)
    }

    fn run_barrier(registry: &Mutex<HashMap<PathBuf, Barrier>>, store: &Path, attempt: u32) {
        let hook = registry.lock().unwrap().remove(store);
        if let Some(mut hook) = hook {
            hook(attempt);
            registry.lock().unwrap().insert(store.to_path_buf(), hook);
        }
    }

    pub(super) fn before_install(store: &Path, attempt: u32) {
        run_barrier(barriers(), store, attempt);
    }

    pub fn basis_barriers() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
        static BARRIERS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
        BARRIERS.get_or_init(Default::default)
    }
    pub(super) fn after_basis_assessment(store: &Path) {
        run_barrier(basis_barriers(), store, 0);
    }

    pub fn notice_barriers() -> &'static Mutex<HashMap<PathBuf, Barrier>> {
        static BARRIERS: OnceLock<Mutex<HashMap<PathBuf, Barrier>>> = OnceLock::new();
        BARRIERS.get_or_init(Default::default)
    }

    pub(super) fn before_conflict_notice(store: &Path) {
        let barrier = notice_barriers().lock().unwrap().remove(store);
        if let Some(mut barrier) = barrier {
            barrier(0);
        }
    }

    static FENCE_WRITES_FAIL: std::sync::atomic::AtomicBool =
        std::sync::atomic::AtomicBool::new(false);
    pub(super) fn fence_writes_fail() -> bool {
        FENCE_WRITES_FAIL.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn failing_acceptances() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
        static FAILING: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
        FAILING.get_or_init(Default::default)
    }
    pub(super) fn acceptance_write_fails(store: &Path) -> bool {
        failing_acceptances().lock().unwrap().contains(store)
    }
    fn failing_exports() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
        static FAILING: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
        FAILING.get_or_init(Default::default)
    }
    pub(super) fn export_fails(store: &Path) -> bool {
        failing_exports().lock().unwrap().contains(store)
    }
    pub(super) fn during_compute(store: &Path) {
        run_barrier(compute_hooks(), store, 0);
    }
    pub fn on_compute(store: &Path, hook: Barrier) {
        compute_hooks()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), hook);
    }
    pub(super) fn compute_unbounded(store: &Path) -> bool {
        unbounded_computes().lock().unwrap().contains(store)
    }
    pub fn unbound_compute(store: &Path) {
        unbounded_computes()
            .lock()
            .unwrap()
            .insert(store.to_path_buf());
    }
    fn starved_computes() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
        static STARVED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
        STARVED.get_or_init(Default::default)
    }
    pub(super) fn compute_starved(store: &Path) -> bool {
        starved_computes().lock().unwrap().contains(store)
    }
    pub fn starve_compute(store: &Path, starved: bool) {
        let mut stores = starved_computes().lock().unwrap();
        if starved {
            stores.insert(store.to_path_buf());
        } else {
            stores.remove(store);
        }
    }
    fn expired_installs() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
        static EXPIRED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
        EXPIRED.get_or_init(Default::default)
    }
    pub(super) fn install_expired(store: &Path) -> bool {
        expired_installs().lock().unwrap().contains(store)
    }
    pub fn expire_install(store: &Path, expired: bool) {
        let mut stores = expired_installs().lock().unwrap();
        if expired {
            stores.insert(store.to_path_buf());
        } else {
            stores.remove(store);
        }
    }
    fn refused_heals() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
        static REFUSED: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();
        REFUSED.get_or_init(Default::default)
    }
    pub fn refuse_heal(store: &Path, refused: bool) {
        let mut stores = refused_heals().lock().unwrap();
        if refused {
            stores.insert(store.to_path_buf());
        } else {
            stores.remove(store);
        }
    }
    pub const REFUSED_HEALED_TIP: &str = "920cd1ed19ae0000000000000000000000000000";
    const REFUSED_HEALED_TREE: &str = "b93db1c10000000000000000000000000000000f";
    pub(super) fn substituted_heal_refusal(
        store: &Path,
        coordinate: &cairn_core_base::jj::AdvanceCoordinate,
        computed: Result<
            cairn_core_base::jj::BranchAdvanceCandidate,
            cairn_core_base::jj::AdvanceComputeError,
        >,
    ) -> Result<cairn_core_base::jj::BranchAdvanceCandidate, cairn_core_base::jj::AdvanceComputeError>
    {
        let candidate = match computed {
            Ok(candidate)
                if candidate.head() != coordinate.head
                    && refused_heals().lock().unwrap().contains(store) =>
            {
                candidate
            }
            other => return other,
        };
        let refusal = cairn_core_base::jj::HealRefusal {
            guard: cairn_core_base::jj::HealGuard::TipTreeChanged,
            pre_heal_tip: candidate.head(),
            pre_heal_tree: candidate.tree().unwrap(),
            healed_tip: Some(REFUSED_HEALED_TIP.to_string()),
            healed_tree: Some(REFUSED_HEALED_TREE.to_string()),
            paths: vec!["shared.rs".to_string()],
        };
        let bin = cairn_core_base::jj::tests::jj_bin()
            .expect("a heal refusal is substituted only under jj");
        let fork = cairn_core_base::jj::merge_bases(
            &cairn_core_base::jj::environment(&bin, store),
            store,
            &coordinate.head,
            &coordinate.base,
        )
        .ok()
        .and_then(|bases| bases.into_iter().next());
        let mut diagnostic = cairn_core_base::jj::ConflictDiagnostic::heal_refused(refusal);
        diagnostic.base = fork;
        diagnostic.ours = Some(coordinate.head.clone());
        diagnostic.theirs = Some(coordinate.base.clone());
        Err(cairn_core_base::jj::AdvanceComputeError::HealRefused(
            Box::new(diagnostic),
        ))
    }

    pub fn patch_compare_budgets() -> &'static Mutex<HashMap<PathBuf, Duration>> {
        static BUDGETS: OnceLock<Mutex<HashMap<PathBuf, Duration>>> = OnceLock::new();
        BUDGETS.get_or_init(Default::default)
    }
    pub(super) fn patch_compare_budget(store: &Path) -> Option<Duration> {
        patch_compare_budgets().lock().unwrap().remove(store)
    }

    pub fn observe_replay(store: &Path, observation: ReplayAdmissionObservation) {
        if let Some(observations) = replay_observations().lock().unwrap().get_mut(store) {
            observations.push(observation);
        }
    }
    pub fn trace_replay(store: &Path) {
        replay_observations()
            .lock()
            .unwrap()
            .insert(store.to_path_buf(), Vec::new());
    }
    pub fn replay_trace(store: &Path) -> Vec<ReplayAdmissionObservation> {
        replay_observations()
            .lock()
            .unwrap()
            .get(store)
            .cloned()
            .unwrap_or_default()
    }
    fn replay_allowances() -> &'static Mutex<HashMap<PathBuf, (Duration, Duration)>> {
        static ALLOWANCES: OnceLock<Mutex<HashMap<PathBuf, (Duration, Duration)>>> =
            OnceLock::new();
        ALLOWANCES.get_or_init(Default::default)
    }
    pub struct ReplayAllowances(PathBuf);
    impl ReplayAllowances {
        pub fn new(store: &Path, guard: Duration, compute: Duration) -> Self {
            assert!(replay_allowances()
                .lock()
                .unwrap()
                .insert(store.to_path_buf(), (guard, compute))
                .is_none());
            Self(store.to_path_buf())
        }
    }
    impl Drop for ReplayAllowances {
        fn drop(&mut self) {
            replay_allowances().lock().unwrap().remove(&self.0);
        }
    }
    pub(super) fn replay_allowance(store: &Path, actual: Duration, compute: bool) -> Duration {
        replay_allowances()
            .lock()
            .unwrap()
            .get(store)
            .map(|&(guard, capture)| if compute { capture } else { guard })
            .unwrap_or(actual)
    }

    #[doc(hidden)]
    #[macro_export]
    macro_rules! preparation_harness_or_skip {
        ($name:expr) => {{
            let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
                return;
            };
            $crate::internal::orchestrator::base_advance::preparation::testing::harness(&bin, $name)
                .await
        }};
    }
}
