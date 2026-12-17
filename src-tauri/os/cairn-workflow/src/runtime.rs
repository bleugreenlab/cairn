//! Host resources used by the durable workflow engine.

use crate::{
    advancement::RecomputeOutcome,
    conditions::ExecutedCheckpoint,
    effects::types::{EffectResult, JobEvent, WorkflowEffect},
    models::ConditionOutcome,
    storage::LocalDb,
};
use cairn_platform::services::emitter::EventEmitter;
use std::{collections::HashSet, path::Path, sync::Arc};

/// A boxed, sendable future borrowing for `'a`: the object-safe return of an async trait method.
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

/// The entity whose durable state determines the database for an operation.
pub enum WorkflowOwner<'a> {
    Execution(&'a str),
    Job(&'a str),
    ActionRun(&'a str),
    Issue(&'a str),
}

/// External work requested by the engine. Durable workflow mutations never
/// cross this interface.
#[derive(Debug)]
pub enum Workload {
    AgentJobs {
        jobs: Vec<crate::models::Job>,
        cause: crate::effects::types::WakeCause,
    },
    Action {
        action_run_id: String,
        execution_id: String,
        node_id: String,
        ctx: crate::effects::types::EffectContext,
        /// Preloaded before the dispatch claim, so host execution needs no fallible preflight.
        node: Box<crate::models::RecipeNode>,
    },
}

/// A decision node asking the host to answer its questions.
///
/// The host owns offer selection and the `decide` call; the engine routes on
/// the typed answers it returns.
#[derive(Debug, Clone, PartialEq)]
pub struct DecisionRequest {
    pub execution_id: String,
    pub node_id: String,
    pub node_name: String,
    /// The node's questions, authored model, and thresholds.
    pub decision: crate::models::decision::DecisionNode,
    /// The text every question is asked about: the upstream artifact
    /// context, serialized as pretty JSON.
    pub input: String,
}

/// How a parent parked on a delegated child that just settled is told so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentResume {
    /// The child's own facts settled it: deliver its result as it stands.
    Live,
    /// A boot repair settled a child that finished earlier: lead with a
    /// delayed-delivery notice, and push nothing to a spawner that never parked.
    Repair,
}

/// Application operations supplied to the workflow engine.
///
/// Implementations route entity IDs, run external workloads and publish workflow
/// facts to the rest of the application. Workflow mutation and effect sequencing
/// remain in this crate.
pub trait WorkflowHost: Send + Sync {
    fn database(&self, owner: WorkflowOwner<'_>) -> Result<Arc<LocalDb>, String>;
    fn databases<'a>(&'a self) -> BoxFuture<'a, Vec<Arc<LocalDb>>>;
    fn claimed_launch_job_ids(&self) -> HashSet<String>;
    fn resolve_coordinate(&self, repository: &Path, branch: &str) -> Result<String, String>;
    /// Resolves the project default a minted job falls back to, through the
    /// configuration source the project selects.
    fn project_default_branches(&self) -> Arc<dyn crate::advancement::ProjectDefaultBranches>;
    /// Pin the selected project library view for one delegation expansion.
    /// The host resolves the owning source; the workflow never infers it from a checkout.
    fn project_library_roots(
        &self,
        db: &LocalDb,
        project_id: &str,
    ) -> Result<cairn_config::library::LibraryRoots, String>;

    fn job_head(&self, job_id: &str) -> Result<String, String>;
    /// The revision a PR action would publish (its handoff artifact version,
    /// branch and logical head). Resolving the head is a jj call, so this is
    /// async: no workflow path holds a runtime worker or the execution
    /// snapshot guard while it answers.
    fn pr_publish_input_revision<'a>(
        &'a self,
        action_run_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, String>>;
    /// Answer a decision node's questions. A refused question is an answer,
    /// not an error; an error means nothing answered (no decision-capable
    /// offer, or the provider failed), and blocks the node with that text.
    fn decide<'a>(
        &'a self,
        request: DecisionRequest,
    ) -> BoxFuture<'a, Result<crate::models::decision::Decision, String>>;
    fn lifecycle_message(&self, job_id: &str, run_id: Option<&str>, event: JobEvent);
    fn projection_changed(&self, execution_id: &str, outcome: &RecomputeOutcome);
    /// `execution_id` was swept, whether or not any job's status moved: the
    /// execution's own status may have changed (a non-job branch finishing
    /// last completes it with no job edge). The default does nothing.
    fn execution_swept(&self, _execution_id: &str) {}
    /// `action_run_id`'s status, now committed, left `pending`/`running`. A
    /// transient action run holds its issue unsettled, so its stopping can be
    /// the moment the issue becomes reviewable.
    fn action_run_stopped(&self, action_run_id: &str);
    /// A condition evaluation row was stored, routed or blocked, and the
    /// owning issue (if any) re-projected.
    fn condition_evaluated(
        &self,
        execution_id: &str,
        node_id: &str,
        issue_id: Option<&str>,
        outcome: ConditionOutcome,
    );
    fn continue_job(&self, job_id: &str, message: &str) -> Result<(), String>;
    /// Wake the parent parked on `job_id`, if it is a delegated child whose
    /// batch is now terminal. Self-gating and delivered at most once.
    fn resume_parent(&self, job_id: &str, mode: ParentResume) -> Result<(), String>;
    fn run_error(&self, run_id: &str, error: &str);
    fn checkpoint<'a>(
        &'a self,
        job_id: &'a str,
        node_name: &'a str,
        command: &'a str,
    ) -> BoxFuture<'a, Result<ExecutedCheckpoint, String>>;
    /// Actions arrive after their durable dispatch claim and with preflight
    /// complete. Return execution failures as `ActionFailed`, not `Err`: an
    /// error must not strand that claim or follow an external side effect.
    /// Agent handover errors instead return claimed jobs to host settlement.
    fn execute<'a>(
        &'a self,
        workload: Workload,
    ) -> BoxFuture<'a, Result<Option<EffectResult>, String>>;
    /// Exclude every other writer of `execution_id`'s snapshot while the DAG is
    /// reduced. The reduction expands delegated packets by rewriting that
    /// snapshot, so a host that also writes packets into it (spawn persistence
    /// and settlement) returns its per-execution lock here. The value is held
    /// for exactly one reduction and dropped before any effect runs.
    fn execution_snapshot_guard<'a>(
        &'a self,
        _execution_id: &'a str,
    ) -> BoxFuture<'a, Box<dyn std::any::Any + Send>> {
        let guard: Box<dyn std::any::Any + Send> = Box::new(());
        Box::pin(std::future::ready(guard))
    }
}

pub const DEFAULT_CHECKPOINT_PERMITS: usize = 16;
pub const DEFAULT_ACTION_PERMITS: usize = 8;
pub const DEFAULT_CONDITION_PERMITS: usize = 8;

/// Shared limits for long external operations, independent of execution lanes.
#[derive(Clone)]
pub struct EffectPermits {
    pub checkpoint: Arc<tokio::sync::Semaphore>,
    pub action: Arc<tokio::sync::Semaphore>,
    pub condition: Arc<tokio::sync::Semaphore>,
}

impl EffectPermits {
    pub fn new(checkpoint: usize, action: usize, condition: usize) -> Self {
        assert!(checkpoint > 0 && action > 0 && condition > 0);
        Self {
            checkpoint: Arc::new(tokio::sync::Semaphore::new(checkpoint)),
            action: Arc::new(tokio::sync::Semaphore::new(action)),
            condition: Arc::new(tokio::sync::Semaphore::new(condition)),
        }
    }
}

impl Default for EffectPermits {
    fn default() -> Self {
        Self::new(
            DEFAULT_CHECKPOINT_PERMITS,
            DEFAULT_ACTION_PERMITS,
            DEFAULT_CONDITION_PERMITS,
        )
    }
}

/// Resources for workflow operations. The private outbox is distinct from each
/// entity's owning database, including when that entity lives in a team replica.
#[derive(Clone)]
pub struct WorkflowRuntime {
    pub(crate) host: Arc<dyn WorkflowHost>,
    pub permits: EffectPermits,
    pub(crate) private_db: Arc<LocalDb>,
    pub(crate) emitter: Arc<dyn EventEmitter>,
    pub(crate) effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
    /// Admission of execution sweeps. Owned by the host, not the runtime,
    /// because hosts build a runtime per call.
    pub(crate) sweeps: Arc<crate::advancement::ExecutionSweeps>,
}

impl WorkflowRuntime {
    pub fn new(
        host: Arc<dyn WorkflowHost>,
        private_db: Arc<LocalDb>,
        emitter: Arc<dyn EventEmitter>,
        effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
        permits: EffectPermits,
        sweeps: Arc<crate::advancement::ExecutionSweeps>,
    ) -> Self {
        Self {
            permits,
            host,
            private_db,
            emitter,
            effect_tx,
            sweeps,
        }
    }

    /// Persist advancement in the private host outbox before notifying the live
    /// worker. The row remains replayable when there is no receiver.
    pub async fn enqueue_advance(&self, execution_id: &str) -> Result<String, String> {
        let id = crate::effects::outbox::insert_pending_with_payload_async(
            &self.private_db,
            "advance_dag",
            execution_id,
            "{}",
        )
        .await
        .map_err(|error| error.to_string())?;
        if let Some(tx) = &self.effect_tx {
            let _ = tx.send(WorkflowEffect::AdvanceDag {
                execution_id: execution_id.to_owned(),
                outbox_entry_id: Some(id.clone()),
            });
        }
        Ok(id)
    }

    pub(crate) fn database(&self, owner: WorkflowOwner<'_>) -> Result<Arc<LocalDb>, String> {
        self.host.database(owner)
    }
}
