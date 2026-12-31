use crate::{
    advancement::RecomputeOutcome,
    conditions::ExecutedCheckpoint,
    effects::types::{EffectResult, JobEvent, WorkflowEffect},
    models::ConditionOutcome,
    storage::LocalDb,
};
use cairn_platform::services::emitter::EventEmitter;
use std::{collections::HashSet, path::Path, sync::Arc};

pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

pub enum WorkflowOwner<'a> {
    Execution(&'a str),
    Job(&'a str),
    ActionRun(&'a str),
    Issue(&'a str),
}

#[derive(Debug)]
pub enum Workload {
    AgentJobs {
        jobs: Vec<crate::models::Job>,
        cause: crate::effects::types::WakeCause,
        credential_prompt_allowed: bool,
    },
    Action {
        action_run_id: String,
        execution_id: String,
        node_id: String,
        ctx: crate::effects::types::EffectContext,
        // WHY: loaded before the dispatch claim, so the host runs the action with no fallible preflight.
        node: Box<crate::models::RecipeNode>,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct DecisionRequest {
    pub execution_id: String,
    pub node_id: String,
    pub node_name: String,
    pub decision: crate::models::decision::DecisionNode,
    pub input: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentResume {
    Live,
    Repair,
}

pub trait WorkflowHost: Send + Sync {
    fn database(&self, owner: WorkflowOwner<'_>) -> Result<Arc<LocalDb>, String>;
    fn databases<'a>(&'a self) -> BoxFuture<'a, Vec<Arc<LocalDb>>>;
    fn claimed_launch_job_ids(&self) -> HashSet<String>;
    fn resolve_coordinate(&self, repository: &Path, branch: &str) -> Result<String, String>;
    fn project_default_branches(&self) -> Arc<dyn crate::advancement::ProjectDefaultBranches>;
    fn project_library_roots(
        &self,
        db: &LocalDb,
        project_id: &str,
    ) -> Result<cairn_config::library::LibraryRoots, String>;

    fn job_head(&self, job_id: &str) -> Result<String, String>;
    fn pr_publish_input_revision<'a>(
        &'a self,
        action_run_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<String>, String>>;
    fn decide<'a>(
        &'a self,
        request: DecisionRequest,
    ) -> BoxFuture<'a, Result<crate::models::decision::Decision, String>>;
    fn lifecycle_message(&self, job_id: &str, run_id: Option<&str>, event: JobEvent);
    fn projection_changed(&self, execution_id: &str, outcome: &RecomputeOutcome);
    fn execution_swept(&self, _execution_id: &str) {}
    fn action_run_stopped(&self, action_run_id: &str);
    fn condition_evaluated(
        &self,
        execution_id: &str,
        node_id: &str,
        issue_id: Option<&str>,
        outcome: ConditionOutcome,
    );
    fn continue_job(&self, job_id: &str, message: &str) -> Result<(), String>;
    fn resume_parent(&self, job_id: &str, mode: ParentResume) -> Result<(), String>;
    fn run_error(&self, run_id: &str, error: &str);
    fn checkpoint<'a>(
        &'a self,
        job_id: &'a str,
        node_name: &'a str,
        command: &'a str,
    ) -> BoxFuture<'a, Result<ExecutedCheckpoint, String>>;
    // WHY: the dispatch claim is already spent, so failures return as `ActionFailed`: a retried
    // `ExecuteAction` finds the claim taken and skips it, leaving the run stuck in `running`.
    fn execute<'a>(
        &'a self,
        workload: Workload,
    ) -> BoxFuture<'a, Result<Option<EffectResult>, String>>;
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

#[derive(Clone)]
pub struct WorkflowRuntime {
    pub(crate) host: Arc<dyn WorkflowHost>,
    pub permits: EffectPermits,
    pub(crate) private_db: Arc<LocalDb>,
    pub(crate) emitter: Arc<dyn EventEmitter>,
    pub(crate) effect_tx: Option<tokio::sync::mpsc::UnboundedSender<WorkflowEffect>>,
    // WHY: hosts build a runtime per call, so the host owns sweep admission and shares it here.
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
