//! Typed effects produced by the workflow transition layer.
//!
//! State transition functions (`apply_step_outcome`, `reduce_dag`) produce
//! `Vec<WorkflowEffect>` instead of executing side effects inline. An effect
//! loop in `run.rs` handles workflow effects directly and dispatches
//! external operations to a `WorkflowHost` trait implementation.

use crate::conditions::ConditionVerdict;
use crate::models::Job;

pub use cairn_domain::WakeCause;

/// Shared context carried by effects for debugging and correlation.
#[derive(Debug, Clone)]
pub struct EffectContext {
    pub job_id: Option<String>,
    pub run_id: Option<String>,
    pub execution_id: Option<String>,
    pub source: EffectSource,
}

/// Where an effect originated.
#[derive(Debug, Clone)]
pub enum EffectSource {
    /// From `apply_step_outcome`
    StepOutcome,
    /// From `reduce_dag`
    DagAdvancement,
    /// From `reduce_effect_result` after checkpoint
    CheckpointResult,
    /// From `reduce_effect_result` after condition eval
    ConditionResult,
}

/// Effects produced by the workflow transition layer.
///
/// The engine sequences every effect. Its host supplies workload execution,
/// completion calls, repository access, and application publication.
#[derive(Clone)]
pub enum WorkflowEffect {
    // ── Workflow effects (handled by the effect loop) ──────────────────────
    /// Advance the DAG for an execution.
    /// The effect loop calls `reduce_dag` directly — this never reaches the host.
    AdvanceDag {
        execution_id: String,
        /// If this effect was persisted in the outbox, the specific entry ID.
        /// Used for precise row-level acknowledgement after processing.
        /// `None` for follow-on effects produced by `reduce_dag` / `reduce_effect_result`.
        outbox_entry_id: Option<String>,
    },

    /// Emit a lifecycle system message (job completed/failed/blocked).
    EmitLifecycleMessage {
        job_id: String,
        run_id: Option<String>,
        event: JobEvent,
    },

    /// Store a condition evaluation row; advance only if it routed.
    StoreConditionEvaluation {
        execution_id: String,
        node_id: String,
        verdict: ConditionVerdict,
    },

    /// Apply checkpoint approval (DB transition + follow-on effects).
    ApplyCheckpointApproval { job_id: String },

    /// Block a checkpoint job after its command failed: seed an unconfirmed
    /// checkpoint artifact and recompute so the projection derives Blocked (a
    /// resumable halt). Replaces the former DAG-level rejection path.
    BlockCheckpointJob { job_id: String },

    /// Mark a job as failed (transition + error event).
    MarkJobFailed { job_id: String, error: String },

    /// Mark an action run as failed.
    MarkActionRunFailed {
        action_run_id: String,
        /// Keys the effect to its execution's lane, so a failure delivered
        /// through the queue settles before the advance that follows it.
        execution_id: String,
        error: String,
    },

    // ── Effects requiring external work ─────────────────────────────
    /// Start ready agent jobs from their durable branch coordinates.
    StartAgentJobs { jobs: Vec<Job>, cause: WakeCause },

    /// Execute an action node (built-in or shell command).
    ExecuteAction {
        action_run_id: String,
        execution_id: String,
        node_id: String,
        ctx: EffectContext,
    },

    /// Run a programmatic checkpoint command.
    RunCheckpointCommand {
        job_id: String,
        node_name: String,
        command: String,
        cached_pass: bool,
        ctx: EffectContext,
    },

    /// Evaluate a condition or decision node. The node's definition is read
    /// from the execution snapshot when the effect runs.
    EvaluateCondition {
        execution_id: String,
        node_id: String,
        node_name: String,
        ctx: EffectContext,
    },
}

impl WorkflowEffect {
    /// The variant's name, as the `effect_loop` profiler span attributes time to.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::AdvanceDag { .. } => "AdvanceDag",
            Self::EmitLifecycleMessage { .. } => "EmitLifecycleMessage",
            Self::StoreConditionEvaluation { .. } => "StoreConditionEvaluation",
            Self::ApplyCheckpointApproval { .. } => "ApplyCheckpointApproval",
            Self::BlockCheckpointJob { .. } => "BlockCheckpointJob",
            Self::MarkJobFailed { .. } => "MarkJobFailed",
            Self::MarkActionRunFailed { .. } => "MarkActionRunFailed",
            Self::StartAgentJobs { .. } => "StartAgentJobs",
            Self::ExecuteAction { .. } => "ExecuteAction",
            Self::RunCheckpointCommand { .. } => "RunCheckpointCommand",
            Self::EvaluateCondition { .. } => "EvaluateCondition",
        }
    }

    /// Execution lane for a root effect. Job-keyed effects currently occur only
    /// as follow-ons; the shared serial unkeyed lane is a totality fallback,
    /// not a live dispatch path.
    pub fn execution_key(&self) -> Option<&str> {
        match self {
            Self::AdvanceDag { execution_id, .. }
            | Self::ExecuteAction { execution_id, .. }
            | Self::MarkActionRunFailed { execution_id, .. }
            | Self::EvaluateCondition { execution_id, .. }
            | Self::StoreConditionEvaluation { execution_id, .. } => Some(execution_id),
            Self::RunCheckpointCommand { ctx, .. } => ctx.execution_id.as_deref(),
            Self::StartAgentJobs { .. }
            | Self::EmitLifecycleMessage { .. }
            | Self::ApplyCheckpointApproval { .. }
            | Self::BlockCheckpointJob { .. }
            | Self::MarkJobFailed { .. } => None,
        }
    }
}

/// Results from effect execution that feed back into the workflow reducer.
pub enum EffectResult {
    /// Checkpoint command completed.
    CheckpointComplete {
        job_id: String,
        passed: bool,
        error: Option<String>,
    },

    /// Condition evaluated, routed or blocked.
    ConditionEvaluated {
        execution_id: String,
        node_id: String,
        verdict: ConditionVerdict,
    },

    /// Worktree creation failed.
    WorktreeFailed { job_id: String, error: String },

    /// Action completed successfully.
    ActionComplete { execution_id: String },

    /// Action failed.
    ActionFailed {
        action_run_id: String,
        execution_id: String,
        error: String,
    },
}

impl std::fmt::Debug for WorkflowEffect {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AdvanceDag { execution_id, .. } => f
                .debug_struct("AdvanceDag")
                .field("execution_id", execution_id)
                .finish(),
            Self::EmitLifecycleMessage { job_id, .. } => f
                .debug_struct("EmitLifecycleMessage")
                .field("job_id", job_id)
                .finish(),
            Self::StoreConditionEvaluation {
                execution_id,
                node_id,
                ..
            } => f
                .debug_struct("StoreConditionEvaluation")
                .field("execution_id", execution_id)
                .field("node_id", node_id)
                .finish(),
            Self::ApplyCheckpointApproval { job_id } => f
                .debug_struct("ApplyCheckpointApproval")
                .field("job_id", job_id)
                .finish(),
            Self::BlockCheckpointJob { job_id } => f
                .debug_struct("BlockCheckpointJob")
                .field("job_id", job_id)
                .finish(),
            Self::MarkJobFailed { job_id, .. } => f
                .debug_struct("MarkJobFailed")
                .field("job_id", job_id)
                .finish(),
            Self::MarkActionRunFailed { action_run_id, .. } => f
                .debug_struct("MarkActionRunFailed")
                .field("action_run_id", action_run_id)
                .finish(),
            Self::StartAgentJobs { jobs, .. } => f
                .debug_struct("StartAgentJobs")
                .field("count", &jobs.len())
                .finish(),
            Self::ExecuteAction {
                action_run_id,
                execution_id,
                ..
            } => f
                .debug_struct("ExecuteAction")
                .field("action_run_id", action_run_id)
                .field("execution_id", execution_id)
                .finish(),
            Self::RunCheckpointCommand {
                job_id, node_name, ..
            } => f
                .debug_struct("RunCheckpointCommand")
                .field("job_id", job_id)
                .field("node_name", node_name)
                .finish(),
            Self::EvaluateCondition {
                execution_id,
                node_name,
                ..
            } => f
                .debug_struct("EvaluateCondition")
                .field("execution_id", execution_id)
                .field("node_name", node_name)
                .finish(),
        }
    }
}

impl std::fmt::Debug for EffectResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CheckpointComplete { job_id, passed, .. } => f
                .debug_struct("CheckpointComplete")
                .field("job_id", job_id)
                .field("passed", passed)
                .finish(),
            Self::ConditionEvaluated {
                execution_id,
                node_id,
                verdict,
            } => f
                .debug_struct("ConditionEvaluated")
                .field("execution_id", execution_id)
                .field("node_id", node_id)
                .field("verdict", verdict)
                .finish(),
            Self::WorktreeFailed { job_id, .. } => f
                .debug_struct("WorktreeFailed")
                .field("job_id", job_id)
                .finish(),
            Self::ActionComplete { execution_id } => f
                .debug_struct("ActionComplete")
                .field("execution_id", execution_id)
                .finish(),
            Self::ActionFailed {
                action_run_id,
                execution_id,
                ..
            } => f
                .debug_struct("ActionFailed")
                .field("action_run_id", action_run_id)
                .field("execution_id", execution_id)
                .finish(),
        }
    }
}

#[derive(Clone)]
pub enum JobEvent {
    Started,
    Completed,
    Failed,
    /// Blocked. `reason` names a specific cause (e.g. missing required output);
    /// None falls back to the generic "waiting for approval" message.
    Blocked {
        reason: Option<String>,
    },
}
