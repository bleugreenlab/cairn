use crate::conditions::ConditionVerdict;
use crate::models::Job;

pub use cairn_domain::WakeCause;

#[derive(Debug, Clone)]
pub struct EffectContext {
    pub job_id: Option<String>,
    pub run_id: Option<String>,
    pub execution_id: Option<String>,
    pub source: EffectSource,
}

#[derive(Debug, Clone)]
pub enum EffectSource {
    StepOutcome,
    DagAdvancement,
    CheckpointResult,
    ConditionResult,
}

#[derive(Clone)]
pub enum WorkflowEffect {
    AdvanceDag {
        execution_id: String,
        outbox_entry_id: Option<String>,
    },

    EmitLifecycleMessage {
        job_id: String,
        run_id: Option<String>,
        event: JobEvent,
    },

    StoreConditionEvaluation {
        execution_id: String,
        node_id: String,
        verdict: ConditionVerdict,
    },

    ApplyCheckpointApproval {
        job_id: String,
    },

    BlockCheckpointJob {
        job_id: String,
    },

    MarkJobFailed {
        job_id: String,
        error: String,
    },

    MarkActionRunFailed {
        action_run_id: String,
        execution_id: String,
        error: String,
    },

    StartAgentJobs {
        jobs: Vec<Job>,
        cause: WakeCause,
    },

    ExecuteAction {
        action_run_id: String,
        execution_id: String,
        node_id: String,
        ctx: EffectContext,
    },

    RunCheckpointCommand {
        job_id: String,
        node_name: String,
        command: String,
        cached_pass: bool,
        ctx: EffectContext,
    },

    EvaluateCondition {
        execution_id: String,
        node_id: String,
        node_name: String,
        ctx: EffectContext,
    },
}

impl WorkflowEffect {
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

pub enum EffectResult {
    CheckpointComplete {
        job_id: String,
        passed: bool,
        error: Option<String>,
    },

    ConditionEvaluated {
        execution_id: String,
        node_id: String,
        verdict: ConditionVerdict,
    },

    WorktreeFailed {
        job_id: String,
        error: String,
    },

    ActionComplete {
        execution_id: String,
    },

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
    Blocked { reason: Option<String> },
}
