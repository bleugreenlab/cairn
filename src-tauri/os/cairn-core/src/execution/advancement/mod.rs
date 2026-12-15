//! Application entry points for the durable engine in `cairn-workflow`.
//!
//! Host-dependent operations construct a `WorkflowRuntime`; database-only
//! operations are re-exported directly from the engine.

use crate::models::{Job, JobStatus};
use crate::orchestrator::Orchestrator;

mod actions;
mod recompute;
mod turnless_calls;
pub use actions::{
    advance_execution_with_actions, block_job, mark_job_failed, rearm_failed_pr_actions,
    reevaluable_condition, reevaluate_condition, replay_pr_publish, rerun_checkpoint_job,
    retry_pr_publish, validate_pr_publish_retry,
};
pub(crate) use actions::{settle_advance, settle_advance_chain};
pub(crate) use cairn_workflow::advancement::{
    create_jobs_for_execution, create_jobs_for_execution_conn, issue_settled, run_advancement_db,
};
pub use cairn_workflow::advancement::{
    create_jobs_for_new_nodes, find_ready_action_nodes, find_ready_condition_nodes,
    is_action_node_ready, recompute_execution_jobs_conn, recompute_job_status_conn,
    reconcile_removed_nodes, restart_node, JobStatusChange, RecomputeOutcome,
    RemovedNodesReconcile, RestartNodeOutcome,
};
#[cfg(any(test, feature = "test-utils"))]
pub use recompute::warm_provider_run_testing;
pub use recompute::{
    heal_parked_parents, heal_stuck_delegated_children, recompute_execution_jobs, recompute_job,
    reduce_delegated_child_job, settle_stranded_jobs,
};
pub(crate) use turnless_calls::sweep_turnless_calls;
