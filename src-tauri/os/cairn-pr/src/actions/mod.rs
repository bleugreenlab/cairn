//! Host-agnostic PR lifecycle actions (merge / close / refresh), keyed by
//! `job_id`.
//!
//! The node-level `/pr` artifact URI resolves to a job; a `merge_requests` row
//! linked to that job *is* the PR. These functions are the single
//! implementation of merge/close/refresh, called both from the desktop Tauri
//! commands (via the action_run -> job_id indirection) and directly from the
//! `write` dispatcher when a driver patches the `/pr` artifact with a reserved
//! `action` key.

mod child_landing;
#[cfg(test)]
mod context_tests;
pub mod create_pr;
mod default_landing;
pub mod forge_wait;
mod human_approval;
mod landing_record;
mod merge;
mod merge_lanes;
mod merge_queue_ingress;
pub mod merge_queue_outcomes;
pub(crate) use cairn_core::merge_requests::merge_metrics;
mod pin_bump;
mod readiness;
pub mod refresh;
pub mod resolution;
#[cfg(test)]
mod store_merge;

#[cfg(any(test, feature = "test-utils"))]
pub mod seal_tests;
#[cfg(test)]
mod test_support;

pub use cairn_core::merge_requests::conflict::{
    conflict_recovery_hint, format_conflicted_commits, immutable_store_read,
    source_conflict_report, unknown_conflict_note, SourceConflicts, StoreView,
};
pub use cairn_core::merge_requests::context::{
    query_mr_context_for_job, resolve_merge_mr_context_for_job, resolve_mr_context_for_job,
    try_resolve_mr_context_for_job, MergeMrContext, MrContext, PrNodeResolution,
};
#[cfg(feature = "test-utils")]
pub use create_pr::prose_edit_seam;
pub use create_pr::{
    complete_deferred_pr_sync, ensure_pr_artifact_writable, publish_pr_branch_for_job,
    sync_create_pr_artifact_for_job, DeferredPrSync, DeferredPrSyncOutcome, GatedAct, PrGate,
    PublishedBranch, DEFERRED_PR_SYNC_PENDING,
};
pub use default_landing::reconcile_approved_merges;

pub use landing_record::{
    reconcile_pending_landings, settle_github_after_landing, GitHubSettlement, LandingRecovery,
};
pub use merge::{
    merge_pr_for_job, merge_pr_for_job_preserving_run, merge_pr_for_operator,
    parse_merge_precondition, reconcile_after_merge, MergePrecondition, MergeReply,
};
pub use readiness::{landing_readiness, LandingReadiness};
pub use refresh::{refresh_pr_for_job, refresh_pr_for_job_live, render_live_pr_section};
pub use resolution::{
    advance_producing_execution_after_pr_resolution, latest_resolution_attribution,
    resolution_actor_label, resolve_pr_node, Landed, PrResolutionAttribution,
};
#[cfg(test)]
pub(crate) use resolution::{resolve_pr_node_landed, resolve_pr_node_landed_judged};
