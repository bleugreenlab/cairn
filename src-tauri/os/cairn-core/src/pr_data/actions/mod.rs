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
mod close;
mod config_preflight;
mod conflict;
pub(crate) mod conflict_probe;
mod context;
pub mod create_pr;
mod default_landing;
pub mod forge_wait;
mod human_approval;
mod landing_record;
mod merge;
mod merge_lanes;
pub(crate) mod merge_metrics;
mod opening;
mod pin_bump;
mod readiness;
pub use opening::resolve_artifact_pr_context;
pub mod refresh;
pub mod resolution;
mod store_merge;

#[cfg(any(test, feature = "test-utils"))]
pub mod seal_tests;
#[cfg(test)]
mod test_support;

pub use close::{assess_close, close_preview, close_reply, CloseRetirement};
pub use conflict::{
    conflict_recovery_hint, format_conflicted_commits, immutable_store_read,
    source_conflict_report, unknown_conflict_note, SourceConflicts, StoreView,
};
pub(crate) use context::UpstreamSyncLanding;
pub use context::{
    query_mr_context_for_job, resolve_merge_mr_context_for_job, resolve_mr_context_for_job,
    try_resolve_mr_context_for_job, MergeMrContext, MrContext, PrNodeResolution,
};
#[cfg(feature = "test-utils")]
pub use create_pr::prose_edit_seam;
pub use create_pr::{
    complete_deferred_pr_sync, ensure_pr_artifact_writable, publish_pr_branch_for_job,
    sync_create_pr_artifact_for_job, DeferredPrSync, DeferredPrSyncOutcome, GatedAct, PrGate,
    DEFERRED_PR_SYNC_PENDING,
};
pub use default_landing::reconcile_approved_merges;
pub(crate) use default_landing::{
    comment_on_issue, discard_request_branch, discard_sync_branch, insert_allocations,
    land_request_commit, land_upstream_sync, retire_request_branch, seal_request_edits,
    seal_request_head, RequestCheckout, RequestLandingError, SyncShape,
};
pub use landing_record::{
    reconcile_pending_landings, settle_github_after_landing, GitHubSettlement, LandingRecovery,
};
pub(crate) use landing_record::{
    recorded_node_landing_range, LandingHistoryCache, NodeLanding, NodeLandingRange,
};
pub(crate) use landing_record::{request_publication_pending, sync_publication_pending};
pub(crate) use merge::merge_response_run;
pub use merge::{
    merge_pr_for_job, merge_pr_for_job_preserving_run, merge_pr_for_operator,
    parse_merge_precondition, reconcile_after_merge, CheckoutReconciliation, LandedRange,
    MergePrecondition, MergeReply,
};
pub use readiness::{landing_readiness, LandingReadiness};
pub use refresh::{
    close_pr_for_job, close_pr_with_assessment, refresh_pr_for_job, refresh_pr_for_job_live,
    render_live_pr_section,
};
pub use resolution::{
    advance_producing_execution_after_pr_resolution, latest_resolution_attribution,
    resolution_actor_label, resolve_pr_node, Landed, PrResolutionAttribution,
};
#[cfg(test)]
pub(crate) use resolution::{resolve_pr_node_landed, resolve_pr_node_landed_judged};
