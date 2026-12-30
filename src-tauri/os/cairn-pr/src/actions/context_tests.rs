use crate::actions::test_support::{migrated_db, seed_merge_request};
use cairn_core_base::merge_requests::context::*;
use cairn_core_base::merge_requests::testing::seed_pr_node_merge_request_for_artifact_job;

#[tokio::test(flavor = "current_thread")]
async fn resolve_merge_context_loads_pr_target_branch() {
    let db = migrated_db().await;
    seed_merge_request(&db, "owner-job", "/repo", "integration").await;

    let ctx = resolve_merge_mr_context_for_job(&db, "owner-job")
        .await
        .unwrap();

    assert_eq!(ctx.target_branch, "integration");
    assert_eq!(ctx.default_branch, "main");
    assert_eq!(ctx.mr.job_id, "owner-job");
}

#[tokio::test(flavor = "current_thread")]
async fn try_resolve_mr_context_from_pr_action_run() {
    let db = migrated_db().await;
    seed_pr_node_merge_request_for_artifact_job(&db).await;

    let ctx = try_resolve_mr_context_for_job(&db, "pr-action-run")
        .await
        .unwrap()
        .expect("the pr action_run resolves its parent-job-owned MR");
    assert_eq!(ctx.mr_id, "mr-pr-node");
    assert_eq!(
        ctx.job_id, "builder-job",
        "resolution walks action_runs.parent_job_id to the builder job"
    );
}
