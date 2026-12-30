pub use super::testing::*;
use super::*;
use crate::check_parsers::CheckPhases;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::storage::check_request_payloads;
use cairn_db::turso::{params, Value};
use std::sync::Arc;

mod aliases;
mod attachment;
mod head;
mod infra;
mod infra_death;
mod infra_escalation;
mod job_head;
mod lanes;
mod observation_read;
mod observation_write;
mod plans;
mod provenance;
mod reuse;
mod rows;

fn get_exact_reusable_check_result(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    environment: &str,
    result_schema_version: i64,
) -> Result<Option<CheckResultCacheEntry>, String> {
    get_reusable_check_result(
        db,
        ReusableCheckLookup {
            governing_revision: &ConfigRevision::InTreeCommit("test".into()),
            project_id,
            check_name,
            input_hash,
            verdict_platforms: &["linux".into()],
            executor_ids: None,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: environment,
            result_schema_version,
        },
    )
    .map(|result| result.map(|result| result.entry))
}

fn get_reusable_check_observation_id(
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    input_hash: &str,
    environment: &str,
    result_schema_version: i64,
) -> Result<Option<String>, String> {
    get_reusable_check_result(
        db,
        ReusableCheckLookup {
            governing_revision: &ConfigRevision::InTreeCommit("test".into()),
            project_id,
            check_name,
            input_hash,
            verdict_platforms: &["linux".into()],
            executor_ids: None,
            check_semantics_id: cairn_checkenv::check_semantics_identity(),
            verdict_environment_hash: environment,
            result_schema_version,
        },
    )
    .map(|result| result.map(|result| result.source_observation_id))
}

async fn streak_of(db: &Arc<LocalDb>, hash: &str, check_name: &str) -> i64 {
    list_check_results(db.clone(), "project-a", hash)
        .unwrap()
        .into_iter()
        .find(|row| row.check_name == check_name)
        .expect("the triple must have a stored row")
        .infra_failure_streak
}
fn suppressed(db: &Arc<LocalDb>, check_name: &str, input_hash: &str) -> bool {
    get_suppressed_check_result(
        db.clone(),
        "project-a",
        check_name,
        input_hash,
        &InfraScopes::head_only("job-test", "commit-test"),
    )
    .unwrap()
    .is_some()
}
fn evaluate_infra_failure(db: &Arc<LocalDb>, check_name: &str, input_hash: &str) -> bool {
    match claim_check_execution(
        db.clone(),
        "project-a",
        check_name,
        input_hash,
        &InfraScopes::head_only("job-test", "commit-test"),
    )
    .unwrap()
    {
        CheckExecutionClaim::Suppressed(_) => false,
        CheckExecutionClaim::Clear { .. } => {
            store_check_result(
                db.clone(),
                failing_result("project-a", input_hash, check_name, Some("infrastructure")),
            )
            .unwrap();
            true
        }
    }
}
fn drive_to_bound(db: &Arc<LocalDb>, check_name: &str, input_hash: &str) {
    drive_scope_to_bound(db, check_name, input_hash, "job-test", "commit-test");
}
fn drive_scope_to_bound(
    db: &Arc<LocalDb>,
    check_name: &str,
    input_hash: &str,
    job_id: &str,
    commit_sha: &str,
) {
    for _ in 1..=OBSERVED_INFRA_FAILURE_BOUND {
        assert!(matches!(
            claim_check_execution(
                db.clone(),
                "project-a",
                check_name,
                input_hash,
                &InfraScopes::head_only(job_id, commit_sha),
            )
            .unwrap(),
            CheckExecutionClaim::Clear { .. }
        ));
        let mut failure =
            failing_result("project-a", input_hash, check_name, Some("infrastructure"));
        failure.environment_fingerprint = infra_suppression_scope(job_id, commit_sha);
        store_check_result(db.clone(), failure).unwrap();
    }
}
