use super::*;
pub use cairn_checks::lane_breaker::lane_breaker_sentence;
pub use cairn_checks::render::*;

pub(super) async fn live_node_base(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| {
            log::debug!("node {job_id} write checks: no owning database ({error})");
        })
        .ok()?;
    cairn_core_base::diff::live_job_branch_range(
        &db,
        job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
    )
    .await
    .map_err(|error| {
        log::debug!("node {job_id} write checks: no live base coordinate ({error})");
    })
    .ok()
    .flatten()
    .map(|range| range.base)
}

pub(super) async fn write_check_attributions(
    orch: &Orchestrator,
    job_id: &str,
    results: &[CheckOutcome],
) -> HashMap<String, crate::execution::checks_base::BaseAttribution> {
    use crate::execution::checks_base::{attribute_outcomes, failing_outcome_tests};
    if !results
        .iter()
        .any(|outcome| failing_outcome_tests(outcome).is_some())
    {
        return HashMap::new();
    }
    let Some(base) = live_node_base(orch, job_id).await else {
        return HashMap::new();
    };
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return HashMap::new();
    };
    let coords = match crate::execution::checks_turn_end::resolve_job_coords(&db, job_id).await {
        Ok(Some(coords)) => coords,
        Ok(None) => return HashMap::new(),
        Err(error) => {
            log::debug!("node {job_id} write checks: coordinates unreadable ({error})");
            return HashMap::new();
        }
    };
    attribute_outcomes(orch, &db, &coords, job_id, &base, results).await
}
