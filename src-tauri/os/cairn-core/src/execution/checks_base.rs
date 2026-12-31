use std::collections::HashMap;
use std::path::Path;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use cairn_checks::base_attribution::tests;
use cairn_checks::base_attribution::{self, AttributionHost};
#[doc(hidden)]
pub use cairn_checks::base_attribution::{
    attribute_on_chain, complete_red_failures, failing_outcome_tests, failing_tests,
    known_signature, partition, AttributionLine, BaseAt, BaseAttribution, BaseRow, BranchFailure,
    ElsewhereAtBase, FailingDifferently, JobCoords, Ledger, LineKind, MainRow, OtherJobFailure,
    RateOnMain,
};
use cairn_checks::corroboration::ExecutorNames;
use cairn_core_base::storage::LocalDb;

use crate::config::project_settings::CheckCommand;
use crate::execution::cache::CheckResultCacheEntry;
use crate::execution::checks::load_checks_contract_at_commit_detailed;
use crate::orchestrator::Orchestrator;
use cairn_checks::outcome::CheckOutcome;

fn attribution_host<'a>(orch: &'a Orchestrator, names: ExecutorNames<'a>) -> AttributionHost<'a> {
    AttributionHost {
        jj_binary_path: &orch.jj_binary_path,
        config_dir: &orch.config_dir,
        names,
    }
}

async fn base_checks(
    orch: &Orchestrator,
    db: &LocalDb,
    coords: &JobCoords,
    base: &str,
) -> Option<HashMap<String, CheckCommand>> {
    load_checks_contract_at_commit_detailed(
        db,
        &orch.config_dir,
        &coords.project_id,
        Path::new(&coords.repository_path),
        base,
    )
    .await
    .map_err(|error| log::debug!("base attribution: checks contract at {base}: {error:?}"))
    .ok()
    .map(|loaded| loaded.contract.checks)
}

pub(crate) async fn attribute_lanes<'a>(
    orch: &Orchestrator,
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    base: &str,
    rows: impl IntoIterator<Item = &'a CheckResultCacheEntry>,
) -> HashMap<String, BaseAttribution> {
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let host = attribution_host(orch, &names);
    let checks = base_checks(orch, db, coords, base);
    base_attribution::attribute_lanes(host, checks, db, coords, job_id, base, rows).await
}

pub(crate) async fn attribute_outcomes(
    orch: &Orchestrator,
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    base: &str,
    outcomes: &[CheckOutcome],
) -> HashMap<String, BaseAttribution> {
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let host = attribution_host(orch, &names);
    let checks = base_checks(orch, db, coords, base);
    base_attribution::attribute_outcomes(host, checks, db, coords, job_id, base, outcomes).await
}
