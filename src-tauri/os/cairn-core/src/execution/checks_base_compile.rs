mod advisory;
#[doc(hidden)]
pub use cairn_checks::compile_hold::evaluator;

#[doc(hidden)]
pub use advisory::launch_advisory;
pub(crate) use advisory::run_advisory;
pub mod review;
#[doc(hidden)]
pub use cairn_checks::compile_hold_store as store;

pub(crate) use review::{
    attribute_review_compile, lane_compile_proof, recheck_compile_holds, review_compile_proofs,
    ReviewCompileGate,
};

use crate::execution::checks::load_checks_contract_at_commit_detailed;
pub(crate) use cairn_checks::compile_hold::evidence_lanes;
use cairn_checks::contract::CommitChecksContractError;
use cairn_core_base::storage::LocalDb;
use std::collections::BTreeSet;
use std::path::Path;

async fn evidence_lanes_at_commit(
    db: &LocalDb,
    home: &Path,
    project: &str,
    repository: &Path,
    commit: &str,
) -> Result<BTreeSet<String>, CommitChecksContractError> {
    match load_checks_contract_at_commit_detailed(db, home, project, repository, commit).await {
        Ok(loaded) => Ok(evidence_lanes(&loaded.contract.checks)),
        Err(CommitChecksContractError::Missing | CommitChecksContractError::NoChecks) => {
            Ok(BTreeSet::new())
        }
        Err(error) => Err(error),
    }
}
