pub mod holders;
pub mod lifecycle;
pub mod owner;
pub mod placement;
pub mod plane;
pub mod put;
pub mod report;
pub mod snapshot;

#[cfg(test)]
mod sync_tests;

pub use owner::{resolve_scratch, NodeScratch, ResolvedScratch};

use cairn_common::executor_protocol::NodeScratchGrant;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

pub async fn grant_for_run(
    orch: &Orchestrator,
    run_id: Option<&str>,
    job_id: &str,
) -> Result<Option<NodeScratchGrant>, String> {
    let db = match run_id {
        Some(run_id) => cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?,
        None => orch.db.local.clone(),
    };
    Ok(grant_for_job(orch, &db, job_id)
        .await?
        .map(|(grant, _)| grant))
}

pub async fn grant_for_job(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<(NodeScratchGrant, ResolvedScratch)>, String> {
    lifecycle::ensure_subscribed(orch);
    Ok(resolve_scratch(orch, db, job_id)
        .await?
        .map(|resolved| (resolved.scratch.grant(resolved.ceiling_bytes), resolved)))
}
