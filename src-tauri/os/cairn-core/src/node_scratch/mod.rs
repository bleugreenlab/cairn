//! The portable node scratch (cairn/5253, tenet #1258).
//!
//! Every node owns one scratch: a thread, an issue node, and the sub-agent
//! tasks beneath it, which share their parent's. It is the node's `$TMPDIR` on
//! whatever machine its work lands, and it lives until the node closes.
//!
//! - [`owner`] resolves a job to its scratch and keeps the authority rows:
//!   `node_scratches.head_commit` is what the scratch holds, advanced by
//!   compare-and-swap, and `node_scratch_replicas` records which machines hold a
//!   copy and how current it is.
//! - [`cairn_core_base::node_scratch::store`] is the content: an isolated bare Git store per scratch on this
//!   runner, whose one ref is derived from the row.
//! - [`merge`] folds a write-back into the head path by path.
//! - [`plane`] serves the object channel's `scratch/*` routes every machine
//!   syncs through.
//! - [`put`] lands files the runner itself makes (a host door's output) as a
//!   write-back would.
//! - [`lifecycle`] deletes a scratch everywhere when its node closes.

pub mod holders;
pub mod lifecycle;
pub mod owner;
pub mod placement;
pub mod plane;
pub mod put;
pub mod report;

#[cfg(test)]
mod sync_tests;

pub use owner::{resolve_scratch, NodeScratch, ResolvedScratch};

use cairn_common::executor_protocol::NodeScratchGrant;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

/// The grant a run's job's work carries, resolved through the database the run
/// routes to, or the runner's own when there is no run.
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

/// The grant a job's work carries, through the database its run routes to.
/// Only jobs that belong to no node use a private `$TMPDIR`. A node whose
/// scratch cannot be opened cannot run against a substitute.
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
