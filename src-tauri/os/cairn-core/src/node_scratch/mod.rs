#[doc(hidden)]
pub mod cas;
mod cas_http;
pub mod holders;
mod legacy;
pub mod lifecycle;
pub mod owner;
pub mod placement;
pub mod plane;
pub mod put;
pub mod report;
pub mod snapshot;

#[cfg(test)]
#[allow(dead_code)]
mod test_sync_fixture;

#[cfg(test)]
use crate as engine;
#[cfg(test)]
use crate::surface_testing::surface_ports as resource_port;

pub use owner::{resolve_scratch, NodeScratch, ResolvedScratch};

use cairn_common::executor_protocol::{
    HeldScratchFailure, NodeScratchGrant, PeerFeature, PeerProtocol,
};

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

pub async fn prepare_grant(
    orch: &Orchestrator,
    grant: &mut NodeScratchGrant,
    peer: PeerProtocol,
    preserve_head: bool,
) -> Result<(), (HeldScratchFailure, String)> {
    let temporary = |error| (HeldScratchFailure::Temporary, error);
    let _held = orch
        .object_plane
        .scratch
        .lock(&grant.scratch_id)
        .lock_owned()
        .await;
    let mut scratch = owner::load(&orch.db.local, &grant.scratch_id)
        .await
        .map_err(|error| temporary(error.to_string()))?
        .filter(|scratch| {
            scratch.closed_at.is_none()
                && cairn_uri::same_home(&scratch.owner_uri, &grant.owner_uri)
        })
        .ok_or_else(|| {
            (
                HeldScratchFailure::Missing,
                "the node scratch no longer exists".into(),
            )
        })?;
    if grant.accepted_snapshot.is_some() {
        if !peer.supports(PeerFeature::AcceptedScratchSnapshots)
            || !grant.require_exact_head
            || grant.manifest_digest.is_none()
        {
            return Err(temporary(
                "the executor cannot supply a pinned accepted scratch".into(),
            ));
        }
        return Ok(());
    }
    if (preserve_head || grant.require_exact_head)
        && (scratch.head_seq != grant.head_seq
            || !scratch.matches_head(
                grant
                    .manifest_digest
                    .as_deref()
                    .or(grant.head_commit.as_deref()),
            ))
    {
        return Err((
            HeldScratchFailure::Changed,
            "the accepted scratch head changed".into(),
        ));
    }
    let legacy_peer = !peer.supports(PeerFeature::ScratchCasSync);
    if scratch.manifest_digest.is_none()
        || (legacy_peer && legacy::needs_projection(orch, &scratch).await)
    {
        let tree = cas::ensure(orch, &mut scratch).await.map_err(temporary)?;
        if legacy_peer {
            legacy::project(orch, &mut scratch, &tree)
                .await
                .map_err(temporary)?;
        }
    }
    let exact = grant.require_exact_head;
    let holder_address = grant.holder_address.take();
    *grant = scratch.grant(grant.ceiling_bytes);
    grant.require_exact_head = exact;
    grant.holder_address = holder_address;
    if legacy_peer {
        grant.manifest_digest = None;
    } else {
        grant.head_commit = None;
    }
    Ok(())
}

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
