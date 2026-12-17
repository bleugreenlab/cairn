//! The writes the facet's read side accepts.
//!
//! Stopping a model session is the node stop reached by another address: the
//! session resolves to its live run, and that run goes through the same
//! `stop_session` a node's `action:"stop"` does, so the turn is interrupted,
//! the session parks warm and resumable, and child runs stop with it.
//!
//! Pausing or resuming the embedding backfill goes through the one control
//! Settings uses (`Orchestrator::set_embedding_backfill_paused`).

use super::super::{build_failure, payload_str};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_models::interface::Models;
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    _request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    if let (CairnResource::ModelsEmbeddings, ChangeMode::Patch) = (resource, item.mode) {
        return backfill(orch, index, item, dry_run).await.map(Some);
    }
    let (CairnResource::ModelsSession { id }, ChangeMode::Patch) = (resource, item.mode) else {
        return Ok(None);
    };
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
    let action = payload_str(payload, "action", &[])
        .ok_or_else(|| build_failure(index, item, "payload.action must be the string \"stop\""))?;
    if action != "stop" {
        return Err(build_failure(
            index,
            item,
            format!("payload.action '{action}' is not supported; stop is the only action a session accepts"),
        ));
    }
    let Some(session) = orch
        .sessions()
        .into_iter()
        .find(|session| session.is_addressed_by(id))
    else {
        return Err(build_failure(
            index,
            item,
            format!("No live session `{id}` on this host. Live sessions are listed at cairn://models/sessions."),
        ));
    };
    let key = session.key().to_string();
    let run_id = session.run_id;
    if dry_run {
        return Ok(Some(format!(
            "Would stop session {key}: interrupt run {run_id}'s active turn and park the session warm (resumable)"
        )));
    }
    cairn_core::internal::orchestrator::lifecycle::stop_session(orch, &run_id)
        .map_err(|error| build_failure(index, item, error))?;
    Ok(Some(format!(
        "Stopped session {key}: interrupted run {run_id}'s active turn and parked the session warm (resumable; cascades to child runs)"
    )))
}

/// `action:"pause"` or `"resume"` on `cairn://models/embeddings`.
async fn backfill(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
) -> ResourceMutationResult<String> {
    let refused = || {
        build_failure(
            index,
            item,
            "payload.action must be \"pause\" or \"resume\": cairn://models/embeddings pauses or resumes the history backfill; change the model with a cairn://settings patch of embeddingModel",
        )
    };
    let payload = item.payload.as_ref().ok_or_else(refused)?;
    let paused = match payload_str(payload, "action", &[]) {
        Some("pause") => true,
        Some("resume") => false,
        _ => return Err(refused()),
    };
    if dry_run {
        return Ok(format!(
            "Would {} the history backfill",
            if paused { "pause" } else { "resume" }
        ));
    }
    let status = orch
        .set_embedding_backfill_paused(paused)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    let progress = status
        .turns
        .map(|turns| format!(" Turns {} / {}.", turns.embedded, turns.eligible))
        .unwrap_or_default();
    Ok(if paused {
        format!("Paused the history backfill: the turn walk over old history and the resource sweep hold where they are; new turns, writes, filings and search queries still embed.{progress} Resume with action:\"resume\".")
    } else {
        format!("Resumed the history backfill from where it stopped.{progress}")
    })
}
