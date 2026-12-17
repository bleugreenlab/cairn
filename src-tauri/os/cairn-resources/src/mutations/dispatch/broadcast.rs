//! `cairn://p/<project>/all`: an append sends one passive notice to every open
//! top-level thread of the project but the writer's own.
//!
//! The append mints one `project_notice` fact and stores nothing else: no post,
//! no room, no member list. Who it reaches is the fact log's to resolve at
//! indexing (`cairn_core::project_notice`), always passively, so a broadcast
//! never wakes a thread.

use super::super::build_failure;
use super::append_payload;
use cairn_attention::wakes::StableRecipient;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_core::project_notice::{ProjectNotice, BROADCAST_NOTICE_KIND};
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let (CairnResource::ProjectAll { project }, ChangeMode::Append) = (resource, item.mode) else {
        return Ok(None);
    };
    let content = append_payload(index, item)?
        .get("content")
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            build_failure(
                index,
                item,
                "payload.content is required and must be a non-empty string",
            )
        })?;
    // The verified desktop operator may tell any project; a run tells only
    // its own.
    let writer = super::writer(orch, request)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    if let super::Writer::Run { home, .. } = &writer {
        let own_project = cairn_uri::parse_uri(home)
            .and_then(|home| home.project_key().map(str::to_string))
            .ok_or_else(|| {
                build_failure(index, item, "Authenticated run has no project-scoped home")
            })?;
        if cairn_uri::canonical_project(project) != cairn_uri::canonical_project(&own_project) {
            return Err(build_failure(
                index,
                item,
                format!(
                    "a project-wide notice goes to your own project only: write to {}",
                    cairn_uri::build_project_all_uri(&own_project)
                ),
            ));
        }
    }
    let actor_job_id = match &writer {
        super::Writer::Run { job_id, .. } => Some(job_id.as_str()),
        super::Writer::Operator => None,
    };
    let address = cairn_uri::build_project_all_uri(project);
    let db = orch.db.for_project(project).await;
    let project_id = cairn_core_base::run_context::project_id_by_key(&db, project)
        .await
        .map_err(|error| build_failure(index, item, error))?;
    let sender = match actor_job_id {
        Some(job_id) => Some(
            cairn_attention::wakes::stable_recipient_for_job(&orch.db.local, job_id)
                .await
                .map_err(|error| build_failure(index, item, error))?,
        ),
        None => None,
    };
    let audience = db
        .open_top_level_threads(&project_id)
        .await
        .map_err(|error| build_failure(index, item, error.to_string()))?
        .into_iter()
        .filter(|thread| sender.as_ref() != Some(&StableRecipient::Thread(thread.clone())))
        .count();
    let threads = if audience == 1 { "thread" } else { "threads" };
    if dry_run {
        return Ok(Some(format!(
            "Would send a passive notice to {address}: {audience} {threads}"
        )));
    }
    let minted = cairn_core::project_notice::notify_project(
        orch,
        ProjectNotice {
            project_id: &project_id,
            project_key: project,
            kind: BROADCAST_NOTICE_KIND,
            identity: format!("broadcast:{}", uuid::Uuid::now_v7()),
            summary: content.to_string(),
            author: Some(writer.principal().to_string()),
            detail_uri: None,
            actor_job_id,
        },
    )
    .await
    .map_err(|error| build_failure(index, item, error))?;
    let event = minted
        .map(|id| {
            format!(
                " (event {})",
                cairn_uri::build_project_event_uri(project, id)
            )
        })
        .unwrap_or_default();
    Ok(Some(format!(
        "Sent a notice to {address}: queued for {audience} {threads}, passive; it wakes none of them{event}"
    )))
}
