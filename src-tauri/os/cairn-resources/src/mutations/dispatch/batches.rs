use super::super::{build_failure, payload_non_empty_str};
use super::Writer;
use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::{cancel, detached};
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_core_base::storage::LocalDb;
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    if let (CairnResource::ProjectRequest { project, id }, ChangeMode::Patch) =
        (resource, item.mode)
    {
        let db = orch.db.for_project(project).await;
        let held = held_beneath_a_home(&db, project, id)
            .await
            .map_err(|error| build_failure(index, item, error))?;
        return cancel_at(
            orch,
            request,
            index,
            item,
            dry_run,
            &held,
            resource.to_uri(),
        )
        .await;
    }
    cancel_at(
        orch,
        request,
        index,
        item,
        dry_run,
        resource,
        resource.to_uri(),
    )
    .await
}

async fn cancel_at(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    received: String,
) -> ResourceMutationResult<Option<String>> {
    let mut call = None;
    let mut segment = String::new();
    let (project, number, exec_seq, node_id, task_name) = match (resource, item.mode) {
        (
            CairnResource::NodeCall {
                project,
                number,
                exec_seq,
                node_id,
                call: named,
            },
            ChangeMode::Patch,
        ) => {
            call = Some(i64::from(*named));
            (project, *number, *exec_seq, node_id, None)
        }
        (
            CairnResource::TaskCall {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                call: named,
            },
            ChangeMode::Patch,
        ) => {
            call = Some(i64::from(*named));
            (
                project,
                *number,
                *exec_seq,
                node_id,
                Some(task_name.as_str()),
            )
        }
        (
            CairnResource::NodeBatch {
                project,
                number,
                exec_seq,
                node_id,
                request_id,
            },
            ChangeMode::Patch,
        ) => {
            segment.clone_from(request_id);
            (project, *number, *exec_seq, node_id, None)
        }
        (
            CairnResource::TaskBatch {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
                request_id,
            },
            ChangeMode::Patch,
        ) => {
            segment.clone_from(request_id);
            (
                project,
                *number,
                *exec_seq,
                node_id,
                Some(task_name.as_str()),
            )
        }
        _ => return Ok(None),
    };
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
    match payload_non_empty_str(payload, "action", &[]) {
        Some("cancel") => {}
        other => {
            return Err(build_failure(
                index,
                item,
                format!(
                    "payload.action must be 'cancel', got {}",
                    other.map_or_else(|| "nothing".to_string(), |action| format!("'{action}'"))
                ),
            ))
        }
    }
    let db = orch.db.for_project(project).await;
    let fail = |error: String| build_failure(index, item, error);
    let addressed =
        cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
            &db, project, number, exec_seq, node_id, task_name,
        )
        .await
        .map_err(fail)?;
    use cairn_db::storage::address_numbers::{resolve, Numbered};
    let request_id = match call {
        Some(call) => cairn_core::internal::runs::owned_wait::batch_of_call(&db, &addressed, call)
            .await
            .map_err(fail)?
            .map_err(|why| {
                fail(format!(
                    "Nothing was cancelled: `{}` {why}.",
                    resource.to_uri()
                ))
            })?,
        None => resolve(&db, Numbered::RunBatch, Some(&addressed), &segment)
            .await
            .map_err(fail)?
            .map_or(segment, |resolved| resolved.id),
    };
    let request_id = &request_id;
    let home = cairn_core_base::jobs::queries::home_uri_for_job(&db, &addressed)
        .await
        .map_err(|error| fail(error.to_string()))?
        .unwrap_or_default();
    let number = detached::number_of_batch(&db, request_id)
        .await
        .map_err(fail)?;
    let owner = batch_owner(&db, request_id).await.map_err(fail)?;
    let handle = if number.is_some() || owner.is_some() {
        detached::batch_uri_under(&home, number, request_id)
    } else {
        received.clone()
    };
    let shown = format!("`{handle}`");
    let adjusted: Vec<_> = crate::node::readdressed(&received, &handle)
        .into_iter()
        .collect();
    let Some(owner) = owner else {
        return Err(fail(not_in_flight(&db, request_id, &shown).await));
    };
    if owner != addressed {
        let right = cairn_core_base::jobs::queries::home_uri_for_job(&db, &owner)
            .await
            .ok()
            .flatten()
            .map(|home| {
                format!(
                    " Address it at `{}`.",
                    detached::batch_uri_under(&home, number, request_id)
                )
            })
            .unwrap_or_default();
        return Err(fail(format!(
            "Refused: run batch {shown} belongs to a different job than this address names.{right} Nothing was cancelled."
        )));
    }
    let writer = super::writer(orch, request).await.map_err(fail)?;
    let thread = super::threads::run_thread_home(orch, request).await;
    authorize(&db, &writer, thread.as_deref(), &owner, &shown)
        .await
        .map_err(fail)?;
    let principal = thread.as_deref().unwrap_or_else(|| writer.principal());
    let by = match payload.get("reason") {
        None => principal.to_string(),
        Some(serde_json::Value::String(reason)) if reason.trim().is_empty() => {
            principal.to_string()
        }
        Some(serde_json::Value::String(reason)) => {
            format!("{principal} (reason: {})", reason.trim())
        }
        Some(_) => return Err(fail("payload.reason must be a string".to_string())),
    };
    if dry_run {
        return Ok(Some(cairn_common::adjustment::with_summary(
            format!("Would cancel run batch {shown} on behalf of {by}"),
            &adjusted,
        )));
    }
    let report = cancel::cancel_batch(orch, &db, request_id, &by, cancel::CANCEL_SETTLE_WAIT).await;
    if !report.reached() {
        return Err(fail(report.sentence(&handle)));
    }
    let progress = cairn_core::internal::runs::batches::detached::live_progress(orch, request_id);
    Ok(Some(cairn_common::adjustment::with_summary(
        report.sentence_with_progress(
            &handle,
            progress.as_ref(),
            chrono::Utc::now().timestamp_millis(),
        ),
        &adjusted,
    )))
}

// WHY: a run whose call could not be recorded is named only by its request address, and it may hold
// its branch, so that address has to be able to stop it.
async fn held_beneath_a_home(
    db: &LocalDb,
    project: &str,
    request_id: &str,
) -> Result<CairnResource, String> {
    let Some(owner) = batch_owner(db, request_id).await? else {
        return Err(not_in_flight(db, request_id, &format!("`{request_id}`")).await);
    };
    let home = cairn_core_base::jobs::queries::home_uri_for_job(db, &owner)
        .await
        .map_err(|error| error.to_string())?
        .filter(|home| detached::home_has_batches(home))
        .ok_or("Nothing was cancelled: this run belongs to a service call, and ends with the call that made it.")?;
    let held = cairn_uri::parse_uri(&format!("{home}/batches/{request_id}"))
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
        .ok_or_else(|| format!("`{request_id}` does not name a run beneath `{home}`."))?;
    // WHY: local projects share one database, so finding the run does not prove its project.
    if held
        .project_key()
        .is_none_or(|owner| !owner.eq_ignore_ascii_case(project))
    {
        let number = detached::number_of_batch(db, request_id).await?;
        return Err(format!(
            "Refused: this run belongs to a different project than this address names. Address it at `{}`. Nothing was cancelled.",
            detached::batch_uri_under(&home, number, request_id)
        ));
    }
    Ok(held)
}

pub(super) async fn batch_owner(db: &LocalDb, request_id: &str) -> Result<Option<String>, String> {
    if let Some(owner) = detached::live_owner(request_id) {
        return Ok(Some(owner.job_id));
    }
    if let Some(batch) = detached::load(db, request_id).await? {
        if matches!(
            batch.state,
            detached::DetachedState::Parked | detached::DetachedState::Running
        ) {
            return Ok(Some(batch.job_id));
        }
    }
    db.query_opt_text(
        "SELECT job_id FROM agent_waits
          WHERE state IN ('pending', 'resolving')
            AND json_extract(condition_json, '$.kind') = 'run_batch'
            AND json_extract(condition_json, '$.request_id') = ?1
          LIMIT 1",
        (request_id.to_string(),),
    )
    .await
    .map_err(|error| format!("read run batch `{request_id}`: {error}"))
}

async fn not_in_flight(db: &LocalDb, request_id: &str, shown: &str) -> String {
    match detached::load(db, request_id).await {
        Ok(Some(batch)) => format!(
            "Nothing was cancelled: run batch {shown} already ended ({}).",
            batch
                .verdict
                .as_deref()
                .or(batch.lost_evidence.as_deref())
                .unwrap_or("settled")
        ),
        _ => format!(
            "Nothing was cancelled: no run batch {shown} is in flight. A batch whose call already answered has ended; one an earlier runner placed and nothing records settles from its machine's own report."
        ),
    }
}

async fn authorize(
    db: &LocalDb,
    writer: &Writer,
    thread: Option<&str>,
    owner: &str,
    shown: &str,
) -> Result<(), String> {
    let Writer::Run { job_id, .. } = writer else {
        return Ok(());
    };
    if thread.is_some()
        || job_id == owner
        || cairn_core::internal::orchestrator::base_advance::shares_live_branch(db, job_id, owner)
            .await?
    {
        return Ok(());
    }
    let holder = cairn_core_base::jobs::queries::home_uri_for_job(db, owner)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| format!("job `{owner}`"));
    Err(format!(
        "Refused: run batch {shown} belongs to {holder}. Any thread (its sessions and their tasks), that node, a node sharing its branch, or the operator may cancel it; caller {} acts for no thread and owns neither this batch nor its branch. Nothing was cancelled.",
        writer.principal()
    ))
}
