use super::super::{build_failure, payload_str};
use cairn_common::contract::ChangeItem;
use cairn_common::pr_action::PrAction;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

use super::pr_actions;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    held_store: Option<&JjStoreGuard>,
) -> ResourceMutationResult<Option<String>> {
    let summary = match (resource, item.mode) {
        (
            CairnResource::Node {
                project,
                number,
                exec_seq,
                node_id,
            },
            ChangeMode::Patch,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            if let Some(value) = payload.get("executor") {
                return placement_default_patch(
                    orch,
                    request,
                    PlacementDefaultHome {
                        project,
                        number: *number,
                        exec_seq: *exec_seq,
                        node_id,
                        task_name: None,
                    },
                    value,
                    dry_run,
                )
                .await
                .map(Some)
                .map_err(|error| build_failure(index, item, error));
            }
            let owner_id =
                crate::resolve_node_owner_id(&orch.db.local, project, *number, *exec_seq, node_id)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
            let node_actions = node_only_actions(orch, &owner_id)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let expected = PrAction::accepted_beside(node_actions);
            let action = payload_str(payload, "action", &[]).ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    format!("payload.action must be a string ({expected})"),
                )
            })?;
            if let Some(pr_action) = PrAction::parse(action) {
                return pr_actions::run(
                    pr_actions::PrActionWrite {
                        orch,
                        request,
                        index,
                        item,
                        payload,
                        dry_run,
                        held_store,
                        project,
                        owner_id: &owner_id,
                        subject: node_id,
                    },
                    pr_action,
                )
                .await
                .map(Some);
            }
            if !node_actions.contains(&action) {
                return Err(build_failure(
                    index,
                    item,
                    format!("unknown node action '{action}'; expected {expected}"),
                ));
            }
            if action == "defer" {
                let until = payload_str(payload, "until", &[]).ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        "action:defer needs payload.until: a duration such as `4h` or an RFC 3339 time",
                    )
                })?;
                let writer = super::writer(orch, request)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
                let writer_job = match &writer {
                    super::Writer::Operator => None,
                    super::Writer::Run { job_id, .. } => Some(job_id.as_str()),
                };
                return cairn_core::execution::dead_air::defer(
                    orch,
                    &owner_id,
                    until,
                    writer.principal(),
                    writer_job,
                    dry_run,
                )
                .await
                .map(Some)
                .map_err(|error| build_failure(index, item, error));
            }
            cairn_core_base::merge_requests::resolution::parse_merge_precondition(
                payload.get("precondition"),
                action,
            )
            .map_err(|error| build_failure(index, item, error))?;
            if action == "stop" {
                match cairn_core::internal::orchestrator::lifecycle::live_run_id_for_job(
                    orch, &owner_id,
                ) {
                    Some(run_id) => {
                        if dry_run {
                            format!(
                                "Would stop {node_id}: interrupt run {run_id}'s active turn and park the session warm (resumable)"
                            )
                        } else {
                            cairn_core::internal::orchestrator::lifecycle::stop_session(
                                orch, &run_id,
                            )
                            .map_err(|error| build_failure(index, item, error))?;
                            format!(
                                "Stopped {node_id}: interrupted run {run_id}'s active turn and parked the session warm (resumable; cascades to child runs)"
                            )
                        }
                    }
                    None => {
                        let job =
                            cairn_core_base::jobs::queries::get_job(&orch.db.local, &owner_id)
                                .await
                                .map_err(|error| build_failure(index, item, error.to_string()))?;
                        if job.status.is_terminal() {
                            format!("node {node_id} has no active run to stop")
                        } else if dry_run {
                            format!(
                                "Would stop {node_id}: cancel its pending prompt, drop the pending successor, stop child runs, and idle the job (no live run attached)"
                            )
                        } else {
                            cairn_core::internal::orchestrator::lifecycle::stop_job(
                                orch, &owner_id,
                            )
                            .map_err(|error| build_failure(index, item, error))?;
                            format!(
                                "Stopped {node_id}: cancelled pending input, stopped child runs, and idled the job (steerable for a follow-up)"
                            )
                        }
                    }
                }
            } else {
                cairn_core::internal::execution::advancement::validate_pr_publish_retry(
                    orch, &owner_id,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                if dry_run {
                    format!("Would retry PR publication for {node_id} in place")
                } else {
                    cairn_core::internal::execution::advancement::retry_pr_publish(orch, &owner_id)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                    format!("Queued PR publication retry for {node_id} on the same node")
                }
            }
        }
        (
            CairnResource::Task {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            },
            ChangeMode::Patch,
        ) => {
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            let Some(value) = payload.get("executor") else {
                return stop_task(
                    orch,
                    request,
                    index,
                    item,
                    dry_run,
                    resource,
                    TaskAddress {
                        project,
                        number: *number,
                        exec_seq: *exec_seq,
                        node_id,
                        task_name,
                    },
                    payload,
                )
                .await
                .map(Some);
            };
            placement_default_patch(
                orch,
                request,
                PlacementDefaultHome {
                    project,
                    number: *number,
                    exec_seq: *exec_seq,
                    node_id,
                    task_name: Some(task_name),
                },
                value,
                dry_run,
            )
            .await
            .map_err(|error| build_failure(index, item, error))?
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}

async fn node_only_actions(
    orch: &Orchestrator,
    owner_id: &str,
) -> Result<&'static [&'static str], String> {
    let action_config = orch
        .db
        .local
        .query_opt_text(
            "SELECT action_config_id FROM action_runs WHERE id = ?1",
            (owner_id.to_owned(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(match action_config.as_deref() {
        None => &["stop", "defer"],
        Some("builtin:pr") => &["retry"],
        Some(_) => &[],
    })
}

struct TaskAddress<'a> {
    project: &'a str,
    number: i32,
    exec_seq: i32,
    node_id: &'a str,
    task_name: &'a str,
}

#[allow(clippy::too_many_arguments)]
async fn stop_task(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    address: TaskAddress<'_>,
    payload: &serde_json::Value,
) -> ResourceMutationResult<String> {
    use cairn_core::internal::execution::delegation::{
        is_spawner_lineage, stop_task, TaskStopOutcome, TaskStopRequest,
    };
    let fail = |error: String| build_failure(index, item, error);
    let task_uri = resource.to_uri();
    let mut adjusted = Vec::new();
    match payload_str(payload, "action", &[]) {
        Some("stop") => {}
        Some(received @ ("cancel" | "abort")) => {
            adjusted.push(cairn_common::adjustment::Adjustment::new(
                "payload.action",
                format!("`{received}`"),
                "`stop`",
                "a task is ended with stop, which is what cancel and abort ask for",
            ))
        }
        other => {
            return Err(fail(format!(
                "unknown task action {}; expected stop (cancel and abort mean it too), or a patch with executor to set the task's placement default. Nothing was stopped.",
                other.map_or_else(|| "(none)".to_string(), |action| format!("'{action}'"))
            )))
        }
    }
    let reason = match payload.get("reason") {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(reason)) if reason.trim().is_empty() => None,
        Some(serde_json::Value::String(reason)) => Some(reason.trim().to_string()),
        Some(_) => return Err(fail("payload.reason must be a string".to_string())),
    };
    let db = orch.db.for_project(address.project).await;
    let task_job_id =
        cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
            &db,
            address.project,
            address.number,
            address.exec_seq,
            address.node_id,
            Some(address.task_name),
        )
        .await
        .map_err(fail)?;
    let (stopped_by, by_operator) = match super::writer(orch, request).await.map_err(fail)? {
        super::Writer::Operator => ("operator".to_string(), true),
        super::Writer::Run { job_id, home } => {
            let spawned_it = is_spawner_lineage(&db, &job_id, &home, &task_job_id)
                .await
                .map_err(|error| {
                    fail(format!(
                        "Refused: could not confirm that {home} spawned {task_uri} ({error}). Nothing was stopped."
                    ))
                })?;
            if !spawned_it {
                let instead = if job_id == task_job_id {
                    "a task ends its own work by returning its result"
                } else {
                    "anyone else can message it at its address"
                };
                return Err(fail(format!(
                    "Refused: {task_uri} was not spawned by {home}. Only the node or thread that spawned a task, that spawner's own spawner, and the operator may stop it; {instead}. Nothing was stopped."
                )));
            }
            (home, false)
        }
    };
    let on_behalf = match reason.as_deref() {
        Some(reason) => format!("on behalf of {stopped_by} (reason: {reason})"),
        None => format!("on behalf of {stopped_by}"),
    };
    if dry_run {
        return Ok(cairn_common::adjustment::with_summary(
            format!("Would stop task {task_uri} {on_behalf}"),
            &adjusted,
        ));
    }
    let outcome = stop_task(
        orch,
        TaskStopRequest {
            task_job_id,
            stopped_by,
            by_operator,
            reason,
        },
    )
    .await
    .map_err(fail)?;
    let summary = match outcome {
        TaskStopOutcome::AlreadyFinished { status } => {
            format!("Nothing was stopped: task {task_uri} had already finished ({status}).")
        }
        TaskStopOutcome::Stopped(report) => {
            let ran = report
                .ran_for_secs
                .map(|secs| format!(" after {}m {}s", secs / 60, secs % 60))
                .unwrap_or_else(|| " before it started".to_string());
            let sub_tasks = if report.sub_tasks.is_empty() {
                "none".to_string()
            } else {
                report.sub_tasks.join(", ")
            };
            let runs = if report.interrupt_error.is_none() {
                format!("{} live run(s) interrupted", report.live_runs)
            } else {
                format!("{} live run(s) not confirmed interrupted", report.live_runs)
            };
            let mut summary = format!(
                "Stopped task {task_uri} {on_behalf}{ran}. A call waiting on it returns now, saying it was stopped and carrying what it had produced. Ended: {runs}, {} provider process(es) killed, {} run batch(es) cancelled, {} terminal(s) closed; sub-tasks cancelled: {sub_tasks}.",
                report.ended_processes, report.cancelled_batches, report.closed_terminals,
            );
            if let Some(error) = report.interrupt_error {
                summary.push_str(&format!(
                    " Its interrupt did not complete ({error}); it is cancelled regardless, and its processes were killed instead."
                ));
            }
            if let Some(error) = report.end_error {
                summary.push_str(&format!(
                    " Some of its processes could not be killed ({error}) and may still be running."
                ));
            }
            summary
        }
    };
    Ok(cairn_common::adjustment::with_summary(summary, &adjusted))
}

struct PlacementDefaultHome<'a> {
    project: &'a str,
    number: i32,
    exec_seq: i32,
    node_id: &'a str,
    task_name: Option<&'a str>,
}

async fn placement_default_patch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    home: PlacementDefaultHome<'_>,
    value: &serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    use cairn_fleet::placement_default::{apply_patch, DefaultOwner};
    let db = orch.db.for_project(home.project).await;
    let job_id = cairn_core::internal::resource_support::node_owner::resolve_node_or_task_job_id(
        &db,
        home.project,
        home.number,
        home.exec_seq,
        home.node_id,
        home.task_name,
    )
    .await?;
    let owner = DefaultOwner::for_job(&db, &job_id).await?;
    apply_patch(&orch.db, request, &db, &owner, value, dry_run).await
}
