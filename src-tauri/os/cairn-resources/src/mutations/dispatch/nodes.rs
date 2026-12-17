//! Bare-node patch dispatch for session control and PR publication/resolution.

use super::super::{build_failure, payload_str};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

use super::resolution_attribution;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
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
            // A bare-node patch carries an `action`. `stop` interrupts the
            // node's active turn and parks the session warm (resumable, not a
            // kill), so it works on ANY running node and branches BEFORE the PR
            // gate. merge/close/refresh operate on the PR a `pr` action node
            // owns (the action analogue of the NodeArtifact action patch,
            // CAIRN-1222) and stay behind the merge_requests gate.
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            // The contract gate admits `executor` or `action`, never both.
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
            let action = payload_str(payload, "action", &[]).ok_or_else(|| {
                build_failure(
                    index,
                    item,
                    "payload.action must be a string (stop|defer|retry|merge|close|refresh|publish)",
                )
            })?;
            if action == "defer" {
                let until = payload_str(payload, "until", &[]).ok_or_else(|| {
                    build_failure(
                        index,
                        item,
                        "action:defer needs payload.until: a duration such as `4h` or an RFC 3339 time",
                    )
                })?;
                let owner_id = crate::resolve_node_owner_id(
                    &orch.db.local,
                    project,
                    *number,
                    *exec_seq,
                    node_id,
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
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
            let precondition = cairn_core::merge_requests::resolution::parse_merge_precondition(
                payload.get("precondition"),
                action,
            )
            .map_err(|error| build_failure(index, item, error))?;
            let owner_id =
                crate::resolve_node_owner_id(&orch.db.local, project, *number, *exec_seq, node_id)
                    .await
                    .map_err(|error| build_failure(index, item, error))?;
            if action == "stop" {
                // Interrupt the node's live run. `stop_session` cascades to
                // child runs and parks the session warm rather than killing it,
                // so the node can be resumed by a later message.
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
                        // No live run attached. A job can still be non-terminal yet
                        // runless when it suspended on a foreground question or an
                        // inline delegated task and its run finalized (the
                        // OpenRouter owned loop keeps no warm process). Idle it at
                        // the job level (CAIRN-1907): cancel the open prompt, drop
                        // the pending successor, cascade-stop children, and recompute
                        // to a steerable state. A genuinely terminal job has nothing
                        // to stop.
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
            } else if action == "retry" {
                // A failed publication may have no merge request yet. Validate
                // the PR node itself before the published-PR resolution gate.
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
            } else {
                let mr_context =
                    cairn_pr::actions::try_resolve_mr_context_for_job(&orch.db.local, &owner_id)
                        .await
                        .map_err(|error| build_failure(index, item, error))?;
                let Some(mr_context) = mr_context else {
                    return Err(build_failure(
                        index,
                        item,
                        format!(
                            "node {node_id} has no PR yet; merge/close/refresh/publish require a merge_requests row for the node"
                        ),
                    ));
                };
                // Drive merge/close/refresh through the PR's durable producing
                // job id (`merge_requests.job_id`). For first-class `pr` nodes,
                // action-run completion and port firing resolve back through
                // action_runs.parent_job_id. Shadowing keeps the match arms below
                // unchanged.
                let owner_id = mr_context.job_id;
                match action {
                    "merge" => {
                        let method =
                            payload_str(payload, "method", &[]).map(|value| value.to_string());
                        if dry_run {
                            let suffix = method
                                .as_deref()
                                .map(|m| format!(" (method={m})"))
                                .unwrap_or_default();
                            let gate = precondition
                                .map(|_| " (precondition=pinBump)")
                                .unwrap_or_default();
                            format!("Would merge PR for {node_id}{suffix}{gate}")
                        } else {
                            cairn_pr::actions::merge_pr_for_job_preserving_run(
                                orch,
                                &owner_id,
                                method,
                                resolution_attribution(orch, request).await,
                                precondition,
                                request.run_id.as_deref(),
                            )
                            .await
                            .map_err(|error| build_failure(index, item, error))?
                        }
                    }
                    "close" => {
                        if dry_run {
                            cairn_pr::close::close_preview(
                                cairn_pr::close::assess_close(orch, &owner_id).await,
                                &node_id.to_string(),
                            )
                        } else {
                            cairn_pr::close::close_pr_for_job(
                                orch,
                                &owner_id,
                                resolution_attribution(orch, request).await,
                            )
                            .await
                            .map_err(|error| build_failure(index, item, error))?
                        }
                    }
                    "refresh" => {
                        if dry_run {
                            format!("Would refresh PR for {node_id}")
                        } else {
                            let barrier =
                                cairn_core::internal::runs::batches::held::job_commit_barrier(orch, &owner_id)
                                    .await;
                            let cache =
                                cairn_pr::actions::refresh_pr_for_job(orch, &owner_id)
                                    .await
                                    .map_err(|error| {
                                        build_failure(index, item, barrier.prefix(error))
                                    })?;
                            barrier.prefix(format!(
                                "Refreshed {} for {node_id}",
                                cairn_core::merge_requests::snapshot::refreshed_summary(&cache)
                            ))
                        }
                    }
                    "publish" => {
                        if dry_run {
                            format!("Would publish the PR branch for {node_id}")
                        } else {
                            cairn_pr::actions::publish_pr_branch_for_job(orch, &owner_id)
                                .await
                                .map_err(|error| build_failure(index, item, error))?
                        }
                    }
                    other => {
                        return Err(build_failure(
                            index,
                            item,
                            format!(
                                "unknown node action '{other}'; expected stop|defer|retry|merge|close|refresh|publish"
                            ),
                        ))
                    }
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
            // The contract gate admits `action` or `executor`, never both.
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

/// The coordinate of a task address.
struct TaskAddress<'a> {
    project: &'a str,
    number: i32,
    exec_seq: i32,
    node_id: &'a str,
    task_name: &'a str,
}

/// `patch {action:"stop"}` on a task's address: end the task for its spawner
/// lineage or the operator ([`cairn_core::internal::execution::delegation::stop_task`]).
/// `cancel` and `abort` are taken as `stop`. Authority is the writer's verified
/// run: a lookup that cannot confirm the lineage refuses.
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

/// The node or task coordinate an `executor` patch addresses.
struct PlacementDefaultHome<'a> {
    project: &'a str,
    number: i32,
    exec_seq: i32,
    node_id: &'a str,
    task_name: Option<&'a str>,
}

/// Set or clear the placement default of the job a node or task URI names.
/// A thread's own session is keyed by its thread, which `DefaultOwner` decides
/// from the job, so a thread addressed through its reserved node coordinate
/// lands on the same row as one addressed by name.
async fn placement_default_patch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    home: PlacementDefaultHome<'_>,
    value: &serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    use cairn_core::internal::fleet::placement_default::{apply_patch, DefaultOwner};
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
    apply_patch(orch, request, &db, &owner, value, dry_run).await
}
