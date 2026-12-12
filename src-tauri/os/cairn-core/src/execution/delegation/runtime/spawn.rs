use crate::config::agents as config_agents;
use crate::config::library_roots;
use crate::config::project_source_context::ProjectSourceContext;
use crate::execution::delegation::{
    DelegatedTaskPayload, SpawnCallPacketsInput, SpawnTaskPacketsInput, SpawnWorkflowPacketsInput,
};
use crate::execution::jobs::{
    prepare_call_run, prepare_workflow_run, start_call_run, start_workflow_run, CreateCallRunInput,
    CreateWorkflowRunInput,
};
use crate::models::AgentConfig;
use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, RowExt};
use cairn_common::protocol::CallbackResponse;
use cairn_models::turn::SuspendKind;
use serde::Serialize;
use std::time::Duration;
use tokio::sync::broadcast;

use super::common::{
    dispatch_ready_agent_jobs, ensure_task_execution_context, latest_run_for_job,
    link_or_retire_unmaterialized_packet, lookup_run_context, persist_call_packet,
    persist_task_packet, refresh_packet_state, select_optional_text, ParentRunContext,
};
use super::results::{build_task_callback_response, task_artifact_uri, task_has_settled};
use super::resume::{
    deliver_owed_batch_if_settled, mark_owed_by_notice, prepare_parent_for_delegated_wait,
    schedule_deferred_parent_suspend_for_delegated_wait, spawning_turn_receives_answer,
    DelegatedWaitPark,
};

use cairn_common::callback_contract::INLINE_DURABLE_WAIT_BUDGET;

/// What a spawning agent reads for a delegated task that outlived its inline
/// budget, after the summary naming what was spawned.
///
/// Like every suspension marker this says what actually happened -- the call is
/// continuing -- and never implies anyone declined it
/// (`crate::mcp::handlers::suspension_markers` pins that property). The
/// transcript also reads it: a row whose result is a hand-off is still in
/// flight, not settled (`src/components/chat/suspensionHandoff.ts`).
pub(crate) const DELEGATED_TASKS_SUSPENDED_SUFFIX: &str =
    "suspended; the run will resume from the real child result(s).";

/// [`DELEGATED_TASKS_SUSPENDED_SUFFIX`] for the MCP-hosted spawn path, which
/// names the parent explicitly because the child runs are agents of their own.
pub(crate) const DELEGATED_TASKS_SUSPENDED_PARENT_SUFFIX: &str =
    "suspended; the parent run will resume from the real child result(s).";

/// Resolve the effective agent config for a delegated task payload.
async fn resolve_task_agent_config(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    _execution_id: &str,
    source: Option<&ProjectSourceContext>,
    payload: &DelegatedTaskPayload,
) -> Result<AgentConfig, String> {
    let roots = library_roots::roots(&orch.config_dir, source);
    let file_agent = match config_agents::get_agent(&roots, &payload.subagent_type) {
        Ok(Some(agent)) => agent,
        Ok(None) => {
            let agents = config_agents::list_agents(&roots).unwrap_or_default();
            let mut found = None;
            for result in agents {
                if let crate::config::ConfigResult::Ok(agent) = result {
                    if agent.name == payload.subagent_type {
                        found = Some(agent);
                        break;
                    }
                }
            }
            match found {
                Some(agent) => agent,
                None => return Err(format!("Agent config not found: {}", payload.subagent_type)),
            }
        }
        Err(e) => return Err(format!("Failed to load agent config: {}", e)),
    };

    let policy = library_roots::contextual_packages(source);
    let selection = policy.selection(
        crate::config::contextual_packages::ContextualPackageKind::Agent,
        &file_agent.id,
        &file_agent.bundles,
    );
    if !policy.is_selected(
        crate::config::contextual_packages::ContextualPackageKind::Agent,
        &file_agent.id,
        &file_agent.bundles,
    ) {
        let reason = if matches!(
            selection,
            crate::config::contextual_packages::ContextualPackageSelection::ExplicitlyDisabled
        ) {
            "disabled"
        } else {
            "not enabled"
        };
        return Err(format!(
            "Agent '{}' is {reason} for project {}",
            file_agent.name, parent_ctx.project_key
        ));
    }

    // The task's node selects at its own launch. Selecting now as well refuses
    // a spawn whose allotment can never launch (an unknown pool, a named model
    // no installed provider serves) while the spawning agent can still fix it.
    let agent = file_agent.agent_config(&parent_ctx.project_id);
    let (orch, project_id, own, models) = (
        orch.clone(),
        parent_ctx.project_id.clone(),
        payload.models.clone(),
        agent.models.clone(),
    );
    tokio::task::spawn_blocking(move || {
        orch.select_for_agent(&project_id, own.as_deref(), &models, Default::default())
    })
    .await
    .map_err(|error| format!("Task selection did not finish: {error}"))?
    .map_err(|refusal| format!("Task '{}' cannot launch: {refusal}", payload.description))?;
    Ok(agent)
}

/// A delegated child whose job exists. Its run may not exist yet: a task is
/// created when its job is, and starting it is a separate, later fact.
struct MaterializedTask {
    packet: crate::models::DelegatedWorkPacket,
    job_id: String,
    description: String,
    schema_type: String,
    /// How far the child had got when the spawn answered. Set by the task
    /// pipeline; calls and workflows create their run synchronously.
    launch: Option<TaskLaunch>,
}

/// How far a created child that has no run yet has got.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartStage {
    /// The job exists and is still `pending`: advancement has not claimed it
    /// and handed it to a runner.
    Queued,
    /// The job was claimed (`running`) and handed to a runner, which prepares
    /// its branch under the project's store lock and then its session. The run
    /// row is inserted only at the end of that preparation.
    Preparing,
}

impl StartStage {
    fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Preparing => "preparing",
        }
    }
}

/// Where a spawned child stood at the moment its spawn answered.
///
/// Creating the child job and starting it are separate facts, so a task can be
/// created and not yet started. That is a state to report, not a failure: the
/// child will start, and whoever spawned it is woken by its completion either
/// way.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TaskLaunch {
    /// The child has a run.
    #[serde(rename_all = "camelCase")]
    Started {
        run_id: String,
        /// Where the run stands in session admission while it is still queued
        /// for a slot.
        #[serde(skip_serializing_if = "Option::is_none")]
        admission: Option<String>,
    },
    /// The child job exists but has no run yet.
    #[serde(rename_all = "camelCase")]
    WaitingToStart {
        /// When the current stage began: the job's creation while it is
        /// queued, its claim while it is preparing.
        since_unix: i64,
        stage: StartStage,
        /// What the stage is waiting behind, when that is known.
        #[serde(skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

impl TaskLaunch {
    /// One-line rendering of a waiting child (`None` once it has started).
    pub fn waiting_note(&self) -> Option<String> {
        let Self::WaitingToStart {
            since_unix,
            stage,
            detail,
        } = self
        else {
            return None;
        };
        let since = chrono::DateTime::from_timestamp(*since_unix, 0)
            .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
            .unwrap_or_else(|| since_unix.to_string());
        let mut note = format!("waiting to start ({}, since {since})", stage.as_str());
        if let Some(detail) = detail {
            note.push_str(": ");
            note.push_str(detail);
        }
        Some(note)
    }
}

/// A task the spawn created, in payload order.
#[derive(Debug, Clone)]
pub struct SpawnedTask {
    /// The payload this task was spawned from.
    pub index: usize,
    pub job_id: String,
    pub task_uri: Option<String>,
    pub description: String,
    pub launch: TaskLaunch,
}

/// What a task spawn did, per payload.
///
/// Every payload is either `spawned` (its child job exists) or `refused` (no
/// child will run for it), so a caller never has to read a created task out of
/// prose or mistake one for a failure.
#[derive(Debug, Default)]
pub struct TaskSpawnOutcome {
    /// The blocking text: inline results, the suspension hand-off, or the
    /// background list. `None` when nothing was spawned.
    pub response: Option<CallbackResponse>,
    pub spawned: Vec<SpawnedTask>,
    /// Payload index and what failed for it.
    pub refused: Vec<(usize, String)>,
}

impl TaskSpawnOutcome {
    fn refuse_all(count: usize, error: impl Into<String>) -> Self {
        let error = error.into();
        Self {
            refused: (0..count).map(|index| (index, error.clone())).collect(),
            ..Default::default()
        }
    }

    /// One payload failed before anything was created, so none of the batch is.
    fn refuse_batch(count: usize, culprit: usize, error: String) -> Self {
        Self {
            refused: (0..count)
                .map(|index| {
                    if index == culprit {
                        (index, error.clone())
                    } else {
                        (
                            index,
                            format!(
                                "not spawned: another task in the same append batch was refused, \
                                 and a batch spawns all of its tasks or none ({error})"
                            ),
                        )
                    }
                })
                .collect(),
            ..Default::default()
        }
    }
}

/// What went wrong between persisting a batch's packets and handing their
/// children to a runner.
///
/// Only [`StartProblem::Dispatch`] proves a child will not start: it names the
/// jobs this call's own advancement claimed and its own dispatch then failed to
/// hand over. Packets are persisted and advanced independently, so a concurrent
/// spawn's advancement can claim and dispatch this call's child, and an
/// advancement runs cascading effects before it returns; an advancement error
/// therefore says nothing about whether a child it created was handed off.
enum StartProblem {
    /// This call's advancement failed. Children that exist are reported as they
    /// are, never failed.
    Advancement(String),
    /// This call's advancement returned `undispatched` claimed jobs and handing
    /// them to the runner failed.
    Dispatch {
        error: String,
        undispatched: std::collections::HashSet<String>,
    },
    /// The batch was never advanced.
    NotAdvanced(String),
}

/// A packet's state once advancement and dispatch have had their say.
enum PacketLaunch {
    Created {
        packet: Box<crate::models::DelegatedWorkPacket>,
        job_id: String,
        launch: TaskLaunch,
    },
    Refused(String),
}

/// Canonical delegated-task spawn pipeline.
///
/// Persists one packet per payload under a shared `group_id` (so multiple tasks
/// in a single request resume together as a batch), advances and dispatches the
/// delegated execution once, then either returns spawned task URIs immediately
/// (`background`) or waits inline for completion — durably suspending the parent
/// turn once if the inline budget expires, to resume from the real results.
pub async fn spawn_task_packets(
    orch: &Orchestrator,
    input: SpawnTaskPacketsInput<'_>,
) -> TaskSpawnOutcome {
    spawn_task_packets_within(orch, input, INLINE_DURABLE_WAIT_BUDGET).await
}

/// [`spawn_task_packets`] with an explicit inline budget: how long a blocking
/// spawn waits for its children before parking the parent. It is the only wait
/// in the pipeline; a child that has not started is reported as created and
/// waiting, never timed out into a failure.
pub async fn spawn_task_packets_within(
    orch: &Orchestrator,
    input: SpawnTaskPacketsInput<'_>,
    inline_budget: Duration,
) -> TaskSpawnOutcome {
    let count = input.payloads.len();
    if count == 0 {
        return TaskSpawnOutcome {
            response: Some(CallbackResponse {
                result: "No tasks provided".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
    }

    // Reject a malformed inline schema or unknown preset now, before persisting
    // any packet, so the caller sees the error at task-append time rather than
    // when the child writes its result.
    for (index, payload) in input.payloads.iter().enumerate() {
        if let Err(e) = crate::execution::delegation::resolve_delegated_output_contract(
            payload.output_schema.as_ref(),
        ) {
            return TaskSpawnOutcome::refuse_batch(count, index, e);
        }
    }

    // Resolve the parent run's owning database (a team run lives in its replica).
    let Some(run_id) = input.run_id else {
        return TaskSpawnOutcome::refuse_all(
            count,
            "Authenticated delegated request is missing its run ID",
        );
    };
    let db = match crate::execution::routing::owning_db_for_run(&orch.db, run_id).await {
        Ok(db) => db,
        Err(error) => return TaskSpawnOutcome::refuse_all(count, error.to_string()),
    };
    let parent_ctx = match lookup_run_context(&db, run_id).await {
        Ok(ctx) => ctx,
        Err(e) => return TaskSpawnOutcome::refuse_all(count, e),
    };
    let source = match ProjectSourceContext::load_in(
        &orch.db.local,
        &orch.config_dir,
        &parent_ctx.project_id,
    )
    .await
    {
        Ok(source) => source,
        Err(e) => return TaskSpawnOutcome::refuse_all(count, e),
    };
    let execution_id = match ensure_task_execution_context(orch, &parent_ctx).await {
        Ok(execution_id) => execution_id,
        Err(e) => return TaskSpawnOutcome::refuse_all(count, e),
    };
    let execution_db =
        match crate::execution::routing::owning_db_for_execution(&orch.db, &execution_id).await {
            Ok(db) => db,
            Err(e) => return TaskSpawnOutcome::refuse_all(count, e.to_string()),
        };

    // Resolve every agent config before persisting any packet, so an unknown or
    // disabled agent refuses the batch without leaving a packet behind.
    let multiple = count > 1;
    let mut resolved = Vec::with_capacity(count);
    for (index, payload) in input.payloads.iter().enumerate() {
        let mut payload = payload.clone();
        if multiple && payload.task_index.is_none() {
            payload.task_index = Some(index as i32);
        }
        match resolve_task_agent_config(orch, &parent_ctx, &execution_id, Some(&source), &payload)
            .await
        {
            Ok(config) => resolved.push((payload, config)),
            Err(e) => return TaskSpawnOutcome::refuse_batch(count, index, e),
        }
    }

    let mut prepared: Vec<(crate::models::DelegatedWorkPacket, String)> = Vec::with_capacity(count);
    let mut persist_failure: Option<(usize, String)> = None;
    for (index, (payload, agent_config)) in resolved.into_iter().enumerate() {
        #[cfg(test)]
        if let Some(error) = injected_persist_fault(orch, run_id, &execution_id, index).await {
            persist_failure = Some((index, error));
            break;
        }
        match persist_task_packet(
            orch,
            &execution_id,
            &parent_ctx,
            &payload,
            &agent_config,
            input.cwd,
            input.parent_tool_use_id,
            input.background,
        )
        .await
        {
            Ok(packet) => prepared.push((packet, payload.description.clone())),
            Err(e) => {
                persist_failure = Some((index, e));
                break;
            }
        }
    }

    // A batch that could not persist all its packets is not advanced. Packets
    // it did write are still classified one by one below: each runs on its own
    // execution lock, so a concurrent spawn's advancement may already have
    // turned one into a real child, and that child is reported and waited on
    // like any other. Only a packet with no child is retired and refused.
    let start_problem = if let Some((failed, error)) = &persist_failure {
        Some(StartProblem::NotAdvanced(format!(
            "the batch was not advanced because task {failed} could not be persisted: {error}"
        )))
    } else {
        match crate::execution::advancement::advance_execution_with_actions(orch, &execution_id)
            .await
        {
            Ok(ready_jobs) => {
                let handed: std::collections::HashSet<String> =
                    ready_jobs.iter().map(|job| job.id.clone()).collect();
                dispatch_ready_agent_jobs(orch, ready_jobs)
                    .await
                    .err()
                    .map(|error| StartProblem::Dispatch {
                        error,
                        undispatched: handed,
                    })
            }
            Err(e) => Some(StartProblem::Advancement(e.to_string())),
        }
    };

    let mut materialized: Vec<MaterializedTask> = Vec::with_capacity(prepared.len());
    let mut materialized_indices = Vec::with_capacity(prepared.len());
    let mut refused = Vec::new();
    for (index, (packet, description)) in prepared.into_iter().enumerate() {
        match classify_packet_launch(
            orch,
            &execution_db,
            &execution_id,
            &packet.id,
            &description,
            start_problem.as_ref(),
        )
        .await
        {
            PacketLaunch::Created {
                packet,
                job_id,
                launch,
            } => {
                let schema_type = packet.output_contract.artifact_name();
                materialized.push(MaterializedTask {
                    packet: *packet,
                    job_id,
                    description,
                    schema_type,
                    launch: Some(launch),
                });
                materialized_indices.push(index);
            }
            PacketLaunch::Refused(error) => refused.push((index, error)),
        }
    }
    if let Some((failed, error)) = persist_failure {
        refused.push((failed, error.clone()));
        refused.extend((failed + 1..count).map(|index| {
            (
                index,
                format!(
                    "not spawned: task {failed} in the same append batch could not be persisted, \
                     so the batch stopped there ({error})"
                ),
            )
        }));
    }

    if materialized.is_empty() {
        return TaskSpawnOutcome {
            response: None,
            spawned: Vec::new(),
            refused,
        };
    }

    let mut spawned = Vec::with_capacity(materialized.len());
    for (task, index) in materialized.iter().zip(materialized_indices) {
        spawned.push(SpawnedTask {
            index,
            job_id: task.job_id.clone(),
            task_uri: crate::jobs::queries::home_uri_for_job(&execution_db, &task.job_id)
                .await
                .ok()
                .flatten(),
            description: task.description.clone(),
            launch: task
                .launch
                .clone()
                .expect("the task pipeline records every launch"),
        });
    }

    // Each materialized child is its append's effect, whether or not this call
    // goes on to wait for it; a refused one is not marked.
    let landed: Vec<usize> = spawned.iter().map(|task| task.index).collect();
    crate::dispatch::note_effect_landed(Some(&landed), None);
    for task in &spawned {
        if let Some(uri) = task.task_uri.as_deref() {
            crate::dispatch::note_effect_detail(task.index, &format!("created {uri}"));
        }
    }

    let response = if input.background {
        background_task_response(orch, &parent_ctx, &materialized).await
    } else if input
        .run_id
        .map(|run_id| orch.process_state.run_owns_turn_loop(run_id))
        .unwrap_or(false)
    {
        // Owned-loop backends (OpenRouter) never inline-wait on delegated tasks:
        // there is no warm process, so the parent resumes by cold-restarting
        // when the child results land. Suspend the turn now instead of blocking
        // the HTTP thread on the completion wait.
        suspend_parent_for_owned_loop(orch, &parent_ctx, &materialized)
    } else {
        wait_for_tasks_completion(
            orch,
            &parent_ctx,
            &execution_db,
            materialized,
            inline_budget,
        )
        .await
    };
    TaskSpawnOutcome {
        response: Some(response),
        spawned,
        refused,
    }
}

/// Classify one packet after advancement and dispatch: created (started or
/// waiting to start) or refused, with what failed.
///
/// A created child this call positively knows will not start — one its own
/// dispatch failed to hand over, still without a run — is failed through
/// [`mark_job_start_failed`], the same path every start failure takes, so it is
/// never left pending and any waiter on it is answered. Every other child that
/// exists is reported as created, whatever went wrong around it.
///
/// [`mark_job_start_failed`]: crate::execution::jobs::mark_job_start_failed
async fn classify_packet_launch(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: &str,
    packet_id: &str,
    description: &str,
    start_problem: Option<&StartProblem>,
) -> PacketLaunch {
    let job_id = match link_or_retire_unmaterialized_packet(orch, db, execution_id, packet_id).await
    {
        Ok(Some(job_id)) => job_id,
        Ok(None) => {
            let cause = match start_problem {
                Some(StartProblem::NotAdvanced(why)) => why.clone(),
                Some(StartProblem::Advancement(error)) => {
                    format!("advancement did not materialize it: {error}")
                }
                _ => "advancement did not materialize it".to_string(),
            };
            return PacketLaunch::Refused(format!(
                "no child job was created for task '{description}' (packet {packet_id}): {cause}"
            ));
        }
        Err(error) => {
            return PacketLaunch::Refused(format!(
                "could not settle task '{description}' (packet {packet_id}): {error}"
            ))
        }
    };

    let job_owned = job_id.clone();
    let facts = db
        .read(|conn| {
            let job_id = job_owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status, started_at, created_at FROM jobs WHERE id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| Ok((row.text(0)?, row.opt_i64(1)?, row.i64(2)?)))
                    .transpose()
            })
        })
        .await;
    let (status, started_at, created_at) = match facts {
        Ok(Some(facts)) => facts,
        Ok(None) => {
            return PacketLaunch::Refused(format!(
                "child job {job_id} for task '{description}' (packet {packet_id}) disappeared"
            ))
        }
        Err(error) => {
            return PacketLaunch::Refused(format!(
                "could not read child job {job_id} for task '{description}': {error}"
            ))
        }
    };
    let run_id = latest_run_for_job(db, &job_id).await.ok().flatten();

    if matches!(status.as_str(), "failed" | "cancelled") {
        // A child this young that is already terminal never started: its
        // handover failed (see `hand_over_claimed_jobs`) or it was cancelled.
        let reason = match &run_id {
            Some(run_id) => {
                select_optional_text(db, "SELECT error_message FROM runs WHERE id = ?1", run_id)
                    .await
                    .ok()
                    .flatten()
            }
            None => None,
        }
        .unwrap_or_else(|| format!("the job is {status}"));
        let uri = crate::jobs::queries::home_uri_for_job(db, &job_id)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| job_id.clone());
        return PacketLaunch::Refused(format!(
            "child job {uri} was created but {status} before it started: {reason}"
        ));
    }

    let launch = if let Some(run_id) = run_id {
        TaskLaunch::Started {
            admission: crate::execution::jobs::describe_job_launch(orch, &job_id).await,
            run_id,
        }
    } else if let Some(StartProblem::Dispatch {
        error,
        undispatched,
    }) = start_problem.filter(|_| matches!(status.as_str(), "pending" | "running"))
    {
        if undispatched.contains(&job_id) {
            crate::execution::jobs::mark_job_start_failed(
                orch,
                db,
                &job_id,
                &format!("delegated job could not be dispatched: {error}"),
                true,
            )
            .await;
            let uri = crate::jobs::queries::home_uri_for_job(db, &job_id)
                .await
                .ok()
                .flatten()
                .unwrap_or_else(|| job_id.clone());
            return PacketLaunch::Refused(format!(
                "child job {uri} was created but could not be dispatched: {error}; it was marked failed"
            ));
        }
        waiting_launch(orch, &job_id, &status, started_at, created_at, None)
    } else {
        let problem_detail = match start_problem {
            Some(StartProblem::Advancement(error)) => Some(format!(
                "advancement reported an error after creating it: {error}"
            )),
            _ => None,
        };
        waiting_launch(
            orch,
            &job_id,
            &status,
            started_at,
            created_at,
            problem_detail,
        )
    };

    match refresh_packet_state(db, execution_id, packet_id).await {
        Ok(Some(packet)) => PacketLaunch::Created {
            packet: Box::new(packet),
            job_id,
            launch,
        },
        Ok(None) => PacketLaunch::Refused(format!(
            "packet {packet_id} for task '{description}' disappeared from its execution"
        )),
        Err(error) => PacketLaunch::Refused(format!(
            "could not read back task '{description}' (packet {packet_id}): {error}"
        )),
    }
}

/// The launch of a created child that has no run yet.
fn waiting_launch(
    orch: &Orchestrator,
    job_id: &str,
    status: &str,
    started_at: Option<i64>,
    created_at: i64,
    problem_detail: Option<String>,
) -> TaskLaunch {
    let admission_wait = || {
        orch.launch_admission_waits
            .get(job_id)
            .map(|wait| wait.describe())
    };
    if status == "pending" {
        TaskLaunch::WaitingToStart {
            since_unix: created_at,
            stage: StartStage::Queued,
            detail: problem_detail.or_else(admission_wait),
        }
    } else {
        TaskLaunch::WaitingToStart {
            since_unix: started_at.unwrap_or(created_at),
            stage: StartStage::Preparing,
            detail: problem_detail
                .or_else(|| preparation_wait_detail(orch, job_id))
                .or_else(admission_wait),
        }
    }
}

/// Test-only fault hook: fail persisting packet `index` of a spawn on `run_id`,
/// optionally after running a concurrent advancement and dispatch first — the
/// interleaving in which another spawn materializes this batch's earlier packets
/// before the failure.
#[cfg(test)]
static PERSIST_FAULTS: std::sync::Mutex<Vec<(String, usize, bool)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
async fn injected_persist_fault(
    orch: &Orchestrator,
    run_id: &str,
    execution_id: &str,
    index: usize,
) -> Option<String> {
    let advance_first = {
        let mut faults = PERSIST_FAULTS.lock().unwrap();
        let position = faults
            .iter()
            .position(|(run, at, _)| run == run_id && *at == index)?;
        faults.remove(position).2
    };
    if advance_first {
        let ready =
            crate::execution::advancement::advance_execution_with_actions(orch, execution_id)
                .await
                .unwrap_or_default();
        let _ = dispatch_ready_agent_jobs(orch, ready).await;
    }
    Some("injected persistence failure".to_string())
}

/// Where a preparing child's branch preparation stands in the project store
/// lock's queue, in the words its node page uses. `None` unless it is actually
/// queued there.
fn preparation_wait_detail(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let (status, position, since_ms) = orch.branch_preparation_wait(job_id)?;
    let since = chrono::DateTime::from_timestamp(since_ms / 1_000, 0)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| (since_ms / 1_000).to_string());
    Some(crate::orchestrator::describe_preparation_wait(
        &status, position, &since,
    ))
}

/// Canonical ephemeral-call spawn pipeline (CAIRN-2481).
///
/// Each call is created directly as a node-less job+session+run (no packet ->
/// node expansion, no DAG advancement), then wrapped in a pre-materialized
/// `CallTool` packet so the SAME task wait/suspend/resume tail runs it: inline
/// wait, durable suspend on budget, or fire-and-forget `background`. The packet
/// is persisted BEFORE the session starts, so a fast-finishing call always finds
/// a packet to resume its parent through.
pub async fn spawn_call_packets(
    orch: &Orchestrator,
    input: SpawnCallPacketsInput<'_>,
) -> CallbackResponse {
    macro_rules! err {
        ($msg:expr) => {
            return CallbackResponse {
                result: $msg,
                ..Default::default()
            }
        };
    }

    if input.payloads.is_empty() {
        err!("No calls provided".to_string());
    }

    // Reject a malformed inline schema / unknown preset now, before creating any
    // run, so the caller sees the error at call-append time.
    for payload in input.payloads {
        if let Err(e) = crate::execution::delegation::resolve_delegated_output_contract(
            payload.output_schema.as_ref(),
        ) {
            err!(e);
        }
    }

    let Some(run_id) = input.run_id else {
        err!("Authenticated delegated request is missing its run ID".to_string());
    };
    let db = match crate::execution::routing::owning_db_for_run(&orch.db, run_id).await {
        Ok(db) => db,
        Err(error) => err!(error.to_string()),
    };
    let parent_ctx = match lookup_run_context(&db, run_id).await {
        Ok(ctx) => ctx,
        Err(e) => err!(e),
    };
    let execution_id = match ensure_task_execution_context(orch, &parent_ctx).await {
        Ok(execution_id) => execution_id,
        Err(e) => err!(e),
    };

    let parent_tool_use_id = input.parent_tool_use_id;
    let multiple = input.payloads.len() > 1;
    let mut materialized: Vec<MaterializedTask> = Vec::with_capacity(input.payloads.len());

    // Journaled replay (CAIRN-2498) is scoped to a workflow harness's background
    // `agent()` calls: only there does a restart re-run the SAME run_id with the
    // same dispatch ordinals, which is the sole reader of the journal. The
    // detection is gated on `background` so an ordinary inline call never pays
    // for it and its response shape stays bit-for-bit unchanged.
    let parent_is_workflow = input.background
        && crate::execution::jobs::is_workflow_agent_config(
            select_optional_text(
                &db,
                "SELECT agent_config_id FROM jobs WHERE id = ?1",
                &parent_ctx.job_id,
            )
            .await
            .ok()
            .flatten()
            .as_deref(),
        );
    // The journal is per-machine private state, so it always reads/writes the
    // private DB even when the workflow run itself lives in a team replica.
    let journal_db = orch.db.local.clone();
    // Bodies of journal cache hits, replayed inline instead of spawning a call.
    let mut memo_bodies: Vec<String> = Vec::new();

    for (idx, payload) in input.payloads.iter().enumerate() {
        let task_index = payload
            .task_index
            .or(if multiple { Some(idx as i32) } else { None });

        // Journal check: a workflow-parented call at a known ordinal short-
        // circuits on a prompt-hash match (memo hit, no spawn), and otherwise
        // records the journal key so the live call is journaled on completion.
        let journal_link = if parent_is_workflow {
            if let Some(ordinal) = payload.ordinal {
                let prompt_hash = crate::workflow_journal::hash_prompt(&payload.prompt);
                match crate::workflow_journal::get_entry(&journal_db, &parent_ctx.run_id, ordinal)
                    .await
                {
                    Ok(Some(entry)) if entry.prompt_hash == prompt_hash => {
                        // Cache hit: replay the memoized body (or the failure
                        // sentinel) without spawning a call.
                        memo_bodies.push(
                            entry
                                .result_json
                                .unwrap_or_else(|| CALL_FAILED_SENTINEL.to_string()),
                        );
                        continue;
                    }
                    // Cache miss or prompt mismatch: run live, overwrite on
                    // completion.
                    _ => Some(crate::workflow_journal::CallLink {
                        workflow_run_id: parent_ctx.run_id.clone(),
                        ordinal,
                        prompt_hash,
                    }),
                }
            } else {
                None
            }
        } else {
            None
        };

        // Already validated above; unwrap the resolved contract.
        let contract = match crate::execution::delegation::resolve_delegated_output_contract(
            payload.output_schema.as_ref(),
        ) {
            Ok(contract) => contract,
            Err(e) => err!(e),
        };

        // 1. Create the run's rows + transcript seed (no session yet).
        let prepared = match prepare_call_run(
            orch,
            CreateCallRunInput {
                parent_job_id: parent_ctx.job_id.clone(),
                execution_id: Some(execution_id.clone()),
                subagent_type: payload.subagent_type.clone(),
                description: payload.description.clone(),
                prompt: payload.prompt.clone(),
                models: payload.models.clone(),
                output_contract: contract.clone(),
                branch_policy: payload.branch_policy,
                label: payload.label.clone(),
                phase: payload.phase.clone(),
                parent_tool_use_id: parent_tool_use_id.map(str::to_string),
                task_index,
                workflow_journal_link: journal_link,
            },
        ) {
            Ok(prepared) => prepared,
            Err(e) => err!(e),
        };

        // 2. Persist the call packet BEFORE the session starts (close the
        //    fast-finish resume race). Packet cwd is non-authoritative; run ID
        //    carries identity and session start recreates the scratch residence.
        let cwd_for_packet = "";
        let packet = match persist_call_packet(
            orch,
            &execution_id,
            &parent_ctx,
            &prepared.agent_config.id,
            &payload.description,
            &payload.prompt,
            cwd_for_packet,
            contract.clone(),
            &prepared.job_id,
            parent_tool_use_id,
            payload.models.as_deref(),
            task_index,
            input.background,
        )
        .await
        {
            Ok(packet) => packet,
            Err(e) => err!(e),
        };

        // 3. Start the backend session now that the packet exists.
        if let Err(e) = start_call_run(orch, &prepared) {
            err!(e);
        }

        let schema_type = contract.artifact_name();
        materialized.push(MaterializedTask {
            packet,
            job_id: prepared.job_id,
            description: payload.description.clone(),
            schema_type,
            launch: None,
        });
    }
    // Every call is persisted and started: the appends' effect, ahead of any
    // wait for their results.
    crate::dispatch::note_effect_landed(None, None);

    if input.background {
        // Ordinary (non-workflow) callers never journal, so their response is
        // built by the unchanged path — bit-for-bit identical. Only a workflow
        // caller with at least one memo hit takes the memo-aware response.
        if memo_bodies.is_empty() {
            return background_task_response(orch, &parent_ctx, &materialized).await;
        }
        return background_call_response_with_memos(orch, &parent_ctx, &materialized, &memo_bodies)
            .await;
    }

    let owns_turn_loop = input
        .run_id
        .map(|run_id| orch.process_state.run_owns_turn_loop(run_id))
        .unwrap_or(false);
    if owns_turn_loop {
        return suspend_parent_for_owned_loop(orch, &parent_ctx, &materialized);
    }

    wait_for_tasks_completion(
        orch,
        &parent_ctx,
        &db,
        materialized,
        INLINE_DURABLE_WAIT_BUDGET,
    )
    .await
}

/// The failure sentinel a journaled call failure replays as, mirroring
/// `resources::node::CALL_WAIT_FAILED` and the harness client's constant. A
/// memo hit whose stored result is a failure carries this body so `agent()`
/// resolves to `null`.
pub const CALL_FAILED_SENTINEL: &str = "__CAIRN_CALL_FAILED__";

/// One-line prefix marking a journal-replayed result in the calls-append
/// response. The harness detects this before parsing a call URI and reads the
/// memoized body directly, so a memo hit never spawns or polls a call. The body
/// after the prefix is a JSON-encoded string (the raw artifact JSON or the
/// failure sentinel), single-lined so a multi-line artifact never breaks
/// parsing. Kept in lockstep with `packages/harness/src/client.ts`.
pub const CALL_MEMO_RESULT_PREFIX: &str = "__CAIRN_MEMO_RESULT__";

/// Background calls-append response for a workflow caller with journal hits:
/// each memo hit emits a `__CAIRN_MEMO_RESULT__` line carrying the memoized
/// body, each live call the usual spawned-URI line. Reached only from a
/// workflow parent, so an ordinary caller's response is never reshaped.
async fn background_call_response_with_memos(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
    memo_bodies: &[String],
) -> CallbackResponse {
    let db = crate::execution::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let mut lines = Vec::with_capacity(memo_bodies.len() + materialized.len());
    for body in memo_bodies {
        let encoded = serde_json::to_string(body).unwrap_or_else(|_| "\"\"".to_string());
        lines.push(format!("{CALL_MEMO_RESULT_PREFIX} {encoded}"));
    }
    for task in materialized {
        let uri = task_artifact_uri(&db, &task.job_id).await;
        lines.push(format!(
            "- {} ({})",
            uri.unwrap_or_else(|| "<artifact pending>".to_string()),
            task.description
        ));
    }
    CallbackResponse {
        result: format!(
            "Spawned {} background call(s), {} replayed from journal:\n{}",
            materialized.len(),
            memo_bodies.len(),
            lines.join("\n")
        ),
        ..Default::default()
    }
}

/// Owned-loop (OpenRouter) variant of `suspend_parent_for_tasks`: yield the
/// parent on its dependency anchor so completion-resume works, then request a
/// structured suspend on the parent run. Unlike the warm-process path it does
/// NOT schedule the deferred durable suspend (which interrupts the process) —
/// the owned loop finalizes the run itself after this returns.
fn suspend_parent_for_owned_loop(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
) -> CallbackResponse {
    let first = &materialized[0];
    let summary = if materialized.len() == 1 {
        format!("Delegated task '{}'", materialized[0].description)
    } else {
        format!("{} delegated tasks", materialized.len())
    };
    let parked = prepare_parent_for_delegated_wait(orch, parent_ctx, &first.packet);
    owe_batch_by_notice(orch, materialized);
    match parked {
        Ok(DelegatedWaitPark::Superseded) => {
            deliver_owed_batch_if_settled(orch.clone(), first.job_id.clone());
            return superseded_wait_response(parent_ctx, &summary);
        }
        Ok(DelegatedWaitPark::Parked) => {}
        Err(error) => {
            log::warn!(
                "Failed to prepare owned-loop delegated wait for parent job {}: {}",
                parent_ctx.job_id,
                error
            );
            deliver_owed_batch_if_settled(orch.clone(), first.job_id.clone());
        }
    }
    orch.process_state
        .request_suspend(&parent_ctx.run_id, SuspendKind::DelegatedTask);
    CallbackResponse {
        result: format!("{summary} {DELEGATED_TASKS_SUSPENDED_SUFFIX}"),
        ..Default::default()
    }
}

/// Fire-and-forget response for `background` spawns: return task URIs without
/// yielding the parent turn. The child still runs; its result is later readable
/// via the task artifact URI and the node `tasks` collection.
async fn background_task_response(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
) -> CallbackResponse {
    let db = crate::execution::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let mut lines = Vec::with_capacity(materialized.len());
    let mut last_uri = None;
    for task in materialized {
        let uri = task_artifact_uri(&db, &task.job_id).await;
        if uri.is_some() {
            last_uri = uri.clone();
        }
        let mut line = format!(
            "- {} ({})",
            uri.unwrap_or_else(|| "<artifact pending>".to_string()),
            task.description
        );
        if let Some(note) = task.launch.as_ref().and_then(TaskLaunch::waiting_note) {
            line.push_str(" — ");
            line.push_str(&note);
        }
        lines.push(line);
    }
    let artifact_uri = if materialized.len() == 1 {
        last_uri
    } else {
        None
    };
    CallbackResponse {
        result: format!(
            "Spawned {} background task(s); results will appear at:\n{}",
            materialized.len(),
            lines.join("\n")
        ),
        artifact_uri,
        ..Default::default()
    }
}

/// How often an inline wait re-reads its children with no completion broadcast.
///
/// The broadcast is only a hint that something settled. A child can become
/// terminal on a path that sends none — cancelled before it ever started, or a
/// start failure whose run row could not be written — and an inline wait must
/// still see it inside its budget rather than park on a child that is already
/// done.
const INLINE_WAIT_RECHECK: Duration = Duration::from_secs(1);

/// Wait inline until every delegated child has settled; if the budget expires,
/// durably suspend the parent once so it resumes from the real combined child
/// results.
///
/// Settledness is read from each child's job (with its latest run as the
/// fallback), never from a set of run ids, so a child that had no run when the
/// spawn answered is waited on exactly like one that did.
async fn wait_for_tasks_completion(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    db: &LocalDb,
    materialized: Vec<MaterializedTask>,
    budget: Duration,
) -> CallbackResponse {
    // Subscribe before the first read so a completion between the read and the
    // wait is not missed.
    let mut rx = orch.run_completions.subscribe();
    let all_settled = async {
        loop {
            let mut settled = true;
            for task in &materialized {
                if !task_has_settled(db, &task.job_id).await {
                    settled = false;
                    break;
                }
            }
            if settled {
                return true;
            }
            match tokio::time::timeout(INLINE_WAIT_RECHECK, rx.recv()).await {
                Ok(Err(broadcast::error::RecvError::Closed)) => return false,
                Ok(Ok(_)) | Ok(Err(broadcast::error::RecvError::Lagged(_))) | Err(_) => {}
            }
        }
    };
    match tokio::time::timeout(budget, all_settled).await {
        Ok(true) => {
            // The children settled inside the budget, but an answer only
            // reaches the agent while the turn that made the call is still
            // running. A turn the provider already ended would lose it.
            if let Some(anchor) = materialized[0].packet.parent_turn_id.as_deref() {
                let parent_db =
                    crate::execution::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
                        .await
                        .unwrap_or_else(|_| orch.db.local.clone());
                if !spawning_turn_receives_answer(&parent_db, &parent_ctx.job_id, anchor).await {
                    owe_batch_by_notice(orch, &materialized);
                    deliver_owed_batch_if_settled(orch.clone(), materialized[0].job_id.clone());
                    let summary = if materialized.len() == 1 {
                        format!("Delegated task '{}'", materialized[0].description)
                    } else {
                        format!("{} delegated tasks", materialized.len())
                    };
                    return superseded_wait_response(parent_ctx, &summary);
                }
            }
            // A task the operator's Stop parked answers this call as parked,
            // and its eventual result is owed by notice. The report is claimed
            // before the batch is owed: the notice path acts only on an owed
            // batch, and then finds the parent already told.
            let mut parked = false;
            for task in &materialized {
                if let Some(park) = super::operator_park::current_park(db, &task.job_id).await {
                    // This call's own answer carries the park, returned below
                    // in this process: claimed and delivered together.
                    if super::operator_park::claim_park_report(db, &park.id).await {
                        super::operator_park::mark_parks_delivered(
                            db,
                            std::slice::from_ref(&park.id),
                        )
                        .await;
                    }
                    parked = true;
                }
            }
            if parked {
                owe_batch_by_notice(orch, &materialized);
            }
            build_tasks_response(orch, parent_ctx, &materialized).await
        }
        _ => suspend_parent_for_tasks(orch, parent_ctx, &materialized).await,
    }
}

/// Record that the call is returning without the batch's result, so the
/// completion path owes it to the parent. A batch answered inline is never
/// marked, and is therefore never delivered a second time.
fn owe_batch_by_notice(orch: &Orchestrator, materialized: &[MaterializedTask]) {
    mark_owed_by_notice(
        orch,
        materialized
            .iter()
            .map(|task| (task.job_id.clone(), task.packet.id.clone()))
            .collect(),
    );
}

/// Yield the parent turn once and schedule the durable suspend for a task batch.
/// The real combined results are delivered on resume via
/// `resume_suspended_parent_after_task_completion`.
async fn suspend_parent_for_tasks(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
) -> CallbackResponse {
    let first = &materialized[0];
    let turn_owner = first.packet.parent_turn_id.as_deref().and_then(|turn_id| {
        orch.process_state
            .capture_turn_owner(&parent_ctx.run_id, turn_id)
    });
    let parked = prepare_parent_for_delegated_wait(orch, parent_ctx, &first.packet);
    // However the wait ends up, this call does not carry the batch's result.
    owe_batch_by_notice(orch, materialized);
    match &parked {
        // Only a parked spawning turn is interrupted: a superseded one has
        // nothing to park, and the turn now running is not this wait's. The
        // park's own re-check delivers a child that settled meanwhile.
        Ok(DelegatedWaitPark::Parked) => schedule_deferred_parent_suspend_for_delegated_wait(
            orch.clone(),
            parent_ctx.run_id.clone(),
            parent_ctx.job_id.clone(),
            first.job_id.clone(),
            turn_owner,
        ),
        Ok(DelegatedWaitPark::Superseded) => {
            deliver_owed_batch_if_settled(orch.clone(), first.job_id.clone());
        }
        Err(error) => {
            log::warn!(
                "Failed to prepare durable wait for parent job {}: {}",
                parent_ctx.job_id,
                error
            );
            deliver_owed_batch_if_settled(orch.clone(), first.job_id.clone());
        }
    }
    // Name the address each task was actually minted at. A task's slug is
    // derived from its description rather than being the description
    // (`derive_unique_task_slug` takes the first two words), so a caller holding
    // only what it wrote cannot predict it — and could not address the task it
    // had just spawned. The marker stays last: it is the hand-off the agent and
    // the transcript both key on.
    let db = crate::execution::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let mut homes = Vec::with_capacity(materialized.len());
    for task in materialized {
        if let Ok(Some(home)) = crate::jobs::queries::home_uri_for_job(&db, &task.job_id).await {
            homes.push(home);
        }
    }
    let at = if homes.is_empty() {
        String::new()
    } else {
        format!(" ({})", homes.join(", "))
    };
    let summary = if materialized.len() == 1 {
        format!("Delegated task '{}'{at}", materialized[0].description)
    } else {
        format!("{} delegated tasks{at}", materialized.len())
    };
    if matches!(parked, Ok(DelegatedWaitPark::Superseded)) {
        return superseded_wait_response(parent_ctx, &summary);
    }
    CallbackResponse {
        result: format!("{summary} {DELEGATED_TASKS_SUSPENDED_PARENT_SUFFIX}"),
        ..Default::default()
    }
}

/// The answer to a task call whose turn had already ended when the call
/// finished waiting. Nothing parks, and the batch is owed by notice: its
/// settled result reaches the parent as a `tasks:` push in whatever turn it is
/// in.
fn superseded_wait_response(parent_ctx: &ParentRunContext, summary: &str) -> CallbackResponse {
    log::info!(
        "Delegated wait of parent job {} outlived its spawning turn; its result will arrive as a notice",
        parent_ctx.job_id
    );
    CallbackResponse {
        result: format!(
            "{summary}: the turn that spawned it has ended, so its result will arrive as a \
             notice once it settles."
        ),
        ..Default::default()
    }
}

/// Canonical workflow-invocation spawn pipeline (CAIRN-2487).
///
/// A workflow `run` target is delegation-shaped like a call, but its process is a
/// supervised `bun <script>` instead of an agent session. It creates the
/// node-less workflow run, wraps it in a pre-materialized `CallTool` packet, and
/// runs the SAME wait/suspend/resume tail: the caller suspends after the inline
/// budget and resumes with the workflow's output artifact when the process
/// finalizes. `background` returns the workflow URI immediately and wakes the
/// caller on completion.
pub async fn spawn_workflow_packets(
    orch: &Orchestrator,
    input: SpawnWorkflowPacketsInput<'_>,
) -> CallbackResponse {
    macro_rules! err {
        ($msg:expr) => {
            return CallbackResponse {
                result: $msg,
                ..Default::default()
            }
        };
    }

    // Reject a malformed inline schema / unknown preset now, before creating the
    // run, so the caller sees the error at invocation time.
    let contract = match crate::execution::delegation::resolve_delegated_output_contract(
        input.output_schema.as_ref(),
    ) {
        Ok(contract) => contract,
        Err(e) => err!(e),
    };

    let Some(run_id) = input.run_id else {
        err!("Authenticated delegated request is missing its run ID".to_string());
    };
    let db = match crate::execution::routing::owning_db_for_run(&orch.db, run_id).await {
        Ok(db) => db,
        Err(error) => err!(error.to_string()),
    };
    let parent_ctx = match lookup_run_context(&db, run_id).await {
        Ok(ctx) => ctx,
        Err(e) => err!(e),
    };
    let execution_id = match ensure_task_execution_context(orch, &parent_ctx).await {
        Ok(execution_id) => execution_id,
        Err(e) => err!(e),
    };

    let parent_tool_use_id = input.parent_tool_use_id;
    let description = format!("Workflow: {}", input.workflow_id);

    // 1. Create the node-less workflow run's rows + turn (no process yet).
    let prepared = match prepare_workflow_run(
        orch,
        CreateWorkflowRunInput {
            parent_job_id: Some(parent_ctx.job_id.clone()),
            project_id: None,
            issue_id: None,
            base_branch: None,
            execution_id: Some(execution_id.clone()),
            workflow_id: input.workflow_id.to_string(),
            script_path: input.script_path.clone(),
            description: description.clone(),
            args_json: input.args_json.clone(),
            output_contract: contract.clone(),
            branch_policy: input.branch_policy,
            label: None,
            phase: None,
            parent_tool_use_id: parent_tool_use_id.map(str::to_string),
            task_index: None,
        },
    ) {
        Ok(prepared) => prepared,
        Err(e) => err!(e),
    };

    // 2. Persist the call packet BEFORE the process starts (close the fast-finish
    //    resume race); `result_artifact_job_id` = the workflow job so completion
    //    resume finds this packet by it.
    let cwd_for_packet = "";
    let packet = match persist_call_packet(
        orch,
        &execution_id,
        &parent_ctx,
        "workflow",
        &description,
        &input.args_json,
        cwd_for_packet,
        contract.clone(),
        &prepared.job_id,
        parent_tool_use_id,
        None,
        None,
        input.background,
    )
    .await
    {
        Ok(packet) => packet,
        Err(e) => err!(e),
    };

    // 3. Spawn the supervised bun process now that the packet exists.
    if let Err(e) = start_workflow_run(orch, &prepared).await {
        err!(e);
    }

    let materialized = vec![MaterializedTask {
        packet,
        job_id: prepared.job_id.clone(),
        description,
        schema_type: contract.artifact_name(),
        launch: None,
    }];

    if input.background {
        return background_task_response(orch, &parent_ctx, &materialized).await;
    }
    let owns_turn_loop = input
        .run_id
        .map(|run_id| orch.process_state.run_owns_turn_loop(run_id))
        .unwrap_or(false);
    if owns_turn_loop {
        return suspend_parent_for_owned_loop(orch, &parent_ctx, &materialized);
    }
    wait_for_tasks_completion(
        orch,
        &parent_ctx,
        &db,
        materialized,
        INLINE_DURABLE_WAIT_BUDGET,
    )
    .await
}

/// Build the combined inline response once all delegated children have settled.
///
/// Each child's run is resolved now rather than taken from the spawn, so a
/// child that started after the spawn answered — or never started at all —
/// renders from what actually happened.
async fn build_tasks_response(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
) -> CallbackResponse {
    let db = crate::execution::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    if materialized.len() == 1 {
        let task = &materialized[0];
        return build_task_callback_response(
            &db,
            &task.job_id,
            &task.description,
            &task.schema_type,
        )
        .await;
    }

    let mut sections = Vec::with_capacity(materialized.len());
    for (index, task) in materialized.iter().enumerate() {
        let response =
            build_task_callback_response(&db, &task.job_id, &task.description, &task.schema_type)
                .await;
        sections.push(format!(
            "## Task {}: {}\n\n{}",
            index + 1,
            task.description,
            response.result
        ));
    }
    CallbackResponse {
        result: sections.join("\n\n---\n\n"),
        ..Default::default()
    }
}

/// A task whose child job exists but has not started, and a task whose child
/// fails before it ever had a run: both are reported for what they are, and a
/// parent waiting on them is answered.
/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod unstarted_child_testing {
    use super::*;

    use crate::effects::executor::EffectExecutor;
    use crate::effects::types::EffectResult;
    use crate::execution::delegation::runtime::resume::background_completion_testing::{
        seed, test_orchestrator,
    };
    use crate::execution::delegation::DelegatedTaskSessionMode;
    use cairn_platform::stack::BoxFuture;
    use cairn_workflow::runtime::Workload;
    use std::sync::{Arc, Mutex};

    /// Records each start request and starts nothing, so a created child job
    /// stays queued exactly as it does behind a busy runner.
    #[derive(Default)]
    pub struct HoldingExecutor {
        pub started: Mutex<Vec<String>>,
    }

    impl EffectExecutor for HoldingExecutor {
        fn execute<'a>(
            &'a self,
            _orch: &'a Orchestrator,
            effect: Workload,
        ) -> BoxFuture<'a, Result<Option<EffectResult>, String>> {
            Box::pin(async move {
                if let Workload::AgentJobs { jobs, .. } = effect {
                    self.started
                        .lock()
                        .unwrap()
                        .extend(jobs.into_iter().map(|job| job.id));
                }
                Ok(None)
            })
        }
    }

    /// An issue-node parent (`j-parent`, run `run-parent`) mid-turn on `T1`,
    /// an `Explore` agent, and an executor that never starts a child.
    pub async fn parent_fixture(db_name: &str) -> (Orchestrator, Arc<HoldingExecutor>) {
        let executor = Arc::new(HoldingExecutor::default());
        let orch = parent_fixture_with(db_name, executor.clone()).await;
        (orch, executor)
    }

    pub async fn parent_fixture_with(
        db_name: &str,
        executor: Arc<dyn EffectExecutor>,
    ) -> Orchestrator {
        let db = crate::storage::migrated_test_db(db_name).await;
        seed(&db, &[]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-parent','j-parent','i','p','session-parent','live','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('T1','session-parent','run-parent','j-parent',1,'running','initial',1,1,1);
             UPDATE jobs
                SET current_session_id='session-parent', current_turn_id='T1',
                    agent_config_id='Builder', model='gpt-5.6-sol'
              WHERE id='j-parent';",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        std::fs::write(
            orch.config_dir.join("agents").join("explore.md"),
            "---\nname: Explore\ndescription: Reads code\n---\n\nExplore the code.\n",
        )
        .unwrap();
        assert!(orch.set_executor(executor).is_ok());
        orch
    }

    pub fn explore_payload(description: &str) -> DelegatedTaskPayload {
        DelegatedTaskPayload {
            description: description.to_string(),
            prompt: "Trace how executors are placed.".to_string(),
            subagent_type: "Explore".to_string(),
            models: None,
            session: DelegatedTaskSessionMode::New,
            task_index: None,
            output_schema: None,
        }
    }

    pub async fn text(orch: &Orchestrator, sql: &str) -> Option<String> {
        orch.db
            .local
            .query_opt_text(sql.to_string(), ())
            .await
            .unwrap()
    }

    pub async fn count(orch: &Orchestrator, sql: &str) -> i64 {
        orch.db
            .local
            .query_opt_i64(sql.to_string(), ())
            .await
            .unwrap()
            .unwrap_or(0)
    }

    pub async fn spawn(
        orch: &Orchestrator,
        payloads: &[DelegatedTaskPayload],
        budget: Duration,
    ) -> TaskSpawnOutcome {
        spawn_task_packets_within(
            orch,
            SpawnTaskPacketsInput {
                run_id: Some("run-parent"),
                cwd: "/tmp",
                payloads,
                parent_tool_use_id: Some("tool-write"),
                background: false,
            },
            budget,
        )
        .await
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod unstarted_child_tests {
    pub use super::unstarted_child_testing::*;
    use super::*;
    use crate::agent_process::process::RunHandle;
    use crate::effects::executor::EffectExecutor;
    use crate::effects::types::{EffectResult, WorkflowEffect};
    use cairn_platform::stack::BoxFuture;
    use cairn_workflow::runtime::Workload;
    use std::sync::{Arc, Mutex};
    pub const ANCHOR: &str = "T1";
    /// Refuses every start, as a runner that cannot take work would.
    pub struct RefusingExecutor;
    impl EffectExecutor for RefusingExecutor {
        fn execute<'a>(
            &'a self,
            _orch: &'a Orchestrator,
            _effect: Workload,
        ) -> BoxFuture<'a, Result<Option<EffectResult>, String>> {
            Box::pin(async move { Err("the runner refused the start".to_string()) })
        }
    }
    /// Starts nothing, and answers every executed action as complete — which
    /// feeds a cascading `AdvanceDag` back into the effect loop.
    #[derive(Default)]
    pub struct NestingExecutor {
        pub actions: Mutex<usize>,
    }
    impl EffectExecutor for NestingExecutor {
        fn execute<'a>(
            &'a self,
            _orch: &'a Orchestrator,
            effect: Workload,
        ) -> BoxFuture<'a, Result<Option<EffectResult>, String>> {
            Box::pin(async move {
                match effect {
                    Workload::Action { execution_id, .. } => {
                        *self.actions.lock().unwrap() += 1;
                        Ok(Some(EffectResult::ActionComplete { execution_id }))
                    }
                    _ => Ok(None),
                }
            })
        }
    }
    /// Add a ready action node, fed by a trigger, with the given config.
    pub async fn add_ready_action_node(orch: &Orchestrator, config: Option<serde_json::Value>) {
        let db = orch.db.local.clone();
        let mut snapshot: serde_json::Value = serde_json::from_str(
            &db.query_opt_text("SELECT snapshot FROM executions WHERE id = 'e'", ())
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let mut action = serde_json::json!({
            "id": "ready-action",
            "nodeType": "action",
            "name": "ready action",
            "position": { "x": 0.0, "y": 0.0 }
        });
        if let Some(config) = config {
            action["actionConfig"] = config;
        }
        let nodes = snapshot["recipe"]["nodes"].as_array_mut().unwrap();
        nodes.push(serde_json::json!({
            "id": "ready-trigger",
            "nodeType": "trigger",
            "name": "ready trigger",
            "position": { "x": 0.0, "y": 0.0 }
        }));
        nodes.push(action);
        snapshot["recipe"]["edges"]
            .as_array_mut()
            .unwrap()
            .push(serde_json::json!({
                "id": "ready-edge",
                "edgeType": "control",
                "sourceNodeId": "ready-trigger",
                "sourceHandle": "control-out",
                "targetNodeId": "ready-action",
                "targetHandle": "control-in"
            }));
        db.execute(
            "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
            (snapshot.to_string(),),
        )
        .await
        .unwrap();
    }
    /// Add a ready action node whose missing config makes advancement fail
    /// after it has already claimed the ready delegated jobs.
    pub async fn break_advancement_after_its_claim(orch: &Orchestrator) {
        add_ready_action_node(orch, None).await;
    }
    /// Register the parent's live codex process so it can be parked and
    /// resumed through the real durable-wait path.
    /// The parent's scripted provider requests, and its provider turn id.
    pub type ParentProcess = (
        Arc<Mutex<Vec<serde_json::Value>>>,
        Arc<Mutex<Option<String>>>,
    );
    pub fn register_parent_process(orch: &Orchestrator) -> ParentProcess {
        let (stdin, requests, provider_turn) =
            crate::backends::codex::scripted_delegated_wait_stdin_for_test(
                "native-thread",
                "provider-parent",
            );
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(stdin))),
            Some("session-parent".into()),
            Some("j-parent".into()),
        );
        handle.backend = Some("codex".into());
        handle.model = Some("gpt-5.6-sol".into());
        handle.begin_turn(ANCHOR);
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-parent".into(), handle);
        orch.process_state
            .set_current_turn_id("run-parent", Some(ANCHOR));
        (requests, provider_turn)
    }
    /// Make `job` a task mid-turn on a live provider process: an open session,
    /// a `live` run `run-<name>` on turn `turn-<name>`, and a registered codex
    /// process whose every app-server request is recorded and answered.
    /// Returns those requests.
    pub async fn register_live_task_process(
        orch: &Orchestrator,
        job: &str,
        name: &str,
    ) -> Arc<Mutex<Vec<serde_json::Value>>> {
        let (session, run, turn) = (
            format!("session-{name}"),
            format!("run-{name}"),
            format!("turn-{name}"),
        );
        orch.db
            .local
            .execute_script(format!(
                "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
                   VALUES('{session}','{job}','codex','thread-{name}','open',1,3,3);
                 INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,started_at,updated_at)
                   VALUES('{run}','{job}','i','p','{session}','live','resume',3,3,3);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
                   VALUES('{turn}','{session}','{run}','{job}',1,'running','initial',3,3,3);
                 UPDATE jobs SET status='running', started_at=3,
                        current_session_id='{session}', current_turn_id='{turn}'
                  WHERE id='{job}';"
            ))
            .await
            .unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = Arc::new(
            cairn_models::codex::app_server::AppServerClient::for_test_responding(
                |request| {
                    Ok(match request["method"].as_str() {
                        Some("thread/goal/get") => serde_json::json!({"result": {"goal": null}}),
                        _ => serde_json::Value::Null,
                    })
                },
                requests.clone(),
            ),
        );
        let stdin = cairn_models::session::codex::CodexControl::new(
            client,
            format!("thread-{name}"),
            "/tmp/project".to_string(),
            None,
            None,
            None,
            Arc::new(Mutex::new(Some(format!("provider-{name}")))),
        );
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(Box::new(stdin)))),
            Some(session),
            Some(job.to_string()),
        );
        handle.backend = Some("codex".into());
        handle.model = Some("gpt-5.6-sol".into());
        handle.begin_turn(&turn);
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register(run.clone(), handle);
        orch.process_state.set_current_turn_id(&run, Some(&turn));
        requests
    }
    pub async fn successor_count(orch: &Orchestrator) -> i64 {
        count(
            orch,
            "SELECT COUNT(*) FROM turns WHERE predecessor_id = 'T1' AND start_reason = 'dependency_unblock'",
        )
        .await
    }
    /// The tool result the wake delivered to the spawning call. Delivery is
    /// stored after the successor turn is claimed, so wait for it.
    pub async fn delivered_tool_result(orch: &Orchestrator) -> Option<String> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(result) = stored_tool_result(orch).await {
                return Some(result);
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    pub async fn stored_tool_result(orch: &Orchestrator) -> Option<String> {
        let data = text(
            orch,
            "SELECT data FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
             AND json_extract(data,'$.toolUseId')='tool-write'",
        )
        .await?;
        let event: serde_json::Value = serde_json::from_str(&data).unwrap();
        event["toolResult"].as_str().map(str::to_string)
    }
    /// Wait until the deferred park has interrupted the parent's provider turn
    /// and its post-park resume check has run.
    pub async fn await_park(requests: &Arc<Mutex<Vec<serde_json::Value>>>) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request["method"] == "turn/interrupt")
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the parent was never parked: {:?}",
                requests.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    pub async fn await_successor(orch: &Orchestrator) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while successor_count(orch).await == 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the parked parent was never woken"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Let a duplicate wake, if there were one, land before counting.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    /// Spawn one blocking task whose child stays queued, then return the
    /// parent parked on it and the child's job id.
    pub async fn spawn_and_park(
        db_name: &str,
    ) -> (Orchestrator, String, Arc<Mutex<Vec<serde_json::Value>>>) {
        let (orch, executor) = parent_fixture(db_name).await;
        let (requests, provider_turn) = register_parent_process(&orch);

        let outcome = spawn(
            &orch,
            &[explore_payload("map the fleet")],
            Duration::from_millis(200),
        )
        .await;

        assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
        assert_eq!(outcome.spawned.len(), 1);
        let task = &outcome.spawned[0];
        assert_eq!(task.index, 0);
        assert!(
            matches!(
                task.launch,
                TaskLaunch::WaitingToStart {
                    stage: StartStage::Preparing,
                    ..
                }
            ),
            "{:?}",
            task.launch
        );
        assert!(
            task.task_uri
                .as_deref()
                .is_some_and(|uri| uri.starts_with("cairn://p/prj/7/1/builder/task/")),
            "{:?}",
            task.task_uri
        );
        assert_eq!(
            *executor.started.lock().unwrap(),
            vec![task.job_id.clone()],
            "the child was created and handed to the runner"
        );
        let response = outcome.response.expect("a spawned task has blocking text");
        assert!(
            response
                .result
                .ends_with(DELEGATED_TASKS_SUSPENDED_PARENT_SUFFIX),
            "{}",
            response.result
        );
        assert_eq!(
            text(
                &orch,
                "SELECT state || '/' || yield_reason FROM turns WHERE id = 'T1'"
            )
            .await
            .as_deref(),
            Some("yielded/dependency_wait")
        );

        await_park(&requests).await;
        *provider_turn.lock().unwrap() = None;
        assert_eq!(successor_count(&orch).await, 0, "nothing has settled yet");
        (orch, task.job_id.clone(), requests)
    }
    /// A child that fails before it ever had a run reaches the parent that
    /// spawned it, with the failure: through the resume of the turn parked on
    /// it, or, when the provider ended the spawning turn and a later turn
    /// became the head while the call was still waiting, as a `tasks:` notice
    /// that wakes the parent onto its real head. The notice comes whether the
    /// inline budget then ran out or the child settled inside it (cairn/7764).
    #[tokio::test(flavor = "multi_thread")]
    pub async fn start_failure_of_a_never_started_child_reaches_its_parent() {
        for settles_inside_budget in [false, true] {
            outlived_spawning_turn_delivers_by_notice(settles_inside_budget).await;
        }

        // The parent parked on its task.
        let (orch, child, _requests) = spawn_and_park("unstarted-child-start-failure.db").await;
        assert_eq!(
            count(
                &orch,
                &format!("SELECT COUNT(*) FROM runs WHERE job_id = '{child}'")
            )
            .await,
            0,
            "the child never had a run"
        );

        crate::execution::jobs::mark_job_start_failed(
            &orch,
            &orch.db.local,
            &child,
            "branch preparation failed: store unavailable",
            true,
        )
        .await;

        await_successor(&orch).await;
        assert_eq!(successor_count(&orch).await, 1);
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the wake delivers the failure to the spawning call");
        assert!(delivered.contains("failed"), "{delivered}");
    }
    /// cairn/9067: a host restart cut this task's turn and its resume gave up.
    /// The host committed the task's park and died before the detached wake
    /// told the spawner, so the park stands unreported. The next restart-resume
    /// pass answers the parked parent from the park, exactly once, and records
    /// the delivery only after the park's report.
    #[tokio::test(flavor = "multi_thread")]
    pub async fn a_restart_park_whose_wake_was_lost_answers_the_parked_parent_once() {
        let (orch, child, _requests) = spawn_and_park("restart-park-lost-wake.db").await;
        orch.db
            .local
            .execute_script(format!(
                "INSERT OR IGNORE INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                   VALUES('session-cut','{child}','codex','open',1,3,3);
                 INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,exit_reason,start_mode,
                                  created_at,started_at,updated_at)
                   VALUES('run-cut','{child}','i','p','session-cut','exited','runner_shutdown','fresh',3,3,4);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,
                                   created_at,started_at,ended_at,updated_at)
                   VALUES('turn-cut','session-cut','run-cut','{child}',1,'interrupted','initial',
                          'host_restart',3,3,4,4);
                 UPDATE jobs SET status='pending', started_at=3, current_session_id='session-cut',
                        current_turn_id='turn-cut' WHERE id='{child}';
                 INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
                   VALUES('given-up-cut','run-cut','session-cut','turn-cut',1,5,
                          'system:restart_resume_given_up',
                          '{{\"eventType\":\"system:restart_resume_given_up\",\"raw\":{{\"reason\":\"no executor could place it\",\"attempts\":10,\"permanent\":false}}}}',
                          5);
                 INSERT INTO task_parks(id,job_id,turn_id,parked_at,cause,reason)
                   VALUES('park-cut','{child}','turn-cut',5,'restart_resume_given_up',
                          'no executor could place it');"
            ))
            .await
            .unwrap();
        let pass = |now: i64| {
            let orch = orch.clone();
            async move {
                tokio::task::spawn_blocking(move || {
                    crate::runs::queries::resume_owed_restart_turns(&orch, now)
                })
                .await
                .unwrap()
            }
        };
        let told = "SELECT COUNT(*) FROM events WHERE turn_id = 'turn-cut'
                     AND event_type = 'system:restart_resume_told'";

        pass(1_000).await;
        await_successor(&orch).await;
        assert_eq!(successor_count(&orch).await, 1);
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the park answers the spawning call");
        assert!(delivered.contains("host restart"), "{delivered}");
        assert!(
            text(
                &orch,
                "SELECT CAST(reported_at AS TEXT) FROM task_parks WHERE id = 'park-cut'"
            )
            .await
            .is_some(),
            "the park is reported"
        );

        // The delivery is recorded once the report is seen, and nothing more
        // reaches the parent.
        pass(1_030).await;
        pass(1_060).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(count(&orch, told).await, 1);
        assert_eq!(successor_count(&orch).await, 1, "told exactly once");
    }
    /// cairn/9139: a delivery path claimed the park's report and its process
    /// died before the answer was persisted: `reported_at` is set by another
    /// process, nothing is delivered, no push, no tool result. The next pass
    /// releases the dead claim and answers the parked parent exactly once,
    /// and records the delivery.
    #[tokio::test(flavor = "multi_thread")]
    pub async fn a_park_claimed_by_a_dead_process_is_answered_once() {
        let (orch, child, _requests) = spawn_and_park("park-dead-claim.db").await;
        orch.db
            .local
            .execute_script(format!(
                "INSERT OR IGNORE INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                   VALUES('session-cut','{child}','codex','open',1,3,3);
                 INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,exit_reason,start_mode,
                                  created_at,started_at,updated_at)
                   VALUES('run-cut','{child}','i','p','session-cut','exited','runner_shutdown','fresh',3,3,4);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,
                                   created_at,started_at,ended_at,updated_at)
                   VALUES('turn-cut','session-cut','run-cut','{child}',1,'interrupted','initial',
                          'host_restart',3,3,4,4);
                 UPDATE jobs SET status='pending', started_at=3, current_session_id='session-cut',
                        current_turn_id='turn-cut' WHERE id='{child}';
                 INSERT INTO task_parks(id,job_id,turn_id,parked_at,cause,reason,reported_at,
                                        report_claimant)
                   VALUES('park-cut','{child}','turn-cut',5,'restart_resume_given_up',
                          'no executor could place it',6,'a-process-that-died');"
            ))
            .await
            .unwrap();
        let sweep = || {
            let orch = orch.clone();
            async move { boot_recovery(&orch).await.1 }
        };

        assert_eq!(sweep().await, 1, "the dead claim's task is woken again");
        await_successor(&orch).await;
        assert_eq!(successor_count(&orch).await, 1);
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the park answers the spawning call");
        assert!(delivered.contains("host restart"), "{delivered}");
        assert!(
            text(
                &orch,
                "SELECT CAST(delivered_at AS TEXT) FROM task_parks WHERE id = 'park-cut'"
            )
            .await
            .is_some(),
            "the answer is recorded as delivered"
        );

        assert_eq!(sweep().await, 0, "a delivered park is never answered again");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(successor_count(&orch).await, 1, "exactly one answer");
    }
    /// The boot recovery of answers a dead process owed, in boot order:
    /// (stranded markers adopted, park tasks woken).
    pub async fn boot_recovery(orch: &Orchestrator) -> (usize, usize) {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            (
                crate::execution::delegation::runtime::resume::resume_stranded_markers(&orch),
                crate::execution::delegation::runtime::operator_park::reconcile_undelivered_parks(
                    &orch,
                ),
            )
        })
        .await
        .unwrap()
    }
    /// A real parent parked on a task whose park a dead process claimed, with
    /// that process's resume marker heading the parent, committed in the same
    /// second this host booted, and no tool result stored.
    pub async fn strand_marker_with_dead_park_claim(orch: &Orchestrator, child: &str) {
        let boot = orch.boot_at;
        orch.db
            .local
            .execute_script(format!(
                "INSERT OR IGNORE INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                   VALUES('session-cut','{child}','codex','open',1,3,3);
                 INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,exit_reason,start_mode,
                                  created_at,started_at,updated_at)
                   VALUES('run-cut','{child}','i','p','session-cut','exited','runner_shutdown','fresh',3,3,4);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,
                                   created_at,started_at,ended_at,updated_at)
                   VALUES('turn-cut','session-cut','run-cut','{child}',1,'interrupted','initial',
                          'host_restart',3,3,4,4);
                 UPDATE jobs SET status='pending', started_at=3, current_session_id='session-cut',
                        current_turn_id='turn-cut' WHERE id='{child}';
                 INSERT INTO task_parks(id,job_id,turn_id,parked_at,cause,reason,reported_at,
                                        report_claimant)
                   VALUES('park-cut','{child}','turn-cut',5,'restart_resume_given_up',
                          'no executor could place it',6,'a-process-that-died');
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,
                                   start_reason,created_at,started_at,ended_at,updated_at)
                   SELECT 'marker-cut', t.session_id, NULL, t.job_id,
                          (SELECT MAX(sequence) + 1 FROM turns WHERE session_id = t.session_id),
                          'T1', 'complete', 'dependency_unblock', {boot}, NULL, {boot}, {boot}
                     FROM turns t WHERE t.id = 'T1';
                 UPDATE jobs SET current_turn_id='marker-cut', head_turn='resume_owed'
                  WHERE current_turn_id='T1';"
            ))
            .await
            .unwrap();
        assert!(
            stored_tool_result(orch).await.is_none(),
            "nothing was delivered"
        );
    }
    /// cairn/9139: the parked-parent path claimed the parent's resume marker
    /// and the park's report, then its process died before the tool result or
    /// the launch, in the same second the next host booted. The marker heads
    /// the parent, so no claim can be taken again and an owed notice defers to
    /// it. Boot adopts the marker: the spawning call is answered with the park
    /// exactly once, the park is recorded delivered, and a second boot finds
    /// nothing.
    #[tokio::test(flavor = "multi_thread")]
    pub async fn a_resume_marker_a_dead_process_committed_is_answered_once() {
        let (orch, child, _requests) = spawn_and_park("park-dead-marker.db").await;
        strand_marker_with_dead_park_claim(&orch, &child).await;

        let (adopted, _) = boot_recovery(&orch).await;
        assert_eq!(adopted, 1, "the stranded marker is adopted");
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the park answers the spawning call");
        assert!(delivered.contains("host restart"), "{delivered}");
        assert!(
            text(
                &orch,
                "SELECT CAST(delivered_at AS TEXT) FROM task_parks WHERE id = 'park-cut'"
            )
            .await
            .is_some(),
            "the answer is recorded as delivered"
        );

        assert_eq!(
            boot_recovery(&orch).await,
            (0, 0),
            "a delivered answer is never recovered again"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            successor_count(&orch).await,
            1,
            "one marker, never re-claimed"
        );
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
                 AND json_extract(data,'$.toolUseId')='tool-write'"
            )
            .await,
            1,
            "exactly one answer"
        );
    }
    /// A delivery whose preparation fails once (a read error after the marker
    /// and the park claim) keeps the marker owed and gives the park back. The
    /// next process sweep adopts it and answers the parent once, with no
    /// operator message.
    #[tokio::test(flavor = "multi_thread")]
    pub async fn a_resume_that_fails_to_prepare_once_is_answered_by_the_next_sweep() {
        let (orch, child, _requests) = spawn_and_park("park-prepare-fails.db").await;
        strand_marker_with_dead_park_claim(&orch, &child).await;
        let sweep = || {
            let orch = orch.clone();
            async move {
                tokio::task::spawn_blocking(move || {
                    crate::execution::delegation::runtime::resume::resume_stranded_markers(&orch)
                })
                .await
                .unwrap()
            }
        };

        orch.parent_resumes_in_flight.fail_next_prepare();
        assert_eq!(sweep().await, 1, "the marker is attempted");
        assert!(stored_tool_result(&orch).await.is_none());
        assert_eq!(
            text(
                &orch,
                "SELECT COALESCE(end_reason, 'owed') FROM turns WHERE id = 'marker-cut'"
            )
            .await
            .as_deref(),
            Some("owed"),
            "a failed preparation never retires the marker"
        );
        assert!(
            text(
                &orch,
                "SELECT CAST(delivered_at AS TEXT) FROM task_parks WHERE id = 'park-cut'"
            )
            .await
            .is_none(),
            "nothing is recorded delivered"
        );

        assert_eq!(sweep().await, 1, "the next sweep adopts it again");
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the park answers the spawning call");
        assert!(delivered.contains("host restart"), "{delivered}");
        assert!(text(
            &orch,
            "SELECT CAST(delivered_at AS TEXT) FROM task_parks WHERE id = 'park-cut'"
        )
        .await
        .is_some());
        assert_eq!(sweep().await, 0, "nothing is owed once it launched");
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM events WHERE run_id='run-parent' AND event_type='tool_result' \
                 AND json_extract(data,'$.toolUseId')='tool-write'"
            )
            .await,
            1,
            "exactly one answer"
        );
    }
    /// The provider ends the later turn too, and the parent's child fails
    /// before it ever started.
    pub async fn end_later_turn_and_fail_child(
        orch: &Orchestrator,
        provider_turn: &Arc<Mutex<Option<String>>>,
    ) {
        orch.db
            .local
            .execute(
                "UPDATE turns SET state='complete', ended_at=3, updated_at=3 WHERE id='T2'",
                (),
            )
            .await
            .unwrap();
        orch.process_state.set_current_turn_id("run-parent", None);
        *provider_turn.lock().unwrap() = None;
        let child = text(orch, "SELECT id FROM jobs WHERE parent_job_id = 'j-parent'")
            .await
            .expect("the child exists");
        crate::execution::jobs::mark_job_start_failed(
            orch,
            &orch.db.local,
            &child,
            "branch preparation failed: store unavailable",
            true,
        )
        .await;
    }
    /// One task spawned by a turn the provider ends while the call is still
    /// waiting: T2 becomes the head, and the child fails either after the
    /// budget ran out or inside it.
    pub async fn outlived_spawning_turn_delivers_by_notice(settles_inside_budget: bool) {
        let db_name = format!("unstarted-child-superseded-{settles_inside_budget}.db");
        let (orch, _executor) = parent_fixture(&db_name).await;
        let (requests, provider_turn) = register_parent_process(&orch);
        let supersede = {
            let orch = orch.clone();
            let provider_turn = provider_turn.clone();
            async move {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
                while count(
                    &orch,
                    "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'",
                )
                .await
                    == 0
                {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "no child was created"
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                orch.db
                    .local
                    .execute_script(
                        "UPDATE turns SET state='complete', ended_at=2, updated_at=2 WHERE id='T1';
                         INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,started_at,updated_at)
                           VALUES('T2','session-parent','run-parent','j-parent',2,'T1','running','follow_up',2,2,2);
                         UPDATE jobs SET current_turn_id='T2' WHERE id='j-parent';",
                    )
                    .await
                    .unwrap();
                orch.process_state
                    .set_current_turn_id("run-parent", Some("T2"));
                if settles_inside_budget {
                    end_later_turn_and_fail_child(&orch, &provider_turn).await;
                }
            }
        };
        let payloads = [explore_payload("map the fleet")];
        let budget = Duration::from_millis(if settles_inside_budget { 10_000 } else { 1500 });
        let (outcome, ()) = tokio::join!(spawn(&orch, &payloads, budget), supersede);
        let response = outcome.response.expect("a spawned task has blocking text");
        assert!(
            response.result.contains("will arrive as a notice"),
            "{}",
            response.result
        );
        let head = "SELECT current_turn_id FROM jobs WHERE id = 'j-parent'";
        assert_ne!(text(&orch, head).await.as_deref(), Some("T1"));
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id = 'T1'")
                .await
                .as_deref(),
            Some("complete"),
            "the ended spawning turn is not parked"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            requests.lock().unwrap().iter().all(|request| {
                request["method"] != "turn/interrupt" && request["params"]["status"] != "paused"
            }),
            "the turn now running is neither paused nor interrupted: {:?}",
            requests.lock().unwrap()
        );
        if !settles_inside_budget {
            assert_eq!(text(&orch, head).await.as_deref(), Some("T2"));
            end_later_turn_and_fail_child(&orch, &provider_turn).await;
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while count(
            &orch,
            "SELECT COUNT(*) FROM turns WHERE predecessor_id = 'T2'",
        )
        .await
            == 0
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the parent was never continued on its real head"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            text(
                &orch,
                "SELECT wake || ' ' || content_ref FROM attention_pushes
                 WHERE recipient = 'j-parent' AND key = 'tasks:T1:wait'"
            )
            .await
            .map(|push| push.starts_with("wake cairn://p/prj/7/1/builder/task/")),
            Some(true),
            "the child's settlement reaches the parent as a waking notice"
        );
        assert_eq!(successor_count(&orch).await, 0, "T1 was never claimed");
        assert_ne!(text(&orch, head).await.as_deref(), Some("T1"));
    }
    /// An unknown agent creates nothing: every task in the batch is refused,
    /// no packet is written, and no job exists.
    #[tokio::test]
    pub async fn an_unknown_agent_refuses_the_batch_and_creates_nothing() {
        let (orch, executor) = parent_fixture("unstarted-child-unknown.db").await;
        let mut ghost = explore_payload("ghost");
        ghost.subagent_type = "Nonexistent".to_string();

        let outcome = spawn(
            &orch,
            &[explore_payload("real"), ghost],
            Duration::from_millis(200),
        )
        .await;

        assert!(outcome.response.is_none());
        assert!(outcome.spawned.is_empty());
        assert_eq!(outcome.refused.len(), 2);
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM delegated_packets WHERE execution_id = 'e'"
            )
            .await,
            0
        );
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'"
            )
            .await,
            0
        );
        assert!(executor.started.lock().unwrap().is_empty());
    }
    /// Classification after a partial advancement: a packet whose job exists
    /// but was never dispatched is failed through the start-failure path, a
    /// packet whose job exists but was never linked is linked, and a packet with
    /// no job is refused as such and retired so no later advancement creates it.
    #[tokio::test]
    pub async fn a_partial_advancement_classifies_each_packet_by_whether_its_job_exists() {
        // A real child created by advancement and held unstarted: the packet
        // whose job exists but was never dispatched.
        let (orch, _executor) = parent_fixture("partial-advancement.db").await;
        let created = spawn_task_packets_within(
            &orch,
            SpawnTaskPacketsInput {
                run_id: Some("run-parent"),
                cwd: "/tmp",
                payloads: &[explore_payload("Explore")],
                parent_tool_use_id: Some("tool-write"),
                background: true,
            },
            Duration::from_millis(200),
        )
        .await;
        let child = created.spawned[0].job_id.clone();
        let db = orch.db.local.clone();
        let packets = cairn_workflow::delegated_packets::list_db(&db, "e")
            .await
            .unwrap();
        let packet_a = packets[0].id.clone();
        let lost = crate::models::DelegatedWorkPacket {
            id: "pkt-b".into(),
            title: "lost".into(),
            problem_statement: Some("lost".into()),
            status: crate::models::DelegatedStatus::Pending,
            result_artifact_job_id: None,
            materialized_node_ids: vec![],
            ..packets[0].clone()
        };
        let unlinked = crate::models::DelegatedWorkPacket {
            id: "pkt-c".into(),
            title: "unlinked".into(),
            status: crate::models::DelegatedStatus::Materialized,
            materialized_node_ids: vec![
                "delegated-pkt-c-trigger".into(),
                "delegated-pkt-c-context".into(),
                "delegated-pkt-c-agent".into(),
            ],
            ..lost.clone()
        };
        for packet in [&lost, &unlinked] {
            cairn_workflow::delegated_packets::insert_db(&db, "e", packet)
                .await
                .unwrap();
        }
        db.execute_script(
            "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,parent_job_id,recipe_node_id,created_at,updated_at)
               VALUES('j-c','e','p','i','running','j-c','Explore','j-parent','delegated-pkt-c-agent',5,5);
             INSERT INTO runs(id,job_id,issue_id,project_id,status,created_at,updated_at)
               VALUES('run-c','j-c','i','p','starting',6,6);",
        )
        .await
        .unwrap();
        let problem = StartProblem::Advancement("snapshot write failed".to_string());
        let problem = &problem;
        let classify = |packet: String, title: &'static str| {
            let orch = orch.clone();
            async move {
                classify_packet_launch(&orch, &orch.db.local, "e", &packet, title, Some(problem))
                    .await
            }
        };

        // The child was already handed to a runner (the holding executor) and is
        // waiting in preparation. A later advancement error proves nothing about
        // that handoff, so the child is reported as created, never failed.
        match classify(packet_a, "Explore").await {
            PacketLaunch::Created { job_id, launch, .. } => {
                assert_eq!(job_id, child);
                assert!(
                    matches!(
                        &launch,
                        TaskLaunch::WaitingToStart {
                            stage: StartStage::Preparing,
                            detail: Some(detail),
                            ..
                        } if detail.contains("advancement reported an error after creating it")
                    ),
                    "{launch:?}"
                );
            }
            PacketLaunch::Refused(error) => panic!("a handed-off child was refused: {error}"),
        }
        assert_eq!(
            text(
                &orch,
                &format!("SELECT status FROM jobs WHERE id = '{child}'")
            )
            .await
            .as_deref(),
            Some("running"),
            "a child its runner may still start is not failed"
        );

        match classify("pkt-b".to_string(), "lost").await {
            PacketLaunch::Refused(error) => assert_eq!(
                error,
                "no child job was created for task 'lost' (packet pkt-b): advancement did not \
                 materialize it: snapshot write failed"
            ),
            PacketLaunch::Created { launch, .. } => panic!("refused expected, got {launch:?}"),
        }
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM delegated_packets WHERE execution_id = 'e' AND id = 'pkt-b'"
            )
            .await
            .as_deref(),
            Some("failed"),
            "a refused packet is retired, not left for a later advancement to expand"
        );

        match classify("pkt-c".to_string(), "unlinked").await {
            PacketLaunch::Created { job_id, launch, .. } => {
                assert_eq!(job_id, "j-c");
                assert_eq!(
                    launch,
                    TaskLaunch::Started {
                        run_id: "run-c".to_string(),
                        admission: None,
                    },
                    "a child that already has a run is started, not failed"
                );
            }
            PacketLaunch::Refused(error) => panic!("created expected: {error}"),
        }
        assert_eq!(
            text(
                &orch,
                "SELECT result_artifact_job_id FROM delegated_packets WHERE execution_id = 'e' AND id = 'pkt-c'"
            )
            .await
            .as_deref(),
            Some("j-c")
        );
    }
    /// A dispatch failure fails only the children this call's own dispatch
    /// failed to hand over; a sibling handed off another way keeps waiting.
    #[tokio::test]
    pub async fn a_dispatch_failure_fails_only_the_children_it_failed_to_hand_over() {
        let (orch, _executor) = parent_fixture("dispatch-failure.db").await;
        let created = spawn_task_packets_within(
            &orch,
            SpawnTaskPacketsInput {
                run_id: Some("run-parent"),
                cwd: "/tmp",
                payloads: &[explore_payload("first"), explore_payload("second")],
                parent_tool_use_id: Some("tool-write"),
                background: true,
            },
            Duration::from_millis(200),
        )
        .await;
        assert_eq!(created.spawned.len(), 2, "{:?}", created.refused);
        let packets = cairn_workflow::delegated_packets::list_db(&orch.db.local, "e")
            .await
            .unwrap();
        let packet_of = |job: &str| {
            packets
                .iter()
                .find(|packet| packet.result_artifact_job_id.as_deref() == Some(job))
                .unwrap()
                .id
                .clone()
        };
        let (stranded, handed) = (
            created.spawned[0].job_id.clone(),
            created.spawned[1].job_id.clone(),
        );
        let problem = StartProblem::Dispatch {
            error: "No executor configured for 1 ready delegated jobs".to_string(),
            undispatched: [stranded.clone()].into_iter().collect(),
        };

        match classify_packet_launch(
            &orch,
            &orch.db.local,
            "e",
            &packet_of(&stranded),
            "first",
            Some(&problem),
        )
        .await
        {
            PacketLaunch::Refused(error) => assert!(
                error.contains("was created but could not be dispatched")
                    && error.contains("it was marked failed"),
                "{error}"
            ),
            PacketLaunch::Created { launch, .. } => panic!("refused expected, got {launch:?}"),
        }
        assert_eq!(
            text(
                &orch,
                &format!("SELECT status FROM jobs WHERE id = '{stranded}'")
            )
            .await
            .as_deref(),
            Some("failed"),
            "a child nothing will start is not left pending"
        );

        match classify_packet_launch(
            &orch,
            &orch.db.local,
            "e",
            &packet_of(&handed),
            "second",
            Some(&problem),
        )
        .await
        {
            PacketLaunch::Created { launch, .. } => assert!(
                matches!(launch, TaskLaunch::WaitingToStart { .. }),
                "{launch:?}"
            ),
            PacketLaunch::Refused(error) => panic!("a handed-off sibling was refused: {error}"),
        }
        assert_ne!(
            text(
                &orch,
                &format!("SELECT status FROM jobs WHERE id = '{handed}'")
            )
            .await
            .as_deref(),
            Some("failed"),
            "a sibling this dispatch did not own is not failed"
        );
    }
    pub async fn spawn_background(orch: &Orchestrator, description: &str) -> TaskSpawnOutcome {
        spawn_task_packets_within(
            orch,
            SpawnTaskPacketsInput {
                run_id: Some("run-parent"),
                cwd: "/tmp",
                payloads: &[explore_payload(description)],
                parent_tool_use_id: Some("tool-write"),
                background: true,
            },
            Duration::from_millis(200),
        )
        .await
    }
    /// Advancement claims the child, then fails before returning it. The claim
    /// is not stranded: it is handed to the runner, and the spawn reports the
    /// child as created and waiting, with the advancement error.
    #[tokio::test]
    pub async fn a_claim_stranded_by_a_failed_advancement_is_handed_to_its_runner() {
        let (orch, executor) = parent_fixture("stranded-claim-handed.db").await;
        break_advancement_after_its_claim(&orch).await;

        let outcome = spawn_background(&orch, "map the fleet").await;

        assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
        let task = &outcome.spawned[0];
        assert!(
            matches!(
                &task.launch,
                TaskLaunch::WaitingToStart {
                    stage: StartStage::Preparing,
                    detail: Some(detail),
                    ..
                } if detail.contains("advancement reported an error after creating it")
                    && detail.contains("Action node has no valid config")
            ),
            "{:?}",
            task.launch
        );
        assert_eq!(
            *executor.started.lock().unwrap(),
            vec![task.job_id.clone()],
            "the claimed child was handed to the runner despite the advancement error"
        );
    }
    /// The same stranded claim, when handing it to the runner fails too: the
    /// child is failed rather than left `running` with no run, and the spawn
    /// reports why.
    #[tokio::test]
    pub async fn a_stranded_claim_whose_handover_fails_is_failed_and_reported() {
        let orch =
            parent_fixture_with("stranded-claim-refused.db", Arc::new(RefusingExecutor)).await;
        break_advancement_after_its_claim(&orch).await;

        let outcome = spawn_background(&orch, "map the fleet").await;

        assert!(outcome.spawned.is_empty(), "{:?}", outcome.spawned);
        assert!(outcome.response.is_none());
        let (index, error) = &outcome.refused[0];
        assert_eq!(*index, 0);
        assert!(
            error.contains("was created but failed before it started")
                && error.contains("handing it to a runner failed: the runner refused the start"),
            "{error}"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM jobs WHERE parent_job_id = 'j-parent'"
            )
            .await
            .as_deref(),
            Some("failed")
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    pub async fn a_launch_refused_through_every_attempt_fails_and_answers_the_parent() {
        let (orch, child, _requests) = spawn_and_park("refused-admission-exhausted.db").await;
        orch.launch_admission_waits.set_backoff(Vec::new());

        crate::orchestrator::wakes::redrive_refused_launch(
            &orch,
            &child,
            "launch admission was busy: this launch waited 30 s while another admission held it",
        );

        await_successor(&orch).await;
        assert_eq!(successor_count(&orch).await, 1);
        let delivered = delivered_tool_result(&orch)
            .await
            .expect("the wake delivers the failure to the spawning call");
        assert!(delivered.contains("failed"), "{delivered}");
        assert_eq!(
            text(
                &orch,
                &format!("SELECT status FROM jobs WHERE id = '{child}'")
            )
            .await
            .as_deref(),
            Some("failed")
        );
        let reason = text(
            &orch,
            &format!("SELECT error_message FROM runs WHERE job_id = '{child}'"),
        )
        .await
        .unwrap_or_default();
        assert!(
            reason.contains("its launch was never admitted: 1 attempts were refused")
                && reason.contains("this launch waited 30 s"),
            "{reason}"
        );
        // cairn/6099 comment 1: the parent is told that reason, as Cairn's
        // failure rather than the task's.
        assert!(
            delivered.contains("infrastructure failure, not a failure of the task's own work")
                && delivered.contains("its launch was never admitted: 1 attempts were refused")
                && delivered.contains("Read it at cairn://p/prj/7/1/builder/task/"),
            "{delivered}"
        );
        assert!(orch.launch_admission_waits.get(&child).is_none());
    }
    /// A background task's parent is pushed only its task's address, so that
    /// address must say why the task failed.
    #[tokio::test(flavor = "multi_thread")]
    pub async fn a_failed_background_tasks_pushed_address_reads_its_failure_reason() {
        let (orch, _executor) = parent_fixture("background-failure-address.db").await;
        let outcome = spawn_background(&orch, "map the fleet").await;
        let task = &outcome.spawned[0];
        let task_uri = task.task_uri.clone().expect("the task's address");
        orch.launch_admission_waits.set_backoff(Vec::new());
        crate::orchestrator::wakes::redrive_refused_launch(
            &orch,
            &task.job_id,
            "launch admission was busy: this launch waited 30 s while another admission held it",
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let push = loop {
            let pushes =
                crate::orchestrator::attention_push::list_pending(&orch.db.local, "j-parent")
                    .await
                    .unwrap();
            if let Some(push) = pushes
                .into_iter()
                .find(|push| push.key.starts_with("tasks:"))
            {
                break push;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the spawner was never told its background task settled"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(push.content_ref, task_uri);
    }
    /// Advancement's DAG reduction waits for the execution snapshot lock that
    /// packet persistence and settlement hold, so a packet can never be seen
    /// materialized while its job is still being created.
    #[tokio::test(flavor = "multi_thread")]
    pub async fn advancement_reduction_waits_for_the_execution_snapshot_lock() {
        let (orch, _executor) = parent_fixture("reduction-lock.db").await;
        let parent = ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        let payload = explore_payload("map the fleet");
        let agent = resolve_task_agent_config(&orch, &parent, "e", None, &payload)
            .await
            .unwrap();
        persist_task_packet(&orch, "e", &parent, &payload, &agent, "/tmp", None, true)
            .await
            .unwrap();

        let lock = orch.execution_lock("e");
        let held = lock.lock().await;
        let advancing = {
            let orch = orch.clone();
            cairn_common::task::spawn(async move {
                crate::execution::advancement::advance_execution_with_actions(&orch, "e").await
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        let jobs = "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'";
        assert_eq!(
            count(&orch, jobs).await,
            0,
            "expansion ran under a held lock"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM delegated_packets WHERE execution_id = 'e' ORDER BY seq LIMIT 1"
            )
            .await
            .as_deref(),
            Some("pending")
        );

        drop(held);
        advancing.await.unwrap().unwrap();
        assert_eq!(count(&orch, jobs).await, 1);
    }
    /// Persist one background `Explore` packet for `j-parent` without advancing.
    pub async fn persist_pending_packet(orch: &Orchestrator) {
        let parent = ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        let payload = explore_payload("map the fleet");
        let agent = resolve_task_agent_config(orch, &parent, "e", None, &payload)
            .await
            .unwrap();
        persist_task_packet(orch, "e", &parent, &payload, &agent, "/tmp", None, true)
            .await
            .unwrap();
    }
    pub fn cascading_advance() -> Vec<WorkflowEffect> {
        vec![WorkflowEffect::AdvanceDag {
            execution_id: "e".to_string(),
            outbox_entry_id: None,
        }]
    }
    /// A cascading `AdvanceDag` in the effect loop that claims a child and then
    /// fails does not strand it: the loop's error carries the claim and the host
    /// hands it to the runner.
    #[tokio::test]
    pub async fn a_cascading_reduction_that_fails_after_its_claim_hands_the_child_over() {
        let (orch, executor) = parent_fixture("cascading-claim.db").await;
        persist_pending_packet(&orch).await;
        break_advancement_after_its_claim(&orch).await;

        let error = crate::effects::run::execute_effects(&orch, cascading_advance())
            .await
            .expect_err("the broken action node fails the cascading reduction");
        assert!(error.contains("Action node has no valid config"), "{error}");

        let child = text(
            &orch,
            "SELECT id FROM jobs WHERE parent_job_id = 'j-parent'",
        )
        .await
        .expect("the reduction created and claimed the child");
        assert_eq!(
            *executor.started.lock().unwrap(),
            vec![child.clone()],
            "the claimed child was handed to the runner"
        );
        assert_eq!(
            text(
                &orch,
                &format!("SELECT status FROM jobs WHERE id = '{child}'")
            )
            .await
            .as_deref(),
            Some("running")
        );
    }
    /// A cascading `AdvanceDag` takes the same execution snapshot lock as
    /// top-level advancement and packet writers.
    #[tokio::test(flavor = "multi_thread")]
    pub async fn a_cascading_reduction_waits_for_the_execution_snapshot_lock() {
        let (orch, _executor) = parent_fixture("cascading-lock.db").await;
        persist_pending_packet(&orch).await;

        let lock = orch.execution_lock("e");
        let held = lock.lock().await;
        let running = {
            let orch = orch.clone();
            cairn_common::task::spawn(async move {
                crate::effects::run::execute_effects(&orch, cascading_advance()).await
            })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        let jobs = "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'";
        assert_eq!(
            count(&orch, jobs).await,
            0,
            "expansion ran under a held lock"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status FROM delegated_packets WHERE execution_id = 'e' ORDER BY seq LIMIT 1"
            )
            .await
            .as_deref(),
            Some("pending")
        );

        drop(held);
        running.await.unwrap().unwrap();
        assert_eq!(count(&orch, jobs).await, 1);
    }
    /// The lock now wraps every reduction for every caller, so drive the nested
    /// path: an advancement whose effect loop executes an action, whose
    /// completion cascades into a second reduction, while several spawns persist
    /// packets into the same snapshot. It must finish within a bound — a
    /// self-deadlock fails here instead of hanging — and lose no packet.
    #[tokio::test(flavor = "multi_thread")]
    pub async fn nested_reductions_and_concurrent_spawns_neither_deadlock_nor_lose_packets() {
        let executor = Arc::new(NestingExecutor::default());
        let orch = parent_fixture_with("nested-reductions.db", executor.clone()).await;
        add_ready_action_node(
            &orch,
            Some(serde_json::json!({ "action": "noop", "actionParams": {} })),
        )
        .await;

        let mut work = Vec::new();
        {
            let orch = orch.clone();
            work.push(cairn_common::task::spawn(async move {
                crate::execution::advancement::advance_execution_with_actions(&orch, "e")
                    .await
                    .map(|_| 0)
            }));
        }
        for spawner in 0..4 {
            let orch = orch.clone();
            work.push(cairn_common::task::spawn(async move {
                let payloads = [
                    explore_payload(&format!("spawner {spawner} first")),
                    explore_payload(&format!("spawner {spawner} second")),
                ];
                let outcome = spawn_task_packets_within(
                    &orch,
                    SpawnTaskPacketsInput {
                        run_id: Some("run-parent"),
                        cwd: "/tmp",
                        payloads: &payloads,
                        parent_tool_use_id: None,
                        background: true,
                    },
                    Duration::from_millis(200),
                )
                .await;
                if outcome.refused.is_empty() {
                    Ok(outcome.spawned.len())
                } else {
                    Err(format!("{:?}", outcome.refused))
                }
            }));
        }

        let finished = tokio::time::timeout(Duration::from_secs(120), async {
            let mut spawned = 0;
            for task in work {
                spawned += task.await.unwrap().expect("no reduction or spawn failed");
            }
            spawned
        })
        .await
        .expect("nested reductions and concurrent spawns deadlocked");

        assert_eq!(finished, 8, "every task of every spawn was created");
        assert!(
            *executor.actions.lock().unwrap() >= 1,
            "the action ran, so a cascading reduction followed it"
        );
        let packets = cairn_workflow::delegated_packets::list_db(&orch.db.local, "e")
            .await
            .unwrap();
        assert_eq!(packets.len(), 8, "no persisted packet was dropped");
        assert!(
            packets
                .iter()
                .all(|packet| packet.result_artifact_job_id.is_some()),
            "every packet is linked to its job: {packets:?}"
        );
        assert_eq!(
            count(
                &orch,
                "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'"
            )
            .await,
            8
        );
    }
    #[test]
    pub fn launch_states_serialize_with_a_state_tag() {
        let waiting = TaskLaunch::WaitingToStart {
            since_unix: 1_792_263_908,
            stage: StartStage::Preparing,
            detail: Some(
                "the project store lock that branch preparation needs is held by 'x'".into(),
            ),
        };
        let wire = serde_json::to_value(&waiting).unwrap();
        assert_eq!(wire["sinceUnix"], 1_792_263_908);
        let started = TaskLaunch::Started {
            run_id: "r".into(),
            admission: None,
        };
        assert_eq!(
            serde_json::to_value(&started).unwrap(),
            serde_json::json!({ "state": "started", "runId": "r" })
        );
    }
}

/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(unused_imports, dead_code))]
pub mod journal_replay_testing {
    use super::*;
    use crate::db::DbState;

    use crate::orchestrator::OrchestratorBuilder;
    use crate::services::testing::TestServicesBuilder;
    use crate::storage::{LocalDb, RowExt, SearchIndex};
    use std::sync::Arc;

    pub async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("replay.db"))
                .await
                .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(local.clone(), search));
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::resource_support::testing::port(),
        )
        .build();
        (orch, local)
    }

    /// Seed a live workflow node run (`j-wf` / `wf-run`, agent_config_id
    /// `workflow`) that a harness `agent()` call resolves against.
    pub async fn seed_workflow_run(db: &LocalDb) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',7,'T','active',1,1)",
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, agent_config_id, created_at, updated_at) VALUES ('j-wf','e','i','p','running','flow','Flow','workflow',1,1)",
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess','j-wf',1,1)",
            "INSERT INTO runs (id, job_id, issue_id, status, created_at, updated_at) VALUES ('wf-run','j-wf','i','live',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
    }

    pub async fn job_count(db: &LocalDb) -> i64 {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query("SELECT COUNT(*) FROM jobs", ()).await?;
                Ok(rows
                    .next()
                    .await?
                    .map(|r| r.i64(0))
                    .transpose()?
                    .unwrap_or(0))
            })
        })
        .await
        .unwrap()
    }
}

#[cfg(test)]
mod journal_replay_tests {
    pub use super::journal_replay_testing::*;
    use super::*;

    use crate::execution::delegation::DelegatedCallPayload;
    use crate::execution::jobs::CallBranchPolicy;

    fn call_payload(prompt: &str, ordinal: i64) -> DelegatedCallPayload {
        DelegatedCallPayload {
            description: "vote".to_string(),
            prompt: prompt.to_string(),
            subagent_type: "Explore".to_string(),
            models: None,
            output_schema: None,
            branch_policy: CallBranchPolicy::None,
            label: None,
            phase: None,
            task_index: None,
            ordinal: Some(ordinal),
        }
    }
    /// A workflow `agent()` call whose (run_id, ordinal) hits the journal with a
    /// matching prompt replays the memoized body inline and spawns NO new call
    /// job — the core restart-durability guarantee.
    #[tokio::test]
    async fn journal_hit_replays_inline_and_spawns_no_call_job() {
        let (orch, db) = orch_with_db().await;
        seed_workflow_run(&db).await;
        let prompt = "score this candidate";
        // Pre-seed the journal as though this call already resolved on a prior run.
        crate::workflow_journal::store_entry(
            &db,
            "wf-run",
            0,
            &crate::workflow_journal::hash_prompt(prompt),
            Some(r#"{"score":42}"#),
            crate::workflow_journal::JournalStatus::Success,
        )
        .await
        .unwrap();

        let before = job_count(&db).await;
        let payloads = vec![call_payload(prompt, 0)];
        let response = spawn_call_packets(
            &orch,
            SpawnCallPacketsInput {
                run_id: Some("wf-run"),
                payloads: &payloads,
                parent_tool_use_id: Some("tu"),
                background: true,
            },
        )
        .await;
        let after = job_count(&db).await;

        assert_eq!(after, before, "a journal hit must not spawn a new call job");
        assert!(
            response.result.contains("__CAIRN_MEMO_RESULT__"),
            "memo-hit response should carry the replay marker: {}",
            response.result
        );
        assert!(
            response.result.contains("score"),
            "memo-hit response should carry the memoized body: {}",
            response.result
        );
    }
    /// A prompt that differs from the journaled prompt at the same ordinal is a
    /// cache miss: the memo is NOT replayed, so the response is not a memo hit
    /// (the call runs live — it materializes a real job here).
    #[tokio::test]
    async fn changed_prompt_is_a_cache_miss_not_a_replay() {
        let (orch, db) = orch_with_db().await;
        seed_workflow_run(&db).await;
        crate::workflow_journal::store_entry(
            &db,
            "wf-run",
            0,
            &crate::workflow_journal::hash_prompt("the original prompt"),
            Some(r#"{"score":42}"#),
            crate::workflow_journal::JournalStatus::Success,
        )
        .await
        .unwrap();

        let payloads = vec![call_payload("a DIFFERENT prompt at ordinal 0", 0)];
        let response = spawn_call_packets(
            &orch,
            SpawnCallPacketsInput {
                run_id: Some("wf-run"),
                payloads: &payloads,
                parent_tool_use_id: Some("tu"),
                background: true,
            },
        )
        .await;

        // A mismatch never replays: the response is not a memo hit. (The live
        // spawn itself needs an `Explore` agent config that this bare test env
        // lacks, so the call surfaces a config error rather than a memo line —
        // the point under test is that no journal replay occurred.)
        assert!(
            !response.result.contains("__CAIRN_MEMO_RESULT__"),
            "a prompt mismatch must be a cache miss, not a replay: {}",
            response.result
        );
    }
}
