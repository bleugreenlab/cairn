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
use cairn_common::protocol::CallbackResponse;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_models::turn::SuspendKind;
use serde::Serialize;
use std::time::Duration;
use tokio::sync::broadcast;

use super::common::{
    dispatch_ready_agent_jobs, ensure_task_execution_context, latest_run_for_job,
    link_or_retire_unmaterialized_packet, lookup_run_context, persist_call_packet,
    prepare_task_packet, refresh_packet_state, select_optional_text, ParentRunContext,
};
use super::results::{build_task_callback_response, task_artifact_uri, task_has_settled};
use super::resume::{
    deliver_owed_batch_if_settled, mark_owed_by_notice, prepare_parent_for_delegated_wait,
    schedule_deferred_parent_suspend_for_delegated_wait, set_aside_tasks_text,
    spawning_turn_receives_answer, try_mark_owed_by_notice, DelegatedWaitPark,
};

use cairn_common::callback_contract::INLINE_DURABLE_WAIT_BUDGET;

pub(crate) const DELEGATED_TASKS_SUSPENDED_SUFFIX: &str =
    "suspended; the run will resume from the real child result(s).";

pub(crate) const DELEGATED_TASKS_SUSPENDED_PARENT_SUFFIX: &str =
    "suspended; the parent run will resume from the real child result(s).";

async fn owner_delegate(
    db: &LocalDb,
    execution_id: &str,
    job_id: &str,
) -> Result<Option<cairn_domain::AddonDelegate>, String> {
    let execution_id = execution_id.to_owned();
    let node_id = select_optional_text(db, "SELECT recipe_node_id FROM jobs WHERE id = ?1", job_id)
        .await
        .map_err(|error| error.to_string())?;
    let Some(node_id) = node_id else {
        return Ok(None);
    };
    db.read(move |conn| {
        let (execution_id, node_id) = (execution_id.clone(), node_id.clone());
        Box::pin(async move {
            let snapshot =
                cairn_workflow::inputs::load_execution_snapshot_conn(conn, &execution_id).await?;
            Ok(snapshot.and_then(|snapshot| {
                if snapshot.declarative_owner() != Some(node_id.as_str()) {
                    return None;
                }
                let cairn_domain::ResolvedExecution::Declarative { settings, .. } =
                    snapshot.provenance?.resolved
                else {
                    return None;
                };
                settings
                    .addons_pinned
                    .into_iter()
                    .find_map(|addon| addon.frontmatter.delegate)
            }))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn resolve_task_agent_config(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    source: Option<&ProjectSourceContext>,
    payload: &DelegatedTaskPayload,
) -> Result<(AgentConfig, bool, Option<String>), String> {
    let roots = library_roots::roots(&orch.config_dir, source);
    let launch = config_agents::resolve_delegate_launch(&roots, &payload.subagent_type)?;
    let file_agent = launch.agent;

    let policy =
        library_roots::contextual_packages(&orch.db.local, &orch.config_dir, source).await?;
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

    let agent = file_agent.agent_config(&parent_ctx.project_id);
    let (orch, project_id, own, models, role) = (
        orch.clone(),
        parent_ctx.project_id.clone(),
        payload.models.clone(),
        agent.models.clone(),
        agent.id.clone(),
    );
    tokio::task::spawn_blocking(move || {
        orch.select_for_agent(
            &project_id,
            own.as_deref(),
            &models,
            &role,
            Default::default(),
        )
    })
    .await
    .map_err(|error| format!("Task selection did not finish: {error}"))?
    .map_err(|refusal| format!("Task '{}' cannot launch: {refusal}", payload.description))?;
    let inherits_skills = inherits_execution_skills(&agent.id, file_agent.read_only);
    Ok((agent, inherits_skills, launch.adjustment))
}

fn inherits_execution_skills(role_id: &str, read_only: bool) -> bool {
    !read_only
        && ["agent", "build", "lead-builder"]
            .iter()
            .any(|id| role_id.eq_ignore_ascii_case(id))
}

fn select_task_skills(
    roots: &cairn_config::library::LibraryRoots,
    requested: Option<&[String]>,
    declarative: bool,
    inherits_skills: bool,
) -> Result<cairn_domain::TaskSkillSelection, String> {
    use cairn_domain::{ExecutionSource, TaskSkillSelection};
    let Some(names) = requested else {
        return Ok(match (declarative, inherits_skills) {
            (true, true) => TaskSkillSelection::InheritExecution,
            (true, false) => TaskSkillSelection::OmittedNone,
            (false, _) => TaskSkillSelection::Omitted,
        });
    };
    if names.is_empty() {
        return Ok(TaskSkillSelection::ExplicitEmpty);
    }
    let mut pins = std::collections::BTreeMap::new();
    let mut packages = std::collections::BTreeMap::new();
    for name in names {
        let (pin, package) =
            crate::config::skills::capture_execution_skill(roots, name, ExecutionSource::Explicit)?;
        if pins.contains_key(&pin.name) {
            return Err(format!("Duplicate task skill '{name}'"));
        }
        packages.insert(pin.name.clone(), package);
        pins.insert(pin.name.clone(), pin);
    }
    Ok(TaskSkillSelection::Explicit { pins, packages })
}

struct MaterializedTask {
    packet: crate::models::DelegatedWorkPacket,
    job_id: String,
    description: String,
    schema_type: String,
    launch: Option<TaskLaunch>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StartStage {
    Queued,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum TaskLaunch {
    #[serde(rename_all = "camelCase")]
    Started {
        run_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        admission: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    WaitingToStart {
        since_unix: i64,
        stage: StartStage,
        #[serde(skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

impl TaskLaunch {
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

#[derive(Debug, Clone)]
pub struct SpawnedTask {
    pub index: usize,
    pub job_id: String,
    pub task_uri: Option<String>,
    pub description: String,
    pub launch: TaskLaunch,
}

#[derive(Debug, Default)]
pub struct TaskSpawnOutcome {
    pub response: Option<CallbackResponse>,
    pub spawned: Vec<SpawnedTask>,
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

enum StartProblem {
    Advancement(String),
    Dispatch {
        error: String,
        undispatched: std::collections::HashSet<String>,
    },
    NotAdvanced(String),
}

enum PacketLaunch {
    Created {
        packet: Box<crate::models::DelegatedWorkPacket>,
        job_id: String,
        launch: TaskLaunch,
    },
    Refused(String),
}

pub async fn spawn_task_packets(
    orch: &Orchestrator,
    input: SpawnTaskPacketsInput<'_>,
) -> TaskSpawnOutcome {
    spawn_task_packets_within(orch, input, INLINE_DURABLE_WAIT_BUDGET).await
}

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

    for (index, payload) in input.payloads.iter().enumerate() {
        if let Err(e) = crate::execution::delegation::resolve_delegated_output_contract(
            payload.output_schema.as_ref(),
        ) {
            return TaskSpawnOutcome::refuse_batch(count, index, e);
        }
    }

    let Some(run_id) = input.run_id else {
        return TaskSpawnOutcome::refuse_all(
            count,
            "Authenticated delegated request is missing its run ID",
        );
    };
    let db = match cairn_core_base::routing::owning_db_for_run(&orch.db, run_id).await {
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
        match cairn_core_base::routing::owning_db_for_execution(&orch.db, &execution_id).await {
            Ok(db) => db,
            Err(e) => return TaskSpawnOutcome::refuse_all(count, e.to_string()),
        };

    let delegate = match owner_delegate(&execution_db, &execution_id, &parent_ctx.job_id).await {
        Ok(delegate) => delegate,
        Err(error) => return TaskSpawnOutcome::refuse_all(count, error),
    };
    let roots = library_roots::roots(&orch.config_dir, Some(&source));
    let multiple = count > 1;
    let mut resolved = Vec::with_capacity(count);
    for (index, payload) in input.payloads.iter().enumerate() {
        let mut payload = payload.clone();
        if multiple && payload.task_index.is_none() {
            payload.task_index = Some(index as i32);
        }
        if let Some(default) = &delegate {
            if payload.models.is_none()
                && default.models.is_some()
                && config_agents::resolve_delegate_launch(&roots, &payload.subagent_type)
                    .is_ok_and(|launch| launch.agent.id.eq_ignore_ascii_case(&default.agent))
            {
                payload.models.clone_from(&default.models);
            }
        }
        match resolve_task_agent_config(orch, &parent_ctx, Some(&source), &payload).await {
            Ok((config, inherits_skills, adjustment)) => {
                payload.subagent_type.clone_from(&config.id);
                resolved.push((payload, config, inherits_skills, adjustment));
            }
            Err(e) => return TaskSpawnOutcome::refuse_batch(count, index, e),
        }
    }

    let lock = orch.execution_lock(&execution_id);
    let guard = lock.lock().await;
    #[cfg(test)]
    let mut guard = Some(guard);
    let declarative = match execution_db
        .query_text(
            "SELECT COALESCE(json_extract(resolved, '$.path'), '') FROM executions WHERE id = ?1",
            (execution_id.clone(),),
        )
        .await
    {
        Ok(kind) => kind.as_deref() == Some("declarative"),
        Err(e) => return TaskSpawnOutcome::refuse_all(count, e.to_string()),
    };
    use cairn_workflow::delegated_packets as packets;
    let mut existing = match packets::list_db(&execution_db, &execution_id).await {
        Ok(existing) => existing,
        Err(e) => return TaskSpawnOutcome::refuse_all(count, e.to_string()),
    };
    let mut admitted = Vec::with_capacity(count);
    for (index, (payload, agent_config, inherits_skills, adjustment)) in
        resolved.into_iter().enumerate()
    {
        match prepare_task_packet(
            &execution_db,
            &existing,
            &parent_ctx,
            &payload,
            &agent_config,
            input.cwd,
            input.parent_tool_use_id,
            input.background,
            || {
                select_task_skills(
                    &roots,
                    payload.skills.as_deref(),
                    declarative,
                    inherits_skills,
                )
            },
        )
        .await
        {
            Ok((packet, created)) => {
                if created {
                    existing.push(packet.clone());
                }
                let description = match adjustment {
                    Some(adjustment) => format!("{}\n{adjustment}", payload.description),
                    None => payload.description,
                };
                admitted.push((packet, created, description));
            }
            Err(e) => return TaskSpawnOutcome::refuse_batch(count, index, e),
        }
    }
    let mut prepared = Vec::with_capacity(count);
    let mut persist_failure: Option<(usize, String)> = None;
    for (index, (packet, created, description)) in admitted.into_iter().enumerate() {
        #[cfg(test)]
        if let Some(error) =
            injected_persist_fault(orch, run_id, &execution_id, index, &mut guard).await
        {
            persist_failure = Some((index, error));
            break;
        }
        if created {
            if let Err(e) = packets::insert_db(&execution_db, &execution_id, &packet).await {
                persist_failure = Some((index, format!("Failed to persist delegated packet: {e}")));
                break;
            }
        }
        prepared.push((packet, description));
    }
    drop(guard);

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
            task_uri: cairn_core_base::jobs::queries::home_uri_for_job(&execution_db, &task.job_id)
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

    let landed: Vec<usize> = spawned.iter().map(|task| task.index).collect();
    crate::callback::delivery::note_effect_landed(Some(&landed), None);
    for task in &spawned {
        if let Some(uri) = task.task_uri.as_deref() {
            crate::callback::delivery::note_effect_detail(task.index, &format!("created {uri}"));
        }
    }

    let response = if input.background {
        background_task_response(orch, &parent_ctx, &materialized).await
    } else if input
        .run_id
        .map(|run_id| orch.process_state.run_owns_turn_loop(run_id))
        .unwrap_or(false)
    {
        suspend_parent_for_owned_loop(orch, &parent_ctx, &materialized)
    } else {
        wait_for_tasks_completion(
            orch,
            &parent_ctx,
            &execution_db,
            materialized,
            inline_budget,
            input.model_facing,
        )
        .await
    };
    TaskSpawnOutcome {
        response: Some(response),
        spawned,
        refused,
    }
}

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
        let uri = cairn_core_base::jobs::queries::home_uri_for_job(db, &job_id)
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
            let uri = cairn_core_base::jobs::queries::home_uri_for_job(db, &job_id)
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

#[cfg(test)]
static PERSIST_FAULTS: std::sync::Mutex<Vec<(String, usize, bool)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
async fn injected_persist_fault(
    orch: &Orchestrator,
    run_id: &str,
    execution_id: &str,
    index: usize,
    guard: &mut Option<tokio::sync::MutexGuard<'_, ()>>,
) -> Option<String> {
    let advance_first = {
        let mut faults = PERSIST_FAULTS.lock().unwrap();
        let position = faults
            .iter()
            .position(|(run, at, _)| run == run_id && *at == index)?;
        faults.remove(position).2
    };
    if advance_first {
        drop(guard.take());
        let ready =
            crate::execution::advancement::advance_execution_with_actions(orch, execution_id)
                .await
                .unwrap_or_default();
        let _ = dispatch_ready_agent_jobs(orch, ready).await;
    }
    Some("injected persistence failure".to_string())
}

fn preparation_wait_detail(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let (status, position, since_ms) = orch.branch_preparation_wait(job_id)?;
    let since = chrono::DateTime::from_timestamp(since_ms / 1_000, 0)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| (since_ms / 1_000).to_string());
    Some(crate::orchestrator::describe_preparation_wait(
        &status, position, &since,
    ))
}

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
    let db = match cairn_core_base::routing::owning_db_for_run(&orch.db, run_id).await {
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
    let journal_db = orch.db.local.clone();
    let mut memo_bodies: Vec<String> = Vec::new();
    let mut adjustments = Vec::new();

    for (idx, payload) in input.payloads.iter().enumerate() {
        let task_index = payload
            .task_index
            .or(if multiple { Some(idx as i32) } else { None });

        let journal_link = if parent_is_workflow {
            if let Some(ordinal) = payload.ordinal {
                let prompt_hash = crate::workflow_journal::hash_prompt(&payload.prompt);
                match crate::workflow_journal::get_entry(&journal_db, &parent_ctx.run_id, ordinal)
                    .await
                {
                    Ok(Some(entry)) if entry.prompt_hash == prompt_hash => {
                        memo_bodies.push(
                            entry
                                .result_json
                                .unwrap_or_else(|| CALL_FAILED_SENTINEL.to_string()),
                        );
                        continue;
                    }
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

        let contract = match crate::execution::delegation::resolve_delegated_output_contract(
            payload.output_schema.as_ref(),
        ) {
            Ok(contract) => contract,
            Err(e) => err!(e),
        };

        let (prepared, adjustment) = match prepare_call_run(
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

        // WHY: A fast child can finish as soon as it starts; completion must already be able to find its packet.
        let cwd_for_packet = "";
        let packet = match persist_call_packet(
            orch,
            &execution_id,
            &parent_ctx,
            &prepared.agent_config.id,
            Some(prepared.agent_config.read_only),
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

        if let Err(e) = start_call_run(orch, &prepared) {
            err!(e);
        }

        adjustments.extend(adjustment);
        let schema_type = contract.artifact_name();
        materialized.push(MaterializedTask {
            packet,
            job_id: prepared.job_id,
            description: payload.description.clone(),
            schema_type,
            launch: None,
        });
    }
    crate::callback::delivery::note_effect_landed(None, None);

    let mut response = if input.background {
        if memo_bodies.is_empty() {
            background_task_response(orch, &parent_ctx, &materialized).await
        } else {
            background_call_response_with_memos(orch, &parent_ctx, &materialized, &memo_bodies)
                .await
        }
    } else if input
        .run_id
        .is_some_and(|run_id| orch.process_state.run_owns_turn_loop(run_id))
    {
        suspend_parent_for_owned_loop(orch, &parent_ctx, &materialized)
    } else {
        wait_for_tasks_completion(
            orch,
            &parent_ctx,
            &db,
            materialized,
            INLINE_DURABLE_WAIT_BUDGET,
            input.model_facing,
        )
        .await
    };
    if !adjustments.is_empty() {
        response.result = format!("{}\n{}", adjustments.join("\n"), response.result);
    }
    response
}

pub const CALL_FAILED_SENTINEL: &str = "__CAIRN_CALL_FAILED__";

pub const CALL_MEMO_RESULT_PREFIX: &str = "__CAIRN_MEMO_RESULT__";

async fn background_call_response_with_memos(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
    memo_bodies: &[String],
) -> CallbackResponse {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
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

async fn background_task_response(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
) -> CallbackResponse {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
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

const INLINE_WAIT_RECHECK: Duration = Duration::from_secs(1);

async fn wait_for_tasks_completion(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    db: &LocalDb,
    materialized: Vec<MaterializedTask>,
    budget: Duration,
    model_facing: bool,
) -> CallbackResponse {
    let mut rx = orch.run_completions.subscribe();
    let homes = task_homes(orch, parent_ctx, &materialized).await;
    let mut steerable = Some(orch.steerable_calls.open_wait(
        &parent_ctx.run_id,
        None,
        crate::runs::batches::open_calls::InlineWaitKind::Tasks {
            addresses: homes.clone(),
        },
    ));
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
    let mut all_settled = std::pin::pin!(all_settled);
    let deadline = tokio::time::Instant::now() + budget;
    let settled = loop {
        let waited = match &steerable {
            Some(open) => tokio::select! {
                biased;
                settled = tokio::time::timeout_at(deadline, &mut all_settled) => Ok(settled),
                message = open.steered(orch, model_facing) => Err(message),
            },
            None => Ok(tokio::time::timeout_at(deadline, &mut all_settled).await),
        };
        let cause = match waited {
            Ok(settled) => break settled,
            Err(cause) => cause,
        };
        steerable = None;
        match try_mark_owed_by_notice(
            orch,
            materialized
                .iter()
                .map(|task| (task.job_id.clone(), task.packet.id.clone()))
                .collect(),
        ) {
            Ok(()) => {
                deliver_owed_batch_if_settled(orch.clone(), materialized[0].job_id.clone());
                log::info!(
                    "Delegated wait of parent job {} set aside for {}; its results arrive as a notice",
                    parent_ctx.job_id,
                    cause.describe()
                );
                return CallbackResponse {
                    result: set_aside_tasks_text(
                        &homes,
                        match &cause {
                            crate::runs::batches::open_calls::SetAside::Message(message) => {
                                Some(message.from.as_str())
                            }
                            crate::runs::batches::open_calls::SetAside::TurnEnded
                            | crate::runs::batches::open_calls::SetAside::Notice => None,
                        },
                    ),
                    ..Default::default()
                };
            }
            Err(error) => log::warn!(
                "Delegated wait of parent job {} keeps waiting despite {}: {error}",
                parent_ctx.job_id,
                cause.describe()
            ),
        }
    };
    drop(steerable);
    match settled {
        Ok(true) => {
            if let Some(anchor) = materialized[0].packet.parent_turn_id.as_deref() {
                let parent_db =
                    cairn_core_base::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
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
            let mut parked = false;
            for task in &materialized {
                if let Some(park) = super::operator_park::current_park(db, &task.job_id).await {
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

fn owe_batch_by_notice(orch: &Orchestrator, materialized: &[MaterializedTask]) {
    mark_owed_by_notice(
        orch,
        materialized
            .iter()
            .map(|task| (task.job_id.clone(), task.packet.id.clone()))
            .collect(),
    );
}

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
    owe_batch_by_notice(orch, materialized);
    match &parked {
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
    // WHY: The transcript parser recognizes the suspension hand-off by its final line.
    let homes = task_homes(orch, parent_ctx, materialized).await;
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

async fn task_homes(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
) -> Vec<String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
        .await
        .unwrap_or_else(|_| orch.db.local.clone());
    let mut homes = Vec::with_capacity(materialized.len());
    for task in materialized {
        if let Ok(Some(home)) =
            cairn_core_base::jobs::queries::home_uri_for_job(&db, &task.job_id).await
        {
            homes.push(home);
        }
    }
    homes
}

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

    let contract = match crate::execution::delegation::resolve_delegated_output_contract(
        input.output_schema.as_ref(),
    ) {
        Ok(contract) => contract,
        Err(e) => err!(e),
    };

    let Some(run_id) = input.run_id else {
        err!("Authenticated delegated request is missing its run ID".to_string());
    };
    let db = match cairn_core_base::routing::owning_db_for_run(&orch.db, run_id).await {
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

    drop(input.recorded_view);

    // WHY: A fast workflow can finish as soon as it starts; completion must already be able to find its packet.
    let cwd_for_packet = "";
    let packet = match persist_call_packet(
        orch,
        &execution_id,
        &parent_ctx,
        "workflow",
        None,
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

    drop(prepared);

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
        input.model_facing,
    )
    .await
}

async fn build_tasks_response(
    orch: &Orchestrator,
    parent_ctx: &ParentRunContext,
    materialized: &[MaterializedTask],
) -> CallbackResponse {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &parent_ctx.job_id)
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

    pub async fn parent_fixture(db_name: &str) -> (Orchestrator, Arc<HoldingExecutor>) {
        let executor = Arc::new(HoldingExecutor::default());
        let orch = parent_fixture_with(db_name, executor.clone()).await;
        (orch, executor)
    }

    pub async fn parent_fixture_with(
        db_name: &str,
        executor: Arc<dyn EffectExecutor>,
    ) -> Orchestrator {
        let db = cairn_core_base::storage::migrated_test_db(db_name).await;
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
            skills: None,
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
                model_facing: true,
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
    pub async fn break_advancement_after_its_claim(orch: &Orchestrator) {
        add_ready_action_node(orch, None).await;
    }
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
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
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
    pub fn fail_next_parent_resume_prepare(orch: &Orchestrator) {
        orch.parent_resumes_in_flight.fail_next_prepare();
    }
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
    #[tokio::test(flavor = "multi_thread")]
    async fn system_workers_are_not_delegable_or_advertised() {
        use cairn_config::library::{test_support, LibraryKind};
        let (orch, _executor) = parent_fixture("system-workers-not-delegable.db").await;
        test_support::install_pack_lock(&orch.config_dir, "core", &[]);
        let core = test_support::pack_root(&orch.config_dir, "core");
        let parent = ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        let mut payload = explore_payload("Read the code");
        let id = "inference-profiler";
        let name = "Inference Profiler";
        test_support::write_item(
            &core,
            LibraryKind::Agent,
            id,
            &format!(
                "---\nname: {name}\ndescription: System worker\nsystem: true\n---\nCore worker"
            ),
        );
        for reference in [
            id.into(),
            name.into(),
            format!("cairn://packs/core/agents/{id}"),
        ] {
            payload.subagent_type = reference;
            let task = resolve_task_agent_config(&orch, &parent, None, &payload)
                .await
                .map(|_| ());
            let call = prepare_call_run(
                &orch,
                CreateCallRunInput {
                    parent_job_id: parent.job_id.clone(),
                    execution_id: parent.execution_id.clone(),
                    subagent_type: payload.subagent_type.clone(),
                    description: payload.description.clone(),
                    prompt: payload.prompt.clone(),
                    models: None,
                    output_contract:
                        crate::execution::delegation::resolve_delegated_output_contract(None)
                            .unwrap(),
                    branch_policy: Default::default(),
                    label: None,
                    phase: None,
                    parent_tool_use_id: None,
                    task_index: None,
                    workflow_journal_link: None,
                },
            )
            .map(|_| ());
            let child = crate::execution::jobs::create_child_task(
                &orch,
                crate::execution::jobs::CreateChildTaskInput {
                    parent_job_id: parent.job_id.clone(),
                    subagent_type: payload.subagent_type.clone(),
                    description: payload.description.clone(),
                    prompt: payload.prompt.clone(),
                    models: None,
                },
            )
            .map(|_| ());
            for (path, result) in [("task", task), ("call", call), ("cross-node task", child)] {
                assert_eq!(
                    result.unwrap_err(),
                    format!("Agent '{id}' is a system agent and cannot be delegated to"),
                    "{path}: {}",
                    payload.subagent_type
                );
            }
        }
        let prompt =
            crate::orchestrator::session::current_prompt(&orch, &parent.run_id, None, None, None)
                .unwrap();
        let text = prompt
            .segments
            .iter()
            .map(|segment| segment.text.as_str())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains("Available Agents"), "{text}");
        assert!(!text.contains("Inference Profiler"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delegated_explore_uses_the_reading_prompt() {
        let (orch, _executor) = parent_fixture("explore-reading.db").await;
        let parent = ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        for (id, name) in [("explore", "Explore"), ("pr-review", "PR Review")] {
            std::fs::write(
                orch.config_dir.join("agents").join(format!("{id}.md")),
                format!("---\nname: {name}\ndescription: Reads code\nreadOnly: true\n---\nRead the code.\n"),
            ).unwrap();
        }
        let cases = [
            ("Explore", "explore"),
            ("EXPLORE", "explore"),
            ("PR Review", "pr-review"),
        ];
        let payloads = cases.map(|(reference, _)| DelegatedTaskPayload {
            subagent_type: reference.into(),
            ..explore_payload(&format!("Read the code as {reference}"))
        });
        let has_authoring = |run_id: &str, agent: Option<&crate::models::AgentConfig>| {
            crate::orchestrator::session::current_prompt(&orch, run_id, agent, None, None)
                .unwrap()
                .segments
                .iter()
                .any(|segment| segment.text.contains("## Placing What You Learn"))
        };
        assert!(has_authoring(&parent.run_id, None));
        for (payload, (_, expected_id)) in payloads.iter().zip(cases) {
            let (agent, _, _) = resolve_task_agent_config(&orch, &parent, None, payload)
                .await
                .unwrap();
            assert_eq!(agent.id, expected_id);
            assert!(agent.read_only);
            assert!(has_authoring(&parent.run_id, Some(&agent)));
        }

        let outcome = spawn_task_packets_within(
            &orch,
            SpawnTaskPacketsInput {
                run_id: Some(&parent.run_id),
                cwd: "/tmp",
                payloads: &payloads,
                parent_tool_use_id: None,
                background: true,
                model_facing: false,
            },
            Duration::from_secs(10),
        )
        .await;
        assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
        assert_eq!(outcome.spawned.len(), cases.len());

        for (id, name) in [("explore", "Explore"), ("pr-review", "PR Review")] {
            std::fs::write(
                orch.config_dir.join("agents").join(format!("{id}.md")),
                format!("---\nname: {name}\ndescription: Edits code\nreadOnly: false\n---\nEdit the code.\n"),
            )
            .unwrap();
        }

        for (index, task) in outcome.spawned.iter().enumerate() {
            let run_id = format!("run-reader-{index}");
            orch.db
                .local
                .execute_script(format!(
                    "INSERT INTO runs(id,job_id,issue_id,project_id,status,created_at,updated_at)
                       VALUES('{run_id}','{}','i','p','live',1,1);",
                    task.job_id
                ))
                .await
                .unwrap();
            assert!(!has_authoring(&run_id, None), "{run_id}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn task_admission_uses_retired_name_policy_after_custom_lookup() {
        let (orch, _) = parent_fixture("retired-task-agents.db").await;
        for id in ["agent", "review"] {
            std::fs::write(
                orch.config_dir.join("agents").join(format!("{id}.md")),
                format!("---\nname: {id}\ndescription: Task fixture\n---\nTask instructions."),
            )
            .unwrap();
        }
        let cases = [
            ("Build", Ok("agent")),
            ("LEAD-BUILDER", Ok("agent")),
            ("PR Review", Ok("review")),
            ("lead", Err("addons: [\"team\"]")),
            ("TaskPlanner", Err("addons: [\"team\"]")),
            ("executor", Err("addons: [\"team\"]")),
            ("planner", Err("addons: [\"plan\"]")),
            ("plan", Err("use `explore`")),
            ("coordinator", Err("addons: [\"coordinate\"]")),
            ("debug", Err("use `agent`")),
            ("report", Err("deliver: \"report\"")),
            ("investigate", Err("skills: [\"investigate\"]")),
            (
                "Cairn Setup",
                Err("skills: [\"setup\", \"project-config\"]"),
            ),
            ("proctor", Err("Agent config not found")),
        ];
        for (name, expected) in cases {
            let payload = DelegatedTaskPayload {
                subagent_type: name.into(),
                ..explore_payload(name)
            };
            let outcome = spawn_task_packets_within(
                &orch,
                SpawnTaskPacketsInput {
                    run_id: Some("run-parent"),
                    cwd: "/tmp",
                    payloads: &[payload],
                    parent_tool_use_id: None,
                    background: true,
                    model_facing: false,
                },
                Duration::from_secs(10),
            )
            .await;
            match expected {
                Ok(id) => {
                    assert!(outcome.refused.is_empty(), "{name}: {:?}", outcome.refused);
                    let task = &outcome.spawned[0];
                    assert_eq!(task.description.matches("Adjusted:").count(), 1);
                    assert!(task.description.contains(&format!("now runs as '{id}'")));
                    assert_eq!(
                        orch.db
                            .local
                            .query_opt_text(
                                "SELECT agent_config_id FROM jobs WHERE id = ?1",
                                (task.job_id.clone(),),
                            )
                            .await
                            .unwrap()
                            .as_deref(),
                        Some(id)
                    );
                }
                Err(hint) => {
                    assert!(outcome.spawned.is_empty());
                    assert!(
                        outcome.refused[0].1.contains(hint),
                        "{name}: {:?}",
                        outcome.refused
                    );
                }
            }
        }
        std::fs::write(
            orch.config_dir.join("agents/custom-build.md"),
            "---\nname: Build\ndescription: Custom task fixture\n---\nCustom instructions.",
        )
        .unwrap();
        let resolved = config_agents::resolve_delegate_launch(
            &library_roots::roots(&orch.config_dir, None),
            "Build",
        )
        .unwrap();
        assert_eq!(resolved.agent.id, "custom-build");
        assert!(resolved.adjustment.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pending_composer_steer_ends_a_task_wait_and_the_child_reports_once() {
        use crate::messages::queued::{enqueue_async, Delivery};

        let (orch, executor) = parent_fixture("queued-steer-task.db").await;
        let _process = register_parent_process(&orch);
        enqueue_async(
            &orch.db.local,
            "j-parent",
            "change of plan",
            Delivery::Steer,
        )
        .await
        .unwrap();
        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            spawn(
                &orch,
                &[explore_payload("map the fleet")],
                Duration::from_secs(60),
            ),
        )
        .await
        .expect("the pending steer releases the blocking append");
        assert!(outcome.refused.is_empty());
        let task = &outcome.spawned[0];
        let response = outcome.response.unwrap().result;
        assert!(response.contains("still running"), "{response}");
        assert!(response.contains("as a notice"), "{response}");
        assert_eq!(*executor.started.lock().unwrap(), vec![task.job_id.clone()]);
        assert_eq!(successor_count(&orch).await, 0);
        assert!(!task_has_settled(&orch.db.local, &task.job_id).await);

        exhaust_launch_admission(&orch, &task.job_id);
        let notices =
            "SELECT COUNT(*) FROM attention_pushes WHERE recipient='j-parent' AND key='tasks:T1:wait'";
        tokio::time::timeout(Duration::from_secs(10), async {
            while count(&orch, notices).await == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the dispatched child reports its result by notice");
        assert_eq!(count(&orch, notices).await, 1);
        assert_eq!(successor_count(&orch).await, 0);
    }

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
    #[tokio::test]
    pub async fn a_partial_advancement_classifies_each_packet_by_whether_its_job_exists() {
        let (orch, _executor) = parent_fixture("partial-advancement.db").await;
        let created = spawn_task_packets_within(
            &orch,
            SpawnTaskPacketsInput {
                run_id: Some("run-parent"),
                cwd: "/tmp",
                payloads: &[explore_payload("Explore")],
                parent_tool_use_id: Some("tool-write"),
                background: true,
                model_facing: true,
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
            read_only: None,
            id: "pkt-b".into(),
            title: "lost".into(),
            problem_statement: Some("lost".into()),
            status: crate::models::DelegatedStatus::Pending,
            result_artifact_job_id: None,
            materialized_node_ids: vec![],
            ..packets[0].clone()
        };
        let unlinked = crate::models::DelegatedWorkPacket {
            read_only: None,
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
                model_facing: true,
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
                model_facing: true,
            },
            Duration::from_millis(200),
        )
        .await
    }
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
    pub fn exhaust_launch_admission(orch: &Orchestrator, job_id: &str) {
        orch.launch_admission_waits.set_backoff(Vec::new());
        crate::orchestrator::wakes::redrive_refused_launch(
            orch,
            job_id,
            "launch admission was busy: this launch waited 30 s while another admission held it",
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    pub async fn a_failed_background_tasks_pushed_address_reads_its_failure_reason() {
        let (orch, _executor) = parent_fixture("background-failure-address.db").await;
        let outcome = spawn_background(&orch, "map the fleet").await;
        let task = &outcome.spawned[0];
        let task_uri = task.task_uri.clone().expect("the task's address");
        exhaust_launch_admission(&orch, &task.job_id);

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
        let (agent, _, _) = resolve_task_agent_config(&orch, &parent, None, &payload)
            .await
            .unwrap();
        let (packet, _) = prepare_task_packet(
            &orch.db.local,
            &[],
            &parent,
            &payload,
            &agent,
            "/tmp",
            None,
            true,
            || Ok(Default::default()),
        )
        .await
        .unwrap();
        cairn_workflow::delegated_packets::insert_db(&orch.db.local, "e", &packet)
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
    #[tokio::test]
    async fn pending_task_materializes_its_admitted_package_after_source_removal() {
        use cairn_domain::TaskSkillSelection;
        let (orch, _) = parent_fixture("frozen-pending-task.db").await;
        let parent = lookup_run_context(&orch.db.local, "run-parent")
            .await
            .unwrap();
        let skill = orch.config_dir.join("skills/frozen-pending");
        std::fs::create_dir_all(&skill).unwrap();
        let source = skill.join("SKILL.md");
        let original = "---\nname: Frozen\ndescription: Fixture\n---\n\nOriginal package.\n";
        std::fs::write(&source, original).unwrap();
        let mut payload = explore_payload("frozen package");
        payload.skills = Some(vec!["Frozen-Pending".into()]);
        let (agent, _, _) = resolve_task_agent_config(&orch, &parent, None, &payload)
            .await
            .unwrap();
        let roots = library_roots::roots(&orch.config_dir, None);
        let duplicates = ["Frozen-Pending".into(), "frozen-pending".into()];
        assert!(select_task_skills(&roots, Some(&duplicates), false, false)
            .unwrap_err()
            .contains("Duplicate task skill"));
        let (packet, _) = prepare_task_packet(
            &orch.db.local,
            &[],
            &parent,
            &payload,
            &agent,
            "/tmp",
            None,
            true,
            || select_task_skills(&roots, payload.skills.as_deref(), false, false),
        )
        .await
        .unwrap();
        cairn_workflow::delegated_packets::insert_db(&orch.db.local, "e", &packet)
            .await
            .unwrap();

        std::fs::remove_file(source).unwrap();
        let recorded = cairn_workflow::delegated_packets::list_db(&orch.db.local, "e")
            .await
            .unwrap();
        let (reused, created) = prepare_task_packet(
            &orch.db.local,
            &recorded,
            &parent,
            &payload,
            &agent,
            "/tmp",
            None,
            true,
            || panic!("reattach must not reread the source"),
        )
        .await
        .unwrap();
        assert!(!created);
        assert_eq!(reused.task_skills, packet.task_skills);

        let ready = crate::execution::advancement::advance_execution_with_actions(&orch, "e")
            .await
            .unwrap();
        assert_eq!(ready.len(), 1);
        let snapshot = text(&orch, "SELECT snapshot FROM executions WHERE id = 'e'")
            .await
            .unwrap();
        let snapshot: cairn_domain::ExecutionSnapshot = serde_json::from_str(&snapshot).unwrap();
        assert_eq!(snapshot.task_skills.len(), 1);
        let selection = snapshot.task_skills.values().next().unwrap();
        let TaskSkillSelection::Explicit { pins, packages } = selection else {
            panic!("expected frozen package");
        };
        assert_eq!(
            packages["frozen-pending"].files["SKILL.md"].as_slice(),
            original.as_bytes()
        );
        assert_eq!(&reused.task_skills, selection);
        let job_id = &ready[0].id;
        let launch = crate::execution::jobs::job_prompt_pins(&orch.db.local, job_id)
            .await
            .unwrap();
        let [launch_pin] = launch.skills.as_slice() else {
            panic!("launch must load exactly one pin");
        };
        let access =
            crate::config::skills::pinned_skill_for_job(&orch.db.local, job_id, "frozen-pending")
                .await
                .unwrap()
                .expect("job-scoped package access must use the recorded pin");
        assert_eq!(&access, launch_pin);
        assert_eq!(access.0, pins["frozen-pending"]);
        assert_eq!(access.1, packages["frozen-pending"]);
        assert!(
            crate::config::skills::pinned_skill_prompt(&access.0, &access.1)
                .unwrap()
                .contains("Original package.")
        );
    }

    #[test]
    fn task_skill_admission_refuses_an_untrusted_project_package() {
        use cairn_config::library::{test_support, LibraryRoots, ProjectTrust};
        let dir = tempfile::tempdir().unwrap();
        let project = dir.path().join("project");
        let skill = project.join(".cairn/skills/untrusted-task");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(
            skill.join("SKILL.md"),
            "---\nname: Untrusted\ndescription: Fixture\n---\n\nSkill.\n",
        )
        .unwrap();
        let roots = LibraryRoots::workspace(dir.path().join("workspace")).with_project(
            test_support::project(&project, "project", ProjectTrust::Untrusted),
        );
        let error =
            select_task_skills(&roots, Some(&["untrusted-task".into()]), true, false).unwrap_err();
        assert!(error.to_lowercase().contains("trust"), "{error}");
    }

    pub async fn persist_pending_packet(orch: &Orchestrator) {
        let parent = ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        let payload = explore_payload("map the fleet");
        let (agent, _, _) = resolve_task_agent_config(orch, &parent, None, &payload)
            .await
            .unwrap();
        let (packet, _) = prepare_task_packet(
            &orch.db.local,
            &[],
            &parent,
            &payload,
            &agent,
            "/tmp",
            None,
            true,
            || Ok(Default::default()),
        )
        .await
        .unwrap();
        cairn_workflow::delegated_packets::insert_db(&orch.db.local, "e", &packet)
            .await
            .unwrap();
    }
    pub fn cascading_advance() -> Vec<WorkflowEffect> {
        vec![WorkflowEffect::AdvanceDag {
            execution_id: "e".to_string(),
            outbox_entry_id: None,
        }]
    }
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
                        model_facing: false,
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

#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(unused_imports, dead_code))]
pub mod journal_replay_testing {
    use super::*;
    use cairn_core_base::db::DbState;

    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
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
            crate::surface_testing::surface_ports(),
        )
        .build();
        (orch, local)
    }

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
    #[tokio::test]
    async fn journal_hit_replays_inline_and_spawns_no_call_job() {
        let (orch, db) = orch_with_db().await;
        seed_workflow_run(&db).await;
        let prompt = "score this candidate";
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
                model_facing: false,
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
                model_facing: false,
            },
        )
        .await;

        assert!(
            !response.result.contains("__CAIRN_MEMO_RESULT__"),
            "a prompt mismatch must be a cache miss, not a replay: {}",
            response.result
        );
    }
}
